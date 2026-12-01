"""
Nœud 2 : Spark Structured Streaming  Kafka -> nettoyage -> MongoDB.

Deux requêtes streaming indépendantes (chacune avec son checkpoint) :
  1. "raw_to_mongo"  : valide + nettoie, écrit measurements / latest / dead_letter
  2. "agg_minute"    : agrégation event-time par minute (watermark) -> agg_minute (couche "vitesse")

Garanties : Spark = at-least-once (reprise depuis le checkpoint) ; les écritures Mongo sont
des upserts à _id déterministe => effet final "exactly-once".
"""
import datetime as dt
from pyspark.sql import SparkSession, functions as F
from pymongo import MongoClient, ReplaceOne, UpdateOne
from pymongo.errors import DuplicateKeyError
from cleaning import transform
from config import KAFKA_BOOTSTRAP, KAFKA_TOPIC, MONGO_URI, MONGO_DB, CHECKPOINT_DIR

_db = None


def db():
    global _db
    if _db is None:
        _db = MongoClient(MONGO_URI)[MONGO_DB]
    return _db


def parse_ts(s):
    return dt.datetime.strptime(s, "%Y-%m-%dT%H:%M:%S.%f")   # naïf : voir hypothèse fuseau (README)


# ---------------------------------------------------------------- requête 1
def write_raw(batch_df, batch_id):
    rows = batch_df.collect()            # volume très faible (≈3 msg/s) : collect() est acceptable ici
    if not rows:
        return
    good, dead = {}, {}
    now = dt.datetime.utcnow()
    for r in rows:
        kafka = {"partition": r["k_partition"], "offset": r["k_offset"]}
        if r["reject_reason"] is None:
            good[r["doc_id"]] = {            # dict par _id => dédoublonnage intra-batch
                "_id": r["doc_id"], "turbine_id": r["turbine_id"], "ts": parse_ts(r["ts_iso"]),
                "row": r["row"], "wind_ms": r["wind_ms"], "power_kw": r["power_kw"],
                "energy_kwh": r["energy_kwh"], "flags": list(r["flags"]),
                "kafka": kafka, "ingested_at": now}
        else:
            dead[r["doc_id"]] = {"_id": r["doc_id"], "reason": r["reject_reason"],
                                 "raw": r["raw"], "kafka": kafka, "ingested_at": now}
    if good:
        db().measurements.bulk_write(
            [ReplaceOne({"_id": k}, v, upsert=True) for k, v in good.items()], ordered=False)
        # "dernière mesure" : on ne remplace que si le ts est plus récent (messages en retard ignorés)
        newest = {}
        for d in good.values():
            if d["turbine_id"] not in newest or d["ts"] > newest[d["turbine_id"]]["ts"]:
                newest[d["turbine_id"]] = d
        for tid, d in newest.items():
            try:
                db().latest.update_one({"_id": tid, "ts": {"$lt": d["ts"]}},
                                       {"$set": {k: v for k, v in d.items() if k != "_id"}},
                                       upsert=True)
            except DuplicateKeyError:
                pass                      # un document plus récent (ou identique) existe déjà
    if dead:
        db().dead_letter.bulk_write(
            [ReplaceOne({"_id": k}, v, upsert=True) for k, v in dead.items()], ordered=False)
    print(f"[batch {batch_id}] {len(good)} valides, {len(dead)} rejetés")


# ---------------------------------------------------------------- requête 2
def write_agg(batch_df, batch_id):
    ops = []
    for r in batch_df.collect():
        n = r["n_wind"]
        ops.append(UpdateOne(
            {"_id": f'{r["turbine_id"]}|{r["window_start"]}'},
            {"$set": {"turbine_id": r["turbine_id"], "minute": parse_ts(r["window_start"] + ".000"),
                      "sum_wind": r["sum_wind"], "n_wind": n, "n_msgs": r["n_msgs"],
                      "avg_wind_ms": (r["sum_wind"] / n) if n else None,      # pas de division par 0
                      "energy_kwh": r["energy_kwh"]}},
            upsert=True))
    if ops:
        db().agg_minute.bulk_write(ops, ordered=False)


def main():
    spark = (SparkSession.builder.appName("wind-streaming").master("local[3]")
             .config("spark.jars.packages", "org.apache.spark:spark-sql-kafka-0-10_2.12:3.5.1")
             .config("spark.sql.session.timeZone", "UTC")      # lecture/écriture des ts cohérentes
             .config("spark.sql.legacy.timeParserPolicy", "CORRECTED")
             .config("spark.sql.shuffle.partitions", "3")
             .config("spark.driver.host", "127.0.0.1")
             .getOrCreate())
    spark.sparkContext.setLogLevel("WARN")

    raw = (spark.readStream.format("kafka")
           .option("kafka.bootstrap.servers", KAFKA_BOOTSTRAP)
           .option("subscribe", KAFKA_TOPIC)
           .option("startingOffsets", "earliest")     # n'agit qu'au 1er démarrage ; ensuite : checkpoint
           .option("failOnDataLoss", "false").load())
    cleaned = transform(raw)

    q1 = (cleaned.writeStream.queryName("raw_to_mongo").outputMode("append")
          .foreachBatch(write_raw)
          .option("checkpointLocation", f"{CHECKPOINT_DIR}/raw_to_mongo")
          .trigger(processingTime="5 seconds").start())

    agg = (cleaned.filter(F.col("reject_reason").isNull())
           .withWatermark("event_ts", "2 minutes")          # tolère 2 min de retard, au-delà : ignoré ici
           .groupBy("turbine_id", F.window("event_ts", "1 minute").alias("w"))
           .agg(F.coalesce(F.sum("wind_ms"), F.lit(0.0)).alias("sum_wind"),
                F.count("wind_ms").alias("n_wind"),
                F.count(F.lit(1)).alias("n_msgs"),
                F.coalesce(F.sum("energy_kwh"), F.lit(0.0)).alias("energy_kwh"))
           .select("turbine_id",
                   F.date_format("w.start", "yyyy-MM-dd'T'HH:mm:ss").alias("window_start"),
                   "sum_wind", "n_wind", "n_msgs", "energy_kwh"))
    q2 = (agg.writeStream.queryName("agg_minute").outputMode("update")
          .foreachBatch(write_agg)
          .option("checkpointLocation", f"{CHECKPOINT_DIR}/agg_minute")
          .trigger(processingTime="5 seconds").start())

    spark.streams.awaitAnyTermination()


if __name__ == "__main__":
    main()

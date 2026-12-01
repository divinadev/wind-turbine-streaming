"""
Nettoyage / validation : UNE fonction pure `transform(df)` utilisée à la fois
par le streaming et par les tests (mode batch) => même logique partout.

Entrée  : DataFrame avec les colonnes Kafka key, value, partition, offset
Sortie  : 1 ligne par message Kafka, valide OU rejeté (reject_reason non nul)
"""
from pyspark.sql import DataFrame, functions as F, types as T
from config import (TURBINES, WIND_MIN, WIND_MAX, POWER_MIN, POWER_MAX,
                    ENERGY_MIN, ENERGY_MAX)

# Schéma CONFIRMÉ par les 3 scripts générateurs (noms de champs exacts, avec espaces et '#')
PAYLOAD_SCHEMA = T.StructType([
    T.StructField("turbine_id", T.StringType()),
    T.StructField("# row", T.LongType()),
    T.StructField("data", T.StructType([
        T.StructField("# Date and time", T.StringType()),
        T.StructField("Wind speed (m/s)", T.DoubleType()),
        T.StructField("Energy Export (kWh)", T.DoubleType()),
        T.StructField("Power (kW)", T.DoubleType()),
    ])),
    T.StructField("_corrupt", T.StringType()),   # rempli par Spark si le JSON est illisible
])
# allowNonNumericNumbers : accepte les littéraux NaN / Infinity (que json.dumps de Python peut émettre)
JSON_OPTIONS = {"mode": "PERMISSIVE", "allowNonNumericNumbers": "true",
                "columnNameOfCorruptRecord": "_corrupt"}
TS_FORMAT = "yyyy-MM-dd HH:mm:ss.SSS"


def _nan_to_null(c):
    return F.when(F.isnan(c), F.lit(None).cast("double")).otherwise(c)


def _in_range(raw, lo, hi):
    """Valeur nettoyée : la valeur si dans [lo, hi], sinon NULL (jamais 0)."""
    return F.when(raw.between(lo, hi), raw)


def transform(raw: DataFrame) -> DataFrame:
    df = raw.select(
        F.col("key").cast("string").alias("kafka_key"),
        F.col("value").cast("string").alias("raw"),
        F.col("partition").alias("k_partition"),
        F.col("offset").alias("k_offset"),
    ).withColumn("p", F.from_json("raw", PAYLOAD_SCHEMA, JSON_OPTIONS))

    d = F.col("p").getField("data")
    df = (df
          .withColumn("turbine_id", F.coalesce(F.col("p").getField("turbine_id"), F.col("kafka_key")))
          .withColumn("row", F.col("p").getField("# row"))
          .withColumn("ts_str", d.getField("# Date and time"))
          .withColumn("event_ts", F.to_timestamp("ts_str", TS_FORMAT))
          # valeurs brutes : NaN -> NULL
          .withColumn("wind_raw", _nan_to_null(d.getField("Wind speed (m/s)")))
          .withColumn("power_raw", _nan_to_null(d.getField("Power (kW)")))
          .withColumn("energy_raw", _nan_to_null(d.getField("Energy Export (kWh)")))
          # valeurs nettoyées : hors bornes -> NULL
          .withColumn("wind_ms", _in_range(F.col("wind_raw"), WIND_MIN, WIND_MAX))
          .withColumn("power_kw", _in_range(F.col("power_raw"), POWER_MIN, POWER_MAX))
          .withColumn("energy_kwh", _in_range(F.col("energy_raw"), ENERGY_MIN, ENERGY_MAX)))

    known = F.coalesce(F.col("turbine_id").isin(*TURBINES), F.lit(False))
    df = df.withColumn(
        "reject_reason",
        F.when(F.col("p").isNull() | F.col("p").getField("_corrupt").isNotNull(), F.lit("invalid_json"))
         .when(F.col("event_ts").isNull(), F.lit("invalid_timestamp"))
         .when(~known, F.lit("unknown_turbine")))

    flags = F.array(
        F.when(F.col("wind_raw").isNull(), F.lit("wind_null")),
        F.when(F.col("power_raw").isNull(), F.lit("power_null")),
        F.when(F.col("energy_raw").isNull(), F.lit("energy_null")),
        F.when(F.col("wind_raw").isNotNull() & F.col("wind_ms").isNull(), F.lit("wind_out_of_range")),
        F.when(F.col("power_raw").isNotNull() & F.col("power_kw").isNull(), F.lit("power_out_of_range")),
        F.when(F.col("energy_raw").isNotNull() & F.col("energy_kwh").isNull(), F.lit("energy_out_of_range")),
        F.when(F.col("power_kw") < 0, F.lit("power_negative")),
        F.when(F.col("wind_ms") == 0, F.lit("wind_zero")),
        # le générateur met energy = 0.0 quand la puissance est manquante : ce 0 est IMPOSÉ, pas mesuré
        F.when(F.col("power_raw").isNull() & (F.col("energy_raw") == 0), F.lit("energy_imputed_zero")),
    )
    df = df.withColumn("flags", F.filter(flags, lambda x: x.isNotNull()))

    doc_id = F.when(
        F.col("reject_reason").isNull(),
        F.concat_ws("|", F.col("turbine_id"), F.col("ts_str"),
                    F.coalesce(F.col("row"), F.lit(-1)).cast("string")),
    ).otherwise(F.concat_ws("|", F.lit("dl"), F.col("k_partition").cast("string"),
                            F.col("k_offset").cast("string")))

    return df.select(
        doc_id.alias("doc_id"), "turbine_id", "row", "event_ts",
        F.date_format("event_ts", "yyyy-MM-dd'T'HH:mm:ss.SSS").alias("ts_iso"),
        "wind_ms", "power_kw", "energy_kwh", "flags", "reject_reason",
        "raw", "k_partition", "k_offset",
    )

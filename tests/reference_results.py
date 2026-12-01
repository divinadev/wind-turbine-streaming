"""
Résultats de RÉFÉRENCE du jeu simulé, calculés HORS Mongo (Spark batch + pandas).
Après un vrai run (inject_simulated + spark_streaming), `python src/queries.py ...` avec MONGO_DB=wind_sim
doit donner exactement les mêmes chiffres : c'est le test de bout en bout.
  python tests/reference_results.py
"""
import os, sys
sys.path.insert(0, os.path.join(os.path.dirname(__file__), "..", "src"))
import pandas as pd
from pyspark.sql import SparkSession
from cleaning import transform
from inject_simulated import generate_messages

spark = (SparkSession.builder.master("local[2]").config("spark.sql.session.timeZone", "UTC")
         .config("spark.sql.legacy.timeParserPolicy", "CORRECTED").config("spark.ui.enabled", "false")
         .config("spark.driver.host", "127.0.0.1").getOrCreate())
spark.sparkContext.setLogLevel("ERROR")
msgs = generate_messages()
df = spark.createDataFrame([(t, p.encode(), i % 3, i) for i, (t, p) in enumerate(msgs)],
                           "key string, value binary, partition int, offset long")
pdf = transform(df).toPandas()
print("messages reçus :", len(pdf))
print("rejets :", pdf[pdf.reject_reason.notna()].reject_reason.value_counts().to_dict())
m = pdf[pdf.reject_reason.isna()].drop_duplicates("doc_id").copy()       # = upsert Mongo
print("documents measurements (après dédoublonnage) :", len(m))
m["ts"] = pd.to_datetime(m.ts_iso)
pd.set_option("display.width", 200)

print("\n--- Q1 vitesse moyenne du vent / minute : extrait T101 28/11 12:00-12:03")
q1 = (m[m.wind_ms.notna()].groupby(["turbine_id", m.ts.dt.floor("min")])
      .wind_ms.agg(avg_wind_ms="mean", n_valid="count").round(3).reset_index())
print(q1[(q1.turbine_id == "T101") & (q1.ts >= "2026-11-28 12:00") & (q1.ts < "2026-11-28 12:04")].to_string(index=False))
print("--- Q1 vitesse moyenne du vent / jour (même requête, unité day)")
q1d = (m[m.wind_ms.notna()].groupby(["turbine_id", m.ts.dt.floor("D")]).wind_ms.agg(avg_wind_ms="mean", n_valid="count").round(3).reset_index())
print(q1d.to_string(index=False))

print("\n--- Q2 efficacité (kW par m/s) par éolienne, toute la période")
ok = (m.wind_ms > 0) & (m.power_kw >= 0)
m["eff"] = (m.power_kw / m.wind_ms).where(ok)
q2 = m.groupby("turbine_id").agg(avg_efficiency_kw_per_ms=("eff", "mean"), n_valid=("eff", "count"), n_total=("doc_id", "count")).round(2).reset_index()
print(q2.to_string(index=False))

print("\n--- Q3 énergie quotidienne (kWh)")
q3 = (m.groupby(["turbine_id", m.ts.dt.floor("D")])
      .agg(energy_kwh=("energy_kwh", "sum"), n_msgs=("doc_id", "count"),
           n_imputed_zero=("flags", lambda s: sum("energy_imputed_zero" in f for f in s))).round(2).reset_index())
print(q3.to_string(index=False))

print("\n--- Q4 énergie totale exportée depuis le début (kWh)")
q4 = m.groupby("turbine_id").agg(total_kwh=("energy_kwh", "sum"), n_msgs=("doc_id", "count")).round(2).reset_index()
print(q4.to_string(index=False)); print("TOTAL PARC :", round(m.energy_kwh.sum(), 2))

print("\n--- Anomalies (flags) par éolienne")
fl = m[["turbine_id", "flags"]].explode("flags").dropna().groupby(["turbine_id", "flags"]).size().rename("n").reset_index()
print(fl.to_string(index=False))

print("\n--- Q3 variante physique : E = somme(P>0 * 30 s / 3600), SAMPLE_SECONDS=30 pour le jeu simulé")
m["e_int"] = (m.power_kw.where(m.power_kw > 0, 0).fillna(0)) * 30 / 3600
print(m.groupby(["turbine_id", m.ts.dt.floor("D")]).e_int.sum().round(2).reset_index().to_string(index=False))
print("plafond physique indicatif ~2.07 MW x 24 h =", round(2.07e3 * 24), "kWh/jour/éolienne")

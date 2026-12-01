"""
Nœud 3 : requêtes MongoDB (les 4 indicateurs + consultation + qualité).
Usage :
  python src/queries.py last [--n 3]
  python src/queries.py q1 [--turbine T101] [--start 2026-12-01T00:00] [--end ...]
  python src/queries.py q2 | q3 | q4
  python src/queries.py anomalies | sampling
Les requêtes tournent sur `measurements` (source de vérité, inclut les données tardives).
"""
import argparse
import datetime as dt
import pandas as pd
from pymongo import MongoClient
from config import MONGO_URI, MONGO_DB, SAMPLE_SECONDS

db = MongoClient(MONGO_URI)[MONGO_DB]
pd.set_option("display.width", 200)


def _match(turbine=None, start=None, end=None, extra=None):
    m = dict(extra or {})
    if turbine:
        m["turbine_id"] = turbine
    if start or end:
        m["ts"] = {}
        if start:
            m["ts"]["$gte"] = dt.datetime.fromisoformat(start)
        if end:
            m["ts"]["$lt"] = dt.datetime.fromisoformat(end)
    return m


def _bucket(unit):
    if unit == "all":
        return {"turbine_id": "$turbine_id"}
    return {"turbine_id": "$turbine_id", unit: {"$dateTrunc": {"date": "$ts", "unit": unit}}}


def _flat(unit):
    return {"_id": 0, "turbine_id": "$_id.turbine_id", **({unit: f"$_id.{unit}"} if unit != "all" else {})}


# ---- Indicateur 1 : vitesse moyenne du vent par éolienne et par minute (m/s) ----------------
def q1(unit="minute", **f):
    pipeline = [
        {"$match": _match(**f, extra={"wind_ms": {"$ne": None}})},      # NULL/NaN exclus de la moyenne
        {"$group": {"_id": _bucket(unit), "avg": {"$avg": "$wind_ms"}, "n_valid": {"$sum": 1}}},
        {"$sort": {"_id.turbine_id": 1, f"_id.{unit}": 1}},
        {"$project": {**_flat(unit), "avg_wind_ms": {"$round": ["$avg", 3]}, "n_valid": 1}},
    ]
    return list(db.measurements.aggregate(pipeline))


# ---- Indicateur 2 : efficacité = puissance / vent  (kW par m/s) -----------------------------
def q2(unit="minute", **f):
    valid = {"$and": [{"$gt": ["$wind_ms", 0]}, {"$gte": ["$power_kw", 0]}]}
    pipeline = [
        {"$match": _match(**f)},
        {"$group": {
            "_id": _bucket(unit),
            # $divide n'est évalué QUE si wind>0 et power>=0 (donc non null) : pas de division par zéro
            "avg_eff": {"$avg": {"$cond": [valid, {"$divide": ["$power_kw", "$wind_ms"]}, None]}},
            "n_valid": {"$sum": {"$cond": [valid, 1, 0]}},
            "n_total": {"$sum": 1}}},
        {"$sort": {"_id.turbine_id": 1, f"_id.{unit}": 1}},
        {"$project": {**_flat(unit), "avg_efficiency_kw_per_ms": {"$round": ["$avg_eff", 2]},
                      "n_valid": 1, "n_total": 1}},
    ]
    return list(db.measurements.aggregate(pipeline))


def _energy_expr(integrated):
    """Source : somme du champ `Energy Export (kWh)` (incrémental par message).
    Intégrée : E = somme(P > 0 x dt / 3600), dt = SAMPLE_SECONDS (hypothèse vérifiable via `sampling`)."""
    if integrated:
        return {"$cond": [{"$gt": ["$power_kw", 0]}, {"$multiply": ["$power_kw", SAMPLE_SECONDS / 3600]}, 0]}
    return "$energy_kwh"


# ---- Indicateur 3 : énergie quotidienne par éolienne (kWh) ----------------------------------
def q3(integrated=False, **f):
    expr = _energy_expr(integrated)
    pipeline = [
        {"$match": _match(**f)},
        {"$group": {
            "_id": {"turbine_id": "$turbine_id", "day": {"$dateTrunc": {"date": "$ts", "unit": "day"}}},
            "energy_kwh": {"$sum": expr},                          # le champ est INCRÉMENTAL : on additionne
            "n_msgs": {"$sum": 1},
            "n_energy_imputed_zero": {"$sum": {"$cond": [{"$in": ["energy_imputed_zero", "$flags"]}, 1, 0]}}}},
        {"$sort": {"_id.turbine_id": 1, "_id.day": 1}},
        {"$project": {"_id": 0, "turbine_id": "$_id.turbine_id", "day": "$_id.day",
                      "energy_kwh": {"$round": ["$energy_kwh", 2]}, "n_msgs": 1, "n_energy_imputed_zero": 1}},
    ]
    return list(db.measurements.aggregate(pipeline))


# ---- Indicateur 4 : énergie totale exportée depuis le début ---------------------------------
def q4(integrated=False, **f):
    expr = _energy_expr(integrated)
    pipeline = [
        {"$match": _match(**f)},
        {"$facet": {
            "par_eolienne": [
                {"$group": {"_id": "$turbine_id", "total_kwh": {"$sum": expr}, "n_msgs": {"$sum": 1},
                            "premier": {"$min": "$ts"}, "dernier": {"$max": "$ts"}}},
                {"$sort": {"_id": 1}},
                {"$project": {"_id": 0, "turbine_id": "$_id", "total_kwh": {"$round": ["$total_kwh", 2]},
                              "n_msgs": 1, "premier": 1, "dernier": 1}}],
            "parc": [
                {"$group": {"_id": None, "total_kwh": {"$sum": expr}}},
                {"$project": {"_id": 0, "total_kwh": {"$round": ["$total_kwh", 2]}}}]}},
    ]
    return list(db.measurements.aggregate(pipeline))[0]


# ---- Consultation : dernières mesures ---------------------------------------------------------
def last(n=3):
    out = {"latest": list(db.latest.find({}, {"kafka": 0}).sort("_id", 1))}
    for t in sorted(db.measurements.distinct("turbine_id")):
        out[t] = list(db.measurements.find({"turbine_id": t}, {"kafka": 0, "flags": 0})
                      .sort("ts", -1).limit(n))     # utilise l'index {turbine_id, ts:-1}
    return out


# ---- Qualité : comptage des anomalies -----------------------------------------------------------
def anomalies():
    per_flag = list(db.measurements.aggregate([
        {"$unwind": "$flags"},
        {"$group": {"_id": {"turbine_id": "$turbine_id", "flag": "$flags"}, "n": {"$sum": 1}}},
        {"$sort": {"_id.turbine_id": 1, "_id.flag": 1}},
        {"$project": {"_id": 0, "turbine_id": "$_id.turbine_id", "flag": "$_id.flag", "n": 1}}]))
    totals = list(db.measurements.aggregate([{"$group": {"_id": "$turbine_id", "n_msgs": {"$sum": 1}}},
                                             {"$sort": {"_id": 1}}]))
    dead = list(db.dead_letter.aggregate([{"$group": {"_id": "$reason", "n": {"$sum": 1}}}, {"$sort": {"_id": 1}}]))
    return per_flag, totals, dead


# ---- Vérification de l'hypothèse "1 message / SAMPLE_SECONDS" ---------------------------------
def sampling():
    rows = []
    for t in sorted(db.measurements.distinct("turbine_id")):
        ts = [d["ts"] for d in db.measurements.find({"turbine_id": t}, {"ts": 1}).sort("ts", -1).limit(500)]
        deltas = pd.Series(ts).sort_values().diff().dropna().dt.total_seconds()
        rows.append({"turbine_id": t, "median_dt_s": deltas.median(), "hypothese_s": SAMPLE_SECONDS})
    return rows


def show(rows):
    print(pd.DataFrame(rows).to_string(index=False) if rows else "(aucun résultat)")


if __name__ == "__main__":
    ap = argparse.ArgumentParser()
    ap.add_argument("cmd", choices=["last", "q1", "q2", "q3", "q4", "anomalies", "sampling"])
    ap.add_argument("--turbine"); ap.add_argument("--start"); ap.add_argument("--end")
    ap.add_argument("--unit", default="minute", choices=["minute", "hour", "day", "all"])
    ap.add_argument("--n", type=int, default=3)
    ap.add_argument("--integrated", action="store_true", help="q3/q4 : énergie recalculée par intégration de la puissance")
    a = ap.parse_args()
    flt = dict(turbine=a.turbine, start=a.start, end=a.end)
    if a.cmd == "q1": show(q1(a.unit, **flt))
    elif a.cmd == "q2": show(q2(a.unit, **flt))
    elif a.cmd == "q3": show(q3(integrated=a.integrated, **flt))
    elif a.cmd == "q4":
        r = q4(integrated=a.integrated, **flt); show(r["par_eolienne"]); print("\nTOTAL PARC :", r["parc"])
    elif a.cmd == "last":
        for k, v in last(a.n).items():
            print(f"\n== {k} =="); show(v)
    elif a.cmd == "anomalies":
        pf, tot, dead = anomalies()
        show(tot); print(); show(pf); print("\nrejets (dead_letter) :"); show(dead)
    elif a.cmd == "sampling": show(sampling())

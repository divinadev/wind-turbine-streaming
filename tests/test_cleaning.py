import json
from cleaning import transform


def run(spark, payloads):
    rows = [(t, p.encode(), i % 3, i) for i, (t, p) in enumerate(payloads)]
    df = spark.createDataFrame(rows, "key string, value binary, partition int, offset long")
    return {r["doc_id"]: r for r in transform(df).collect()}


def msg(tid="T101", row=1, ts="2026-12-01 10:00:00.000", w=5.0, p=400.0, e=100.0):
    return json.dumps({"turbine_id": tid, "# row": row, "data": {
        "# Date and time": ts, "Wind speed (m/s)": w, "Energy Export (kWh)": e, "Power (kW)": p}})


def one(spark, payload, key="T101"):
    out = run(spark, [(key, payload)])
    assert len(out) == 1
    return next(iter(out.values()))


def test_valid_message(spark):
    r = one(spark, msg())
    assert r["reject_reason"] is None and r["doc_id"] == "T101|2026-12-01 10:00:00.000|1"
    assert (r["wind_ms"], r["power_kw"], r["energy_kwh"]) == (5.0, 400.0, 100.0) and r["flags"] == []
    assert r["ts_iso"] == "2026-12-01T10:00:00.000"


def test_null_becomes_null_not_zero(spark):
    r = one(spark, msg(w=None, p=None, e=0.0))
    assert r["wind_ms"] is None and r["power_kw"] is None
    assert set(r["flags"]) == {"wind_null", "power_null", "energy_imputed_zero"}


def test_literal_nan_becomes_null(spark):
    r = one(spark, msg().replace("5.0", "NaN").replace("400.0", "NaN"))
    assert r["reject_reason"] is None and r["wind_ms"] is None and r["power_kw"] is None
    assert "wind_null" in r["flags"]


def test_wind_zero_kept_and_flagged(spark):
    r = one(spark, msg(w=0.0, p=5.0))
    assert r["wind_ms"] == 0.0 and "wind_zero" in r["flags"]


def test_negative_power_kept_and_flagged(spark):
    r = one(spark, msg(p=-12.5, e=0.0))
    assert r["power_kw"] == -12.5 and "power_negative" in r["flags"]


def test_out_of_range_becomes_null(spark):
    r = one(spark, msg(w=99.0, p=9999.0))
    assert r["wind_ms"] is None and r["power_kw"] is None
    assert {"wind_out_of_range", "power_out_of_range"} <= set(r["flags"])


def test_rejections(spark):
    assert one(spark, '{"turbine_id": "T101", "data": {BROKEN')["reject_reason"] == "invalid_json"
    assert one(spark, msg(tid="T999"), key="T999")["reject_reason"] == "unknown_turbine"
    assert one(spark, msg(ts="pas-une-date"))["reject_reason"] == "invalid_timestamp"
    r = one(spark, msg(ts="pas-une-date"))
    assert r["doc_id"].startswith("dl|")      # id unique par offset Kafka


def test_same_message_same_id(spark):
    out = run(spark, [("T101", msg()), ("T101", msg())])
    assert len(out) == 1        # doublon => même _id => upsert idempotent côté Mongo

"""Test de fumée du tableau de bord : exécute l'application avec une couche `queries` simulée (sans MongoDB)."""
import datetime as dt
import os
import sys
import types

from streamlit.testing.v1 import AppTest

APP = os.path.join(os.path.dirname(__file__), "..", "dashboard", "app.py")
T0 = dt.datetime(2026, 11, 27, 12, 0)
IDS = ["T101", "T102", "T103"]


def fake_queries():
    m = types.ModuleType("queries")
    minutes = [T0 + dt.timedelta(minutes=i) for i in range(5)]
    m.q1 = lambda unit="minute", **f: [dict(turbine_id=t, minute=mn, avg_wind_ms=5.0 + i, n_valid=2)
                                       for t in IDS for i, mn in enumerate(minutes)]
    m.q2 = lambda unit="minute", **f: [dict(turbine_id=t, minute=mn, avg_efficiency_kw_per_ms=90.0 + i, n_valid=2, n_total=2)
                                       for t in IDS for i, mn in enumerate(minutes)]
    m.q3 = lambda integrated=False, **f: [dict(turbine_id=t, day=T0 + dt.timedelta(days=d), energy_kwh=1000.0 * (d + 1),
                                               n_msgs=10, n_energy_imputed_zero=1) for t in IDS for d in range(3)]
    m.q4 = lambda integrated=False, **f: {
        "par_eolienne": [dict(turbine_id=t, total_kwh=6000.0, n_msgs=30, premier=T0, dernier=T0) for t in IDS],
        "parc": [dict(total_kwh=18000.0)]}
    m.last = lambda n=1: {"latest": [], **{t: [dict(turbine_id=t, ts=T0, wind_ms=6.2 if t != "T102" else None,
                                                   power_kw=550.0) ] for t in IDS}}
    m.anomalies = lambda: ([dict(turbine_id="T101", flag="wind_null", n=3), dict(turbine_id="T102", flag="power_negative", n=2)],
                           [dict(_id=t, n_msgs=30) for t in IDS], [dict(_id="invalid_json", n=1)])
    return m


def test_dashboard_renders_without_error():
    sys.modules["queries"] = fake_queries()
    try:
        at = AppTest.from_file(APP, default_timeout=60).run()
        assert not at.exception, at.exception
        assert at.title[0].value.startswith("Parc éolien")
        assert len(at.metric) >= 9           # 3 éoliennes x 2 mesures + 3 indicateurs globaux
        at.radio[0].set_value("Intégrale de la puissance").run()
        assert not at.exception
    finally:
        sys.modules.pop("queries", None)

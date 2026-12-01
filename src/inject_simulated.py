"""
Jeu de données SIMULÉ déterministe (multi-jours + cas limites), même format JSON que les générateurs fournis.
Sert à tester le pipeline de bout en bout ET à démontrer l'énergie quotidienne sur plusieurs jours.
  python src/inject_simulated.py          -> publie dans le topic wind.turbine.sim
Les résultats obtenus avec ce jeu sont des résultats SIMULÉS (base wind_sim), pas des mesures.
"""
import json
import random
import datetime as dt
import numpy as np

START = dt.datetime(2026, 11, 27, 0, 0, 0)
DAYS = 3
STEP_S = 30
PROFILES = {  # statistiques reprises des générateurs fournis
    "T101": dict(wm=5.982132, ws=2.526811, wmin=0.1, wmax=21.56, pmin=-15.41, pmax=2068.89, emax=412, pn=0.08),
    "T102": dict(wm=6.379473, ws=2.707100, wmin=0.091922, wmax=21.32, pmin=-17.709999, pmax=2067.636475, emax=472, pn=0.05),
    "T103": dict(wm=6.168942, ws=2.729510, wmin=0.114947, wmax=22.91, pmin=-16.65283, pmax=2072.45459, emax=438, pn=0.02),
}


def _msg(tid, row, ts, wind, power, energy):
    return {"turbine_id": tid, "# row": row,
            "data": {"# Date and time": ts.strftime("%Y-%m-%d %H:%M:%S.%f")[:-3],
                     "Wind speed (m/s)": wind, "Energy Export (kWh)": energy, "Power (kW)": power}}


def generate_messages(seed=42):
    """Retourne [(turbine_id, payload_str)] dans l'ordre d'arrivée."""
    rnd = random.Random(seed)
    nprnd = np.random.RandomState(seed)
    base, per_turbine = [], {t: [] for t in PROFILES}
    n = DAYS * 86400 // STEP_S
    for tid, p in PROFILES.items():
        for row in range(n):
            ts = START + dt.timedelta(seconds=row * STEP_S)
            wind = round(float(np.clip(nprnd.normal(p["wm"], p["ws"]), p["wmin"], p["wmax"])), 3)
            wind = None if rnd.random() < p["pn"] else wind
            if wind is None:
                power = None
            else:
                power = wind * nprnd.normal(90, 25)
                if rnd.random() < 0.1:
                    power = -abs(power)
                power = round(float(np.clip(power, p["pmin"], p["pmax"])), 2)
                power = None if rnd.random() < p["pn"] else power
            energy = 0.0 if (power is None or power <= 0) else float(np.clip(power * 0.25, 0, p["emax"]))
            per_turbine[tid].append(_msg(tid, row, ts, wind, power, round(energy, 2)))
    # arrivée entrelacée par timestamp
    for row in range(n):
        for tid in PROFILES:
            base.append((tid, json.dumps(per_turbine[tid][row])))
    out = list(base)

    # --- cas limites injectés (tous déterministes) ---
    t0 = START + dt.timedelta(days=1, hours=12)                    # 28/11 12:00, milieu du jeu
    special = []
    # a) wind_speed = 0.0 (division par zéro potentielle)
    special += [("T101", json.dumps(_msg("T101", 900000 + i, t0 + dt.timedelta(seconds=i * 7 + 1), 0.0, 5.0, 1.25)))
                for i in range(5)]
    # b) NaN littéral (json.dumps émet NaN) et valeur aberrante
    special += [("T102", json.dumps(_msg("T102", 900100 + i, t0 + dt.timedelta(seconds=i * 7 + 2), float("nan"), float("nan"), 0.0)))
                for i in range(4)]
    special += [("T103", json.dumps(_msg("T103", 900200, t0 + dt.timedelta(seconds=3), 99.0, 9999.0, 2000.0)))]
    # c) rejets : JSON cassé, éolienne inconnue, timestamp invalide
    special += [("T101", '{"turbine_id": "T101", "data": {BROKEN'),
                ("T999", json.dumps(_msg("T999", 1, t0, 5.0, 400.0, 100.0))),
                ("T102", json.dumps({"turbine_id": "T102", "# row": 900300, "data": {"# Date and time": "pas-une-date",
                                                                                 "Wind speed (m/s)": 5.0, "Energy Export (kWh)": 1.0, "Power (kW)": 4.0}}))]
    out += special
    # d) doublons exacts (rejeu de 50 messages) => doivent être ignorés (même _id)
    out += rnd.sample(base, 50)
    # e) messages TARDIFS : 30 messages du 27/11 renvoyés à la toute fin (hors watermark pour l'agrégat minute)
    out += [m for m in base[:90:3]]  # 30 messages, déjà présents => doublons tardifs
    return out


if __name__ == "__main__":
    from confluent_kafka import Producer
    from config import KAFKA_BOOTSTRAP, PARTITION_BY_TURBINE
    topic = "wind.turbine.sim"
    prod = Producer({"bootstrap.servers": KAFKA_BOOTSTRAP, "enable.idempotence": True, "linger.ms": 50})
    msgs = generate_messages()
    for tid, payload in msgs:
        while True:
            try:
                prod.produce(topic, key=tid, value=payload.encode(), partition=PARTITION_BY_TURBINE.get(tid, -1))
                break
            except BufferError:
                prod.poll(1)
        prod.poll(0)
    prod.flush(30)
    print(f"[SIM] {len(msgs)} messages publiés dans {topic}")

"""Configuration centralisée (surchargeable par variables d'environnement)."""
import os

KAFKA_BOOTSTRAP = os.getenv("KAFKA_BOOTSTRAP", "localhost:9092")
KAFKA_TOPIC = os.getenv("KAFKA_TOPIC", "wind.turbine.raw")
MQTT_HOST = os.getenv("MQTT_HOST", "localhost")
MQTT_PORT = int(os.getenv("MQTT_PORT", "1883"))
MQTT_TOPIC_FILTER = "wind/turbine/data/#"
MONGO_URI = os.getenv("MONGO_URI", "mongodb://localhost:27017")
MONGO_DB = os.getenv("MONGO_DB", "wind_park")
CHECKPOINT_DIR = os.getenv("CHECKPOINT_DIR", "./checkpoints/real")

TURBINES = ["T101", "T102", "T103"]
NUM_PARTITIONS = 3
# Partition explicite par éolienne (voir README : le hash par défaut ne garantit pas 1 clé / partition)
PARTITION_BY_TURBINE = {t: i for i, t in enumerate(TURBINES)}

# Bornes de validation : choix d'ingénierie (le sujet n'en fournit pas)
WIND_MIN, WIND_MAX = 0.0, 60.0          # m/s
POWER_MIN, POWER_MAX = -50.0, 2500.0    # kW (le générateur produit entre ~ -18 et ~ 2072)
ENERGY_MIN, ENERGY_MAX = 0.0, 1000.0    # kWh par message (le générateur plafonne à 412-472)

# Hypothèse à vérifier avec `python src/queries.py sampling`
SAMPLE_SECONDS = float(os.getenv("SAMPLE_SECONDS", "1"))

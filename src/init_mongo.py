"""Crée les index MongoDB. Idempotent."""
from pymongo import MongoClient, ASCENDING, DESCENDING
from config import MONGO_URI, MONGO_DB

db = MongoClient(MONGO_URI)[MONGO_DB]
# 1 index composé : sert "dernières mesures d'une éolienne" ET "historique par période"
db.measurements.create_index([("turbine_id", ASCENDING), ("ts", DESCENDING)], name="turbine_ts")
db.dead_letter.create_index([("reason", ASCENDING)], name="reason")
print(f"[OK] index créés dans {MONGO_DB}:", list(db.measurements.index_information()))

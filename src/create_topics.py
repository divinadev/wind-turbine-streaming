"""Crée les topics Kafka (3 partitions : 1 par éolienne). À lancer une fois."""
from confluent_kafka.admin import AdminClient, NewTopic
from config import KAFKA_BOOTSTRAP, NUM_PARTITIONS

admin = AdminClient({"bootstrap.servers": KAFKA_BOOTSTRAP})
topics = [NewTopic(t, num_partitions=NUM_PARTITIONS, replication_factor=1)
          for t in ("wind.turbine.raw", "wind.turbine.sim")]
for name, fut in admin.create_topics(topics).items():
    try:
        fut.result()
        print(f"[OK] topic {name} créé ({NUM_PARTITIONS} partitions)")
    except Exception as e:  # déjà existant => pas grave
        print(f"[..] {name}: {e}")

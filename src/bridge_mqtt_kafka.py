"""
Nœud 1 : pont MQTT -> Kafka.
- s'abonne à wind/turbine/data/#
- publie le message BRUT (aucun parsing ici : on ne perd rien, le nettoyage est fait par Spark)
- partition choisie explicitement par turbine_id => ordre garanti par éolienne
Compatible paho-mqtt 1.x et 2.x.
"""
import sys
import paho.mqtt.client as mqtt
from confluent_kafka import Producer
from config import (KAFKA_BOOTSTRAP, KAFKA_TOPIC, MQTT_HOST, MQTT_PORT,
                    MQTT_TOPIC_FILTER, PARTITION_BY_TURBINE)

producer = Producer({
    "bootstrap.servers": KAFKA_BOOTSTRAP,
    "enable.idempotence": True,   # pas de doublon dû aux retries du producteur
    "acks": "all",
    "linger.ms": 20,
})
count = 0


def delivery(err, msg):
    if err is not None:
        print(f"[ERREUR Kafka] {err}", file=sys.stderr)


def on_connect(client, userdata, flags, reason_code, properties=None):
    print(f"[MQTT] connecté ({reason_code}), abonnement à {MQTT_TOPIC_FILTER}")
    client.subscribe(MQTT_TOPIC_FILTER)   # ré-abonnement automatique après reconnexion


def on_message(client, userdata, msg):
    global count
    turbine_id = msg.topic.rsplit("/", 1)[-1]               # ex. T101
    partition = PARTITION_BY_TURBINE.get(turbine_id, -1)    # -1 = hash par défaut (inconnu)
    while True:
        try:
            producer.produce(KAFKA_TOPIC, key=turbine_id, value=msg.payload,
                             partition=partition, on_delivery=delivery)
            break
        except BufferError:
            producer.poll(1)
    producer.poll(0)
    count += 1
    if count % 100 == 0:
        print(f"[BRIDGE] {count} messages transmis")


try:
    client = mqtt.Client(mqtt.CallbackAPIVersion.VERSION2, client_id="wind-bridge")  # paho 2.x
except AttributeError:
    client = mqtt.Client(client_id="wind-bridge")                                     # paho 1.x
client.on_connect = on_connect
client.on_message = on_message
client.connect(MQTT_HOST, MQTT_PORT, 60)
try:
    client.loop_forever()
except KeyboardInterrupt:
    pass
finally:
    producer.flush(10)
    print(f"[BRIDGE] arrêt, {count} messages transmis")

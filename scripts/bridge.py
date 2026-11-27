import json
import paho.mqtt.client as mqtt
from kafka import KafkaProducer

# ===== Configuration =====
MQTT_BROKER = "localhost"
MQTT_PORT = 1883
MQTT_TOPIC = "sol/mesures"

KAFKA_BOOTSTRAP = "localhost:29092"   # EXTERNAL listener
KAFKA_TOPIC = "sol"

# ===== Kafka Producer =====
producer = KafkaProducer(
    bootstrap_servers=KAFKA_BOOTSTRAP,
    value_serializer=lambda v: json.dumps(v).encode("utf-8"),
    key_serializer=lambda k: k.encode("utf-8") if k else None,
    acks="all",
)

# ===== MQTT callbacks =====
def on_connect(client, userdata, flags, rc, properties=None):
    if rc == 0:
        print(f"✅ Connecté au broker MQTT ({MQTT_BROKER}:{MQTT_PORT})")
        client.subscribe(MQTT_TOPIC, qos=1)
        print(f"📥 Abonné à '{MQTT_TOPIC}'")
    else:
        print(f"❌ Échec connexion MQTT, rc={rc}")

def on_message(client, userdata, msg):
    try:
        payload = json.loads(msg.payload.decode("utf-8"))
        parcel_id = payload.get("parcel_id", "unknown")

        # Envoi vers Kafka (clé = parcel_id pour partitionnement cohérent)
        producer.send(KAFKA_TOPIC, key=parcel_id, value=payload)
        producer.flush()

        print(f"➡️  MQTT→Kafka | {parcel_id} | {payload['timestamp']}")
    except Exception as e:
        print(f"⚠️  Erreur traitement message : {e}")

def main():
    # التعديل هنا: استعملنا CallbackAPIVersion.VERSION2
    client = mqtt.Client(mqtt.CallbackAPIVersion.VERSION2, client_id="bridge-etudiant1")
    client.on_connect = on_connect
    client.on_message = on_message

    client.connect(MQTT_BROKER, MQTT_PORT, keepalive=60)
    print("🌉 Bridge MQTT→Kafka démarré")
    client.loop_forever()

if __name__ == "__main__":
    main()
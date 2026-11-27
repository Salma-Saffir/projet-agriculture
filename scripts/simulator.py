import json
import random
import time
from datetime import datetime, timezone
import paho.mqtt.client as mqtt

# ===== Configuration =====
MQTT_BROKER = "localhost"
MQTT_PORT = 1883
TOPIC = "sol/mesures"
INTERVAL_SECONDS = 5   # رسالة كل 5 ثواني لكل parcelle

PARCELS = ["P1", "P2", "P3", "P4"]

# ===== مدايات واقعية =====
def generate_measurement(parcel_id: str) -> dict:
    return {
        "parcel_id": parcel_id,
        "timestamp": datetime.now(timezone.utc).isoformat(),
        "N": round(random.uniform(20, 120), 1),
        "P": round(random.uniform(15, 100), 1),
        "K": round(random.uniform(15, 150), 1),
        "ph": round(random.uniform(5.5, 8.0), 2),
        "temperature_c": round(random.uniform(12, 35), 1),
        "air_humidity_pct": round(random.uniform(40, 90), 1),
        "rainfall_mm": round(random.uniform(0, 50), 1),
        "soil_moisture_pct": round(random.uniform(20, 80), 1),
    }

def main():
    client = mqtt.Client(client_id="simulator-etudiant1")
    client.connect(MQTT_BROKER, MQTT_PORT, keepalive=60)
    client.loop_start()

    print(f"🚀 Simulateur démarré — envoi vers topic '{TOPIC}' toutes les {INTERVAL_SECONDS}s")

    try:
        while True:
            for parcel in PARCELS:
                msg = generate_measurement(parcel)
                payload = json.dumps(msg)
                client.publish(TOPIC, payload, qos=1)
                print(f"📤 {parcel} → {payload}")
            time.sleep(INTERVAL_SECONDS)
    except KeyboardInterrupt:
        print("\n🛑 Arrêt du simulateur")
    finally:
        client.loop_stop()
        client.disconnect()

if __name__ == "__main__":
    main()
import json
import os
import time
import sys
from datetime import datetime, timezone
from confluent_kafka import Producer

from kafka import create_topics

fichier_ajoute = ""
if len(sys.argv) >= 2:
    param1 = sys.argv[1]

TOPIC_NAME = "urgences.raw"

create_topics.create_topic(TOPIC_NAME, "localhost:9092")

# --------------------------------------------------
# 1. Configuration du Producer
# --------------------------------------------------
conf = {
    "bootstrap.servers": "localhost:9092",
    "client.id": "urgences-json",
    # Attendre la confirmation des réplicas ISR
    "acks": "all",
    # Activer l'idempotence du Producer
    "enable.idempotence": True
}

# Création du Producer
producer = Producer(conf)

# --------------------------------------------------
# 2. Fonction appelée après l'envoi du message
# --------------------------------------------------
def delivery_callback(err, msg):
    if err is not None:
        print(f"[ERREUR] Envoi échoué : {err}")
    else:
        print(
            f"[OK] Envoyé vers {msg.topic()} "
            f"[partition={msg.partition()}, offset={msg.offset()}]"
        )

def publish_emergency_event(filename:str, filePath: str) -> None:
    payload = {
        "file_path": filePath,
        "timestamp_utc": datetime.now(timezone.utc).isoformat(),
    }

    producer.produce(
        topic=TOPIC_NAME,
        key=filename.encode("utf-8"),  # même clé -> même partition (ordre conservé par hôpital)
        value=json.dumps(payload).encode("utf-8"),
        callback=delivery_callback,
    )
    # Déclenche les callbacks des messages déjà traités
    producer.poll(0)


if __name__ == "__main__":
    filename = os.path.basename(fichier_ajoute)
    publish_emergency_event(filename, fichier_ajoute)
    # Attend que tous les messages soient réellement envoyés avant de quitter
    producer.flush()
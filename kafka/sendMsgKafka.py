import json
import os
import time
import sys
from datetime import datetime, timezone
from pathlib import Path
from confluent_kafka import Producer
from kafka import create_topics

from pathlib import Path

BASE_DIR = Path(__file__).resolve().parent.parent
CA_CERT = BASE_DIR / "configs" / "ca.pem"

print("Chemin du certificat :", CA_CERT)
print("Fichier existe :", CA_CERT.exists())
print("Chemin absolu :", CA_CERT.resolve())

fichier_ajoute = ""
if len(sys.argv) >= 2:
    fichier_ajoute = sys.argv[1]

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
BASE_DIR = Path(__file__).resolve().parent
CA_CERT = BASE_DIR / "config" / "ca.pem"
confAiven = {
    "bootstrap.servers": "kafka-7558a96-mil-28b9.j.aivencloud.com:28371",
    "security.protocol": "SASL_SSL",
    "sasl.mechanisms": "PLAIN",
    "sasl.username": "avnadmin",
    "sasl.password": "AVNS_Qj4-5oONZZbI-oVFP9O",
    "client.id": "urgences-json",
    "acks": "all",
    "ssl.ca.location": "../configs/ca.pem"
}

# Création du Producer
producer = Producer(confAiven)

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
    #fichier_ajoute = "data/sortie-2026-12-27.txt"
    filename = os.path.basename(fichier_ajoute)
    print (filename)
    publish_emergency_event(filename, fichier_ajoute)
    # Attend que tous les messages soient réellement envoyés avant de quitter
    producer.flush()
import json
import time
from datetime import datetime, timezone
from confluent_kafka import Producer

TOPIC_NAME = "urgences.raw"

conf = {
    "bootstrap.servers": "localhost:9092",
    "client.id": "urgences-producer",
}

producer = Producer(conf)


def delivery_callback(err, msg):
    if err is not None:
        print(f"[ERREUR] Envoi échoué : {err}")
    else:
        print(
            f"[OK] Envoyé vers {msg.topic()} "
            f"[partition={msg.partition()}, offset={msg.offset()}]"
        )


def publish_emergency_event(hopital_id: str, taux_occupation: float) -> None:
    payload = {
        "hopital_id": hopital_id,
        "taux_occupation": taux_occupation,
        "timestamp_utc": datetime.now(timezone.utc).isoformat(),
    }

    producer.produce(
        topic=TOPIC_NAME,
        key=hopital_id.encode("utf-8"),  # même clé -> même partition (ordre conservé par hôpital)
        value=json.dumps(payload).encode("utf-8"),
        callback=delivery_callback,
    )
    # Déclenche les callbacks des messages déjà traités
    producer.poll(0)


if __name__ == "__main__":
    exemples = [
        ("CHUM", 118.5),
        ("CUSM", 104.0),
        ("CHUL", 96.2),
    ]

    for hopital, taux in exemples:
        publish_emergency_event(hopital, taux)
        time.sleep(0.5)

    # Attend que tous les messages soient réellement envoyés avant de quitter
    producer.flush()
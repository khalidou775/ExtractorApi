from pathlib import Path
from confluent_kafka.admin import AdminClient, NewTopic

def create_topic(topic_name:str, server:str):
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
    try:
        admin_client = AdminClient(confAiven)


        # Vérifier si le topic existe
        topics = admin_client.list_topics(timeout=10).topics
        if topic_name not in topics:
            topic = NewTopic(
                topic=topic_name,
                num_partitions=2,
                replication_factor=2
            )
            futures = admin_client.create_topics([topic])
            for topic, future in futures.items():
                try:
                    future.result()
                    print(f"Topic '{topic}' créé avec succès.")

                except Exception as e:
                    print(f"Erreur lors de la création du topic : {e}")

        else:
            print(f"Le topic '{topic_name}' existe déjà.")

    except Exception as exc:
        print(f"NewTopic échouée: ({type(exc).__name__})")
        print(f"Exception : {exc}")
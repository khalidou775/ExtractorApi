from confluent_kafka.admin import AdminClient, NewTopic

# Adresse des Brokers du cluster
config = {
    "bootstrap.servers": (
        "localhost:19092,"
        "localhost:29092,"
        "localhost:39092"
    )
}

TOPIC_NAME = "urgences.raw"

# Création du client d'administration
admin = AdminClient(config)

# Définition du Topic
topic = NewTopic(
    topic=TOPIC_NAME,
    num_partitions=3,
    replication_factor=3
)

# Demande de création
futures = admin.create_topics([topic])

# Vérifier le résultat
for topic_name, future in futures.items():
    try:
        future.result()
        print(f"Topic {topic_name} créé avec succès.")

    except Exception as e:
        print(f"Erreur : {e}")
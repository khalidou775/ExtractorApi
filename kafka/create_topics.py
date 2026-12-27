from confluent_kafka.admin import AdminClient, NewTopic

def create_topic(topic_name:str, server:str):
    admin_client = AdminClient({
        "bootstrap.servers": server
    })
    # Vérifier si le topic existe
    topics = admin_client.list_topics(timeout=10).topics
    if topic_name not in topics:
        topic = NewTopic(
            topic=topic_name,
            num_partitions=3,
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
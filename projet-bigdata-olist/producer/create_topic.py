"""Crée le topic Kafka du projet (étape 2), puis affiche sa description.

L'image Kafka « native » ne contient pas kafka-topics.sh : on passe donc par
l'API d'administration de Kafka, avec le client Python kafka-python (choix D5).

Usage (depuis le Mac, Kafka lancé avec ./scripts/start.sh streaming) :
    python producer/create_topic.py                    # 4 partitions (choix D1)
    python producer/create_topic.py --partitions 4 --topic olist.orders
"""
import argparse

from kafka.admin import KafkaAdminClient, NewTopic
from kafka.errors import TopicAlreadyExistsError


def main():
    p = argparse.ArgumentParser(description="Création du topic Kafka Olist")
    # localhost:9094 = listener EXTERNAL publié sur le Mac ; depuis un conteneur ce serait kafka:9092
    p.add_argument("--bootstrap", default="localhost:9094")
    p.add_argument("--topic", default="olist.orders")
    p.add_argument("--partitions", type=int, default=4)  # D1 : 1 partition par cœur du cluster (2 workers × 2)
    args = p.parse_args()

    admin = KafkaAdminClient(bootstrap_servers=args.bootstrap, client_id="olist-admin")
    topic = NewTopic(
        name=args.topic,
        num_partitions=args.partitions,
        replication_factor=1,  # un seul broker : impossible de répliquer davantage
        topic_configs={
            # On garde les messages 30 jours (et pas 7 par défaut) : le streaming peut
            # être relancé depuis le début (startingOffsets=earliest) pendant tout le projet.
            "retention.ms": str(30 * 24 * 3600 * 1000),
        },
    )
    try:
        admin.create_topics([topic])
        print(f"Topic « {args.topic} » créé avec {args.partitions} partitions.")
    except TopicAlreadyExistsError:
        # Création idempotente : relancer le script ne casse rien
        print(f"Topic « {args.topic} » déjà présent : rien à faire.")

    # Contrôle : on relit la description du topic auprès du broker
    for t in admin.describe_topics([args.topic]):
        parts = sorted(t["partitions"], key=lambda x: x["partition_index"])
        print(f"{t['name']} : {len(parts)} partitions")
        for part in parts:
            print(f"  partition {part['partition_index']} -> leader broker {part['leader_id']}, "
                  f"répliques {part['replica_nodes']}, ISR {part['isr_nodes']}")
    admin.close()


if __name__ == "__main__":
    main()

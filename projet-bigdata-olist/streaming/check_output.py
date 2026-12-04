"""Vérifie la sortie du streaming (étape 2) : Parquet valide, quarantaine, doublons, bilan vs Kafka.

Lecture en mode batch, avec un Spark local : on peut le lancer pendant que le streaming
occupe les 4 cœurs du cluster.
    Depuis le Mac  : python streaming/check_output.py
    (option)       : python streaming/check_output.py --kafka localhost:9094   # bilan avec Kafka

IMPORTANT : on lit le DOSSIER (pas un motif *.parquet). Spark utilise alors le journal
_spark_metadata écrit par le sink : seuls les fichiers des micro-batchs validés sont lus.
"""
import argparse

from pyspark.sql import SparkSession
from pyspark.sql import functions as F


def kafka_total(bootstrap, topic):
    """Nombre total de messages dans le topic = somme des offsets de fin des partitions."""
    from kafka import KafkaConsumer, TopicPartition
    c = KafkaConsumer(bootstrap_servers=bootstrap)
    tps = [TopicPartition(topic, p) for p in c.partitions_for_topic(topic)]
    ends = c.end_offsets(tps)
    c.close()
    return {tp.partition: off for tp, off in sorted(ends.items(), key=lambda x: x[0].partition)}


def main():
    p = argparse.ArgumentParser()
    p.add_argument("--base", default=".")
    p.add_argument("--kafka", default=None, help="bootstrap Kafka pour le bilan (ex. localhost:9094)")
    p.add_argument("--topic", default="olist.orders")
    args = p.parse_args()

    spark = (SparkSession.builder.master("local[2]").appName("check-output")
             .config("spark.sql.session.timeZone", "UTC")
             .config("spark.ui.enabled", "false").getOrCreate())
    spark.sparkContext.setLogLevel("ERROR")

    ev = spark.read.parquet(f"{args.base}/data/lake/events")
    qu = spark.read.parquet(f"{args.base}/data/lake/quarantine")
    n_ev, n_qu = ev.count(), qu.count()

    print("=== Événements valides (data/lake/events) ===")
    ev.groupBy("event_type", "source").count().orderBy("event_type").show()
    n_distinct = ev.select("event_id").distinct().count()
    print(f"lignes = {n_ev}, event_id distincts = {n_distinct} -> "
          f"{'AUCUN doublon' if n_ev == n_distinct else 'DOUBLONS PRÉSENTS'}")
    print("Lignes par partition Kafka d'origine :")
    ev.groupBy("kafka_partition").count().orderBy("kafka_partition").show()

    lab = ev.filter("event_type = 'order_delivered'")
    print("=== Label is_delayed (événements order_delivered) ===")
    tot = lab.count()
    (lab.groupBy("is_delayed").count()
     .withColumn("pourcentage", F.round(100 * F.col("count") / F.lit(max(tot, 1)), 2))
     .orderBy("is_delayed").show())

    print("=== Quarantaine (data/lake/quarantine) ===")
    qu.groupBy("rejection_reason", "injected_anomaly").count().orderBy("rejection_reason").show()

    if args.kafka:
        ends = kafka_total(args.kafka, args.topic)
        total = sum(ends.values())
        print("=== Bilan Kafka -> Parquet ===")
        print(f"messages dans Kafka (par partition) : {ends} ; total = {total}")
        print(f"valides {n_ev} + quarantaine {n_qu} = {n_ev + n_qu} ; "
              f"écart (doublons supprimés ou pas encore traités) = {total - n_ev - n_qu}")
    spark.stop()


if __name__ == "__main__":
    main()

"""Application Spark Structured Streaming : Kafka -> contrôles qualité -> Parquet (étape 2).

Lancement (driver dans le conteneur Jupyter, executors sur les 2 workers) :
    docker compose exec jupyter spark-submit /opt/workspace/streaming/stream_orders.py

Deux requêtes de streaming tournent dans la même application :
  1. events     : événements valides et dédoublonnés -> data/lake/events/      (Parquet)
  2. quarantine : messages invalides + raison du rejet -> data/lake/quarantine/ (Parquet)
Chacune a SON PROPRE checkpoint (énoncé 5.2.4) : checkpoints/events et checkpoints/quarantine.
"""
import argparse

from pyspark.sql import SparkSession
from pyspark.sql import functions as F
from pyspark.sql.types import (ArrayType, DoubleType, IntegerType, StringType, StructField,
                               StructType)

# ----------------------------------------------------------------------------------------
# Schéma EXPLICITE du message JSON (énoncé 5.2.2). On n'infère jamais un schéma en streaming :
# le flux n'a pas de « début » à échantillonner, et un schéma figé rend les écarts détectables.
# Les dates restent des chaînes ici ; on les convertit plus bas pour repérer les dates invalides.
# ----------------------------------------------------------------------------------------
ITEM = StructType([
    StructField("order_item_id", IntegerType()),
    StructField("product_id", StringType()),
    StructField("seller_id", StringType()),
    StructField("shipping_limit_date", StringType()),
    StructField("price", DoubleType()),
    StructField("freight_value", DoubleType()),
    StructField("product_category_name", StringType()),
    StructField("product_weight_g", DoubleType()),
    StructField("product_length_cm", DoubleType()),
    StructField("product_height_cm", DoubleType()),
    StructField("product_width_cm", DoubleType()),
    StructField("product_photos_qty", DoubleType()),
    StructField("seller_zip_code_prefix", StringType()),
    StructField("seller_city", StringType()),
    StructField("seller_state", StringType()),
])
PAYMENT = StructType([
    StructField("payment_sequential", IntegerType()),
    StructField("payment_type", StringType()),
    StructField("payment_installments", IntegerType()),
    StructField("payment_value", DoubleType()),
])
ORDER = StructType([
    StructField("customer_id", StringType()),
    StructField("customer_unique_id", StringType()),
    StructField("customer_zip_code_prefix", StringType()),
    StructField("customer_city", StringType()),
    StructField("customer_state", StringType()),
    StructField("order_purchase_timestamp", StringType()),
    StructField("order_approved_at", StringType()),
    StructField("order_estimated_delivery_date", StringType()),
    StructField("items", ArrayType(ITEM)),
    StructField("payments", ArrayType(PAYMENT)),
])
DELIVERY = StructType([
    StructField("order_delivered_customer_date", StringType()),
    StructField("order_estimated_delivery_date", StringType()),
])
EVENT = StructType([
    StructField("event_id", StringType()),
    StructField("event_type", StringType()),
    StructField("event_time", StringType()),
    StructField("order_id", StringType()),
    StructField("source", StringType()),
    StructField("schema_version", IntegerType()),
    StructField("order", ORDER),
    StructField("delivery", DELIVERY),
])

TS = "yyyy-MM-dd HH:mm:ss"


def main():
    p = argparse.ArgumentParser()
    p.add_argument("--bootstrap", default="kafka:9092")  # adresse interne au réseau Docker
    p.add_argument("--topic", default="olist.orders")
    p.add_argument("--base", default="/opt/workspace")   # dossier projet, monté sur tous les nœuds
    # Dossiers de sortie, relatifs à --base. Une démo utilise d'autres dossiers (et un autre topic)
    # pour ne jamais mélanger ses événements avec les données du projet.
    p.add_argument("--lake", default="data/lake")
    p.add_argument("--checkpoints", default="checkpoints")
    p.add_argument("--trigger", default="10 seconds")
    p.add_argument("--max-offsets", type=int, default=20000, help="messages max par micro-batch")
    args = p.parse_args()

    spark = SparkSession.builder.appName(f"olist-stream-{args.topic}").getOrCreate()
    spark.sparkContext.setLogLevel("WARN")

    # --- 1. Lecture DIRECTE du topic Kafka (énoncé 5.2.1) ---------------------------------
    raw = (spark.readStream                       # readStream : DataFrame NON borné (flux)
           .format("kafka")                       # connecteur spark-sql-kafka (jars de l'image)
           .option("kafka.bootstrap.servers", args.bootstrap)
           .option("subscribe", args.topic)
           # Premier démarrage : on lit depuis le début du topic. Ensuite, c'est le checkpoint
           # qui décide où reprendre (cette option est alors ignorée).
           .option("startingOffsets", "earliest")
           # Limite la taille d'un micro-batch : protège la petite mémoire des executors
           .option("maxOffsetsPerTrigger", args.max_offsets)
           .option("includeHeaders", "true")      # pour lire l'en-tête « anomaly » du simulateur
           .load())
    # Colonnes fournies par Kafka : key, value (binaire), topic, partition, offset, timestamp, headers

    # --- 2. Décodage et parsing JSON avec le schéma explicite (énoncé 5.2.2) ------------------
    parsed = (raw
              .withColumn("raw_value", F.col("value").cast("string"))
              .withColumn("e", F.from_json("raw_value", EVENT))   # JSON illisible -> champs null
              .withColumn("injected_anomaly",                       # null pour un message normal
                          F.expr("CAST(filter(headers, h -> h.key = 'anomaly')[0].value AS STRING)"))
              .select("raw_value", "injected_anomaly",
                      F.col("key").cast("string").alias("kafka_key"),
                      F.col("partition").alias("kafka_partition"),
                      F.col("offset").alias("kafka_offset"),
                      F.col("timestamp").alias("kafka_timestamp"),
                      "e.*")
              .withColumn("event_ts", F.to_timestamp("event_time", TS)))

    # --- 3. Contrôles de qualité (énoncé 5.2.3) : première règle violée = raison du rejet -----
    min_price = F.aggregate(F.col("order.items"), F.lit(0.0),
                            lambda acc, it: F.least(acc, F.coalesce(it.price, F.lit(0.0))))
    reason = (F.when(F.col("event_id").isNull() & F.col("order_id").isNull()
                     & F.col("event_type").isNull(), "json_invalide")
              .when(F.col("order_id").isNull(), "order_id_manquant")
              .when(~F.col("event_type").isin("order_approved", "order_delivered"),
                    "event_type_inconnu")
              .when(F.col("event_ts").isNull(), "event_time_invalide")
              .when((F.col("event_type") == "order_approved") & F.col("order").isNull(),
                    "contenu_order_manquant")
              .when((F.col("event_type") == "order_approved") & (min_price < 0), "prix_negatif")
              .when((F.col("event_type") == "order_delivered")
                    & (F.col("delivery.order_delivered_customer_date").isNull()
                       | F.col("delivery.order_estimated_delivery_date").isNull()),
                    "dates_livraison_manquantes"))
    checked = parsed.withColumn("rejection_reason", reason)

    # --- 4a. Événements valides : dédoublonnage + transformations ----------------------------
    valid = (checked.filter(F.col("rejection_reason").isNull())
             # Watermark sur l'heure d'écriture dans Kafka (et non sur event_time) : le rejeu
             # accéléré fait défiler ~2 jours d'historique par seconde, un watermark en temps
             # métier serait trop étroit. Un doublon arrivant moins de 10 min après l'original
             # est supprimé ; l'état correspondant est ensuite purgé (mémoire bornée).
             .withWatermark("kafka_timestamp", "10 minutes")
             .dropDuplicatesWithinWatermark(["event_id"])
             # Label calculé uniquement sur les événements de livraison (énoncé 3.1) :
             # date calendaire réelle strictement postérieure à la date calendaire estimée.
             .withColumn("is_delayed", F.when(
                 F.col("event_type") == "order_delivered",
                 (F.to_date("delivery.order_delivered_customer_date")
                  > F.to_date("delivery.order_estimated_delivery_date")).cast("int")))
             .withColumn("n_items", F.size("order.items"))   # -1 pour un événement delivered
             .withColumn("processed_at", F.current_timestamp())
             .withColumn("event_date", F.to_date("event_ts"))
             .drop("raw_value", "rejection_reason"))

    # --- 4b. Quarantaine : on garde le message brut pour pouvoir l'analyser ou le rejouer ------
    rejected = (checked.filter(F.col("rejection_reason").isNotNull())
                .select("kafka_key", "kafka_partition", "kafka_offset", "kafka_timestamp",
                        "injected_anomaly", "rejection_reason", "raw_value",
                        F.current_timestamp().alias("processed_at")))

    # --- 5. Écriture Parquet, un checkpoint distinct par requête (énoncé 5.2.4) ---------------
    q_events = (valid.writeStream
                .queryName("events")
                .format("parquet")
                .option("path", f"{args.base}/{args.lake}/events")
                # Le checkpoint mémorise les offsets Kafka traités + l'état du dédoublonnage.
                .option("checkpointLocation", f"{args.base}/{args.checkpoints}/events")
                .partitionBy("event_type")      # les deux tables (features / labels) séparées
                .outputMode("append")           # un fichier n'est jamais réécrit
                .trigger(processingTime=args.trigger)
                .start())
    q_quar = (rejected.writeStream
              .queryName("quarantine")
              .format("parquet")
              .option("path", f"{args.base}/{args.lake}/quarantine")
              .option("checkpointLocation", f"{args.base}/{args.checkpoints}/quarantine")
              .outputMode("append")
              .trigger(processingTime=args.trigger)
              .start())

    print("Requêtes démarrées : events, quarantine. Arrêt : Ctrl-C (reprise via les checkpoints).")
    spark.streams.awaitAnyTermination()


if __name__ == "__main__":
    main()

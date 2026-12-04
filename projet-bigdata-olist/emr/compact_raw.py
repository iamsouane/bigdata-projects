"""Compacte les événements du streaming pour l'envoi vers s3://<bucket>/raw/ (étape 4, choix H4 = B).

Le sink fichier du streaming a produit ~300 petits fichiers par type d'événement, plus un journal
_spark_metadata dont les chemins sont absolus (file:/opt/workspace/...) et donc invalides sur S3.
On relit le dossier (Spark suit _spark_metadata : seuls les micro-batchs validés), puis on réécrit
quelques gros fichiers compressés en zstd, SANS _spark_metadata. Aucune ligne n'est modifiée.
    spark-submit emr/compact_raw.py <lake> <sortie>
"""
import sys
from pyspark.sql import SparkSession

lake, out = sys.argv[1], sys.argv[2]
spark = SparkSession.builder.appName("compact-raw").getOrCreate()
for name, part in [("events", "event_type"), ("quarantine", None)]:
    df = spark.read.parquet(f"{lake}/{name}")
    w = df.repartition(2).write.mode("overwrite").option("compression", "zstd")
    (w.partitionBy(part) if part else w).parquet(f"{out}/{name}")
    print(name, "lignes :", df.count(), "| relues après écriture :", spark.read.parquet(f"{out}/{name}").count())
spark.stop()

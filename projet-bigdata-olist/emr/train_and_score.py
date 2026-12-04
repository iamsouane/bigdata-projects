"""Application PySpark autonome (étape 4) : réentraîne le modèle retenu, l'évalue, prédit.

Lancée par spark-submit, en local (cluster Docker) ou sur EMR (step). Aucune interaction.

    spark-submit --py-files ml.zip train_and_score.py \
        --data s3://<bucket>/processed --config s3://<bucket>/application/config_retenue.json \
        --results s3://<bucket>/results

Ce que fait le programme (énoncé, partie D.5) :
  1. relève les versions sur le driver ET sur chaque executor (preuve des dépendances) ;
  2. lit train / validation / test / scoring préparés (Parquet) ;
  3. réapprend sur le TRAIN les paramètres de préparation (plafonds, poids de classe, pipeline)
     et RÉENTRAÎNE le modèle retenu avec les hyperparamètres de l'étape 3b ;
  4. calcule les métriques sur la validation et le test, au seuil retenu sur la validation ;
  5. prédit le risque de retard pour le test et pour les commandes à scorer ;
  6. écrit modèle, métriques et prédictions sous un identifiant d'exécution (run_id).
Les données de test (labellisées) et de scoring (sans label) restent dans des dossiers séparés,
et chaque prédiction porte la colonne `ensemble`.

Compatible Spark 3.5 (EMR 7.x, Python 3.9) et Spark 4.x (cluster local).
"""
import argparse
import json
import socket
import sys
import time

from pyspark.ml import Pipeline
from pyspark.ml.classification import LogisticRegression, RandomForestClassifier
from pyspark.sql import SparkSession
from pyspark.sql import functions as F

from ml import features as fe
from ml import modeling as mo


def versions_on_executors(spark, n=8):
    """Exécute une petite tâche sur chaque executor et renvoie (hôte, python, numpy, pyspark)."""
    def probe(_):
        import platform
        import socket as s
        import numpy
        import pyspark
        try:
            import xgboost
            xgb = xgboost.__version__
        except ImportError:
            xgb = "absent"
        yield (s.gethostname(), platform.python_version(), numpy.__version__, pyspark.__version__, xgb)
    rdd = spark.sparkContext.parallelize(range(n), n)
    return sorted(set(rdd.mapPartitions(probe).collect()))


def build_estimator(cfg):
    """Estimateur du modèle retenu, à partir de la configuration de l'étape 3b."""
    p = cfg["params"]
    if cfg["modele"] == "LogisticRegression":
        return LogisticRegression(featuresCol="features", labelCol=fe.LABEL, weightCol=mo.WEIGHT, **p)
    if cfg["modele"] == "RandomForest":
        return RandomForestClassifier(featuresCol="features", labelCol=fe.LABEL, weightCol=mo.WEIGHT, **p)
    if cfg["modele"] == "XGBoost":
        from xgboost.spark import SparkXGBClassifier
        return SparkXGBClassifier(features_col="features", label_col=fe.LABEL, weight_col=mo.WEIGHT, **p)
    raise ValueError(cfg["modele"])


def write_json(spark, obj, path):
    """Écrit un JSON via Spark (fonctionne en local comme sur S3, contrairement à open())."""
    txt = json.dumps(obj, ensure_ascii=False, indent=2)
    spark.createDataFrame([(txt,)], "value string").coalesce(1).write.mode("overwrite").text(path)


def main():
    a = argparse.ArgumentParser()
    a.add_argument("--data", required=True, help="dossier des données préparées (train/, validation/, test/, scoring/)")
    a.add_argument("--config", required=True, help="config_retenue.json (modèle, hyperparamètres, seuil)")
    a.add_argument("--results", required=True, help="dossier racine des résultats")
    a.add_argument("--run-id", default=time.strftime("%Y%m%d-%H%M%S"))
    args = a.parse_args()

    spark = SparkSession.builder.appName(f"olist-train-and-score-{args.run_id}").getOrCreate()
    spark.sparkContext.setLogLevel("WARN")
    t_start = time.time()
    log = lambda *m: print("[olist]", *m, flush=True)

    # 1. Versions : driver puis executors
    import numpy, pyspark
    env = {"driver": {"hote": socket.gethostname(), "python": sys.version.split()[0],
                      "pyspark": pyspark.__version__, "numpy": numpy.__version__},
           "executors": [dict(zip(["hote", "python", "numpy", "pyspark", "xgboost"], v))
                         for v in versions_on_executors(spark)],
           "master": spark.sparkContext.master, "parallelisme": spark.sparkContext.defaultParallelism}
    log("environnement :", json.dumps(env, ensure_ascii=False))

    # Configuration retenue à l'étape 3b (lue via Spark : chemin local ou s3://)
    cfg = json.loads(spark.sparkContext.wholeTextFiles(args.config).first()[1])
    log("configuration retenue :", json.dumps(cfg, ensure_ascii=False))

    # 2. Données préparées
    sets = {n: spark.read.parquet(f"{args.data}/{n}") for n in ["train", "validation", "test", "scoring"]}
    counts = {n: d.count() for n, d in sets.items()}
    log("lignes :", counts)

    # 3. Préparation apprise sur le train + réentraînement du modèle retenu
    train = sets["train"]
    caps, w_pos = mo.fit_caps(train), mo.class_weight(train)
    train_b = mo.base_frame(train, caps, w_pos).cache()
    t0 = time.time()
    pipeline = Pipeline(stages=mo.prep_stages(cfg["preparation_lineaire"]) + [build_estimator(cfg)])
    model = pipeline.fit(train_b)
    train_s = round(time.time() - t0, 1)
    log(f"modèle {cfg['modele']} réentraîné en {train_s} s (poids d'un retard = {w_pos:.2f})")

    # 4. Métriques au seuil retenu sur la validation (pas de nouveau réglage ici)
    seuil = float(cfg["seuil"])
    preds, metrics = {}, {}
    for name in ["validation", "test", "scoring"]:
        p = mo.with_proba(model.transform(mo.base_frame(sets[name], caps)))
        p = (p.withColumn("prediction", (F.col("p_delay") >= seuil).cast("int"))
              .withColumn("probability_delay", F.round("p_delay", 6))
              .withColumn("ensemble", F.lit(name))
              .withColumn("run_id", F.lit(args.run_id)))
        cols = ["order_id", "prediction", "probability_delay", "ensemble", "run_id", "approved_ts"]
        preds[name] = p.select(cols + ([fe.LABEL] if fe.LABEL in p.columns else [])).cache()
        if fe.LABEL in p.columns:
            m = mo.at_threshold(preds[name].withColumnRenamed("probability_delay", "p_delay"), seuil)
            metrics[name] = {k: (round(v, 4) if isinstance(v, float) else v) for k, v in m.items()}
            log(f"{name} :", json.dumps(metrics[name]))

    # 5-6. Écritures, toutes sous le même run_id
    r = args.results.rstrip("/")
    model.write().overwrite().save(f"{r}/model/run_id={args.run_id}")
    for name in ["test", "scoring"]:
        out = f"{r}/predictions/run_id={args.run_id}/{name}"
        preds[name].coalesce(1).write.mode("overwrite").parquet(out)
        (preds[name].select("order_id", "prediction", "probability_delay")
         .coalesce(1).write.mode("overwrite").option("header", True).csv(f"{out}_csv"))
    n_alertes = preds["scoring"].filter("prediction = 1").count()
    report = {"run_id": args.run_id, "modele": cfg["modele"], "params": cfg["params"], "seuil": seuil,
              "donnees": args.data, "lignes": counts, "poids_retard_train": w_pos, "plafonds_train": caps,
              "duree_entrainement_s": train_s, "duree_totale_s": round(time.time() - t_start, 1),
              "metriques": metrics, "scoring_alertes": n_alertes, "environnement": env}
    write_json(spark, report, f"{r}/metrics/run_id={args.run_id}")
    log(f"terminé : {r}/{{model,metrics,predictions}}/run_id={args.run_id} | "
        f"scoring : {n_alertes} alertes sur {counts['scoring']} commandes")
    spark.stop()


if __name__ == "__main__":
    main()

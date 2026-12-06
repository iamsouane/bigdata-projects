"""Modélisation (étape 3b) : pipeline de préparation, 3 familles de modèles, métriques.

Module partagé avec l'application EMR (étape 4). Compatible Spark 3.5 / 4.x et xgboost 2.1 / 3.x :
on n'utilise que des paramètres présents dans les deux versions.

Choix de l'étudiant : E1 = poids de classe, E2 = PR-AUC pour choisir le modèle,
E3 = seuil maximisant F2 (sur la validation), E4 = petite grille sur la validation fixe.
"""
import time

from pyspark.ml import Pipeline, PipelineModel
from pyspark.ml.classification import LogisticRegression, RandomForestClassifier
from pyspark.ml.evaluation import BinaryClassificationEvaluator
from pyspark.ml.feature import (Imputer, OneHotEncoder, SQLTransformer, StandardScaler,
                                StringIndexer, VectorAssembler)
from pyspark.ml.functions import vector_to_array
from pyspark.sql import DataFrame
from pyspark.sql import functions as F

from ml.features import BIN_FEATURES, CAT_FEATURES, LABEL, NUM_FEATURES

WEIGHT = "class_weight"
# Variables très asymétriques (longue queue à droite, toujours >= 0) : log1p pour la LR
SKEWED = ["approval_hours", "price_total", "freight_total", "freight_ratio",
          "weight_total_g", "volume_total_cm3", "distance_km"]
# Variables continues plafonnées aux quantiles 1 % / 99 % du TRAIN (gestion des outliers)
CAPPED = ["est_delivery_days", "approval_hours", "shipping_limit_days", "price_total",
          "freight_total", "freight_ratio", "weight_total_g", "volume_total_cm3"]
THRESHOLDS = [i / 100 for i in range(1, 100)]   # seuils testés pour F2 : 0,01 à 0,99


# ----------------------------------------------------------------------------------------
# 1. Paramètres appris sur le train : plafonds des outliers et poids de classe
# ----------------------------------------------------------------------------------------
def fit_caps(train: DataFrame) -> dict:
    """Quantiles 1 % et 99 % de chaque variable plafonnée, calculés sur le train seul.

    approxQuantile est un algorithme distribué (Greenwald-Khanna) : chaque executor résume
    ses partitions, le driver fusionne les résumés ; erreur relative 0,001.
    """
    q = train.approxQuantile(CAPPED, [0.01, 0.99], 0.001)
    return {c: (lo, hi) for c, (lo, hi) in zip(CAPPED, q)}


def class_weight(train: DataFrame) -> float:
    """Poids d'un retard = nb d'« à l'heure » / nb de retards (~15,5 au train).

    Les deux classes pèsent alors autant dans la fonction de perte, sans dupliquer de lignes.
    """
    r = train.agg(F.sum(F.col(LABEL)).alias("pos"), F.count("*").alias("n")).first()
    return (r["n"] - r["pos"]) / r["pos"]


def base_frame(df: DataFrame, caps: dict, w_pos: float = None) -> DataFrame:
    """Typage, plafonnement, catégories manquantes et poids : identique pour tous les ensembles."""
    for c in NUM_FEATURES + BIN_FEATURES:
        df = df.withColumn(c, F.col(c).cast("double"))          # Imputer exige des doubles
    for c, (lo, hi) in caps.items():
        df = df.withColumn(c, F.least(F.greatest(F.col(c), F.lit(lo)), F.lit(hi)))
    df = df.fillna("inconnu", subset=CAT_FEATURES).fillna(0.0, subset=BIN_FEATURES)
    if w_pos is not None and LABEL in df.columns:
        df = df.withColumn(WEIGHT, F.when(F.col(LABEL) == 1, F.lit(w_pos)).otherwise(F.lit(1.0)))
    return df


# ----------------------------------------------------------------------------------------
# 2. Pipeline de préparation (fit sur le train, transform partout)
# ----------------------------------------------------------------------------------------
def prep_stages(linear: bool, num_features: list = None) -> list:
    """Étapes de préparation. linear=True : version LR (log1p + standardisation).

    Les arbres (RF, XGBoost) découpent sur des seuils : une transformation monotone (log)
    ou un changement d'échelle ne change rien pour eux, on s'en passe.
    """
    stages = []
    num = list(num_features or NUM_FEATURES)
    if linear:
        # SQLTransformer : une requête SQL comme étape de pipeline ; __THIS__ = le DataFrame courant.
        # Rien n'est appris ici : log1p est une formule fixe.
        exprs = ", ".join(f"log1p({c}) AS {c}_log" for c in SKEWED if c in num)
        stages.append(SQLTransformer(statement=f"SELECT *, {exprs} FROM __THIS__"))
        num = [f"{c}_log" if c in SKEWED else c for c in num]
    imp = [f"{c}_imp" for c in num]
    # Imputer : remplace les null par la MÉDIANE apprise au fit (donc sur le train)
    stages.append(Imputer(inputCols=num, outputCols=imp, strategy="median"))
    # StringIndexer : catégorie -> indice (par fréquence au train) ; « keep » = indice réservé
    # aux catégories jamais vues (ex. un état absent du train) au lieu d'une erreur
    idx = [f"{c}_idx" for c in CAT_FEATURES]
    stages.append(StringIndexer(inputCols=CAT_FEATURES, outputCols=idx, handleInvalid="keep"))
    # OneHotEncoder : indice -> vecteur creux 0/1 (évite un ordre artificiel entre les états)
    ohe = [f"{c}_ohe" for c in CAT_FEATURES]
    stages.append(OneHotEncoder(inputCols=idx, outputCols=ohe, handleInvalid="keep"))
    # VectorAssembler : rassemble toutes les colonnes en UN vecteur « features », le format
    # attendu par tous les algorithmes de pyspark.ml et par xgboost.spark
    out = "features_raw" if linear else "features"
    stages.append(VectorAssembler(inputCols=imp + ohe + BIN_FEATURES, outputCol=out))
    if linear:
        # StandardScaler : moyenne 0, écart-type 1 (appris au fit). Nécessaire pour que la
        # régularisation de la LR pénalise toutes les variables de façon comparable.
        stages.append(StandardScaler(inputCol=out, outputCol="features", withMean=True, withStd=True))
    return stages


# ----------------------------------------------------------------------------------------
# 3. Grilles d'hyperparamètres (choix E4 = A)
# ----------------------------------------------------------------------------------------
def model_grid(num_workers: int = 2) -> list:
    """Liste (famille, nom de configuration, estimateur, préparation linéaire ?)."""
    grid = []
    for reg in [0.0, 0.01, 0.1]:
        for en in [0.0, 0.5]:   # 0 = ridge (L2), 0,5 = mélange L1/L2 (elastic net)
            grid.append(("LogisticRegression", f"regParam={reg}, elasticNet={en}",
                         LogisticRegression(featuresCol="features", labelCol=LABEL, weightCol=WEIGHT,
                                            regParam=reg, elasticNetParam=en, maxIter=100), True))
    for trees in [50, 100]:
        for depth in [8, 12]:
            grid.append(("RandomForest", f"numTrees={trees}, maxDepth={depth}",
                         RandomForestClassifier(featuresCol="features", labelCol=LABEL, weightCol=WEIGHT,
                                                numTrees=trees, maxDepth=depth, seed=42,
                                                featureSubsetStrategy="sqrt"), False))
    for depth in [4, 6]:
        for n in [200, 400]:
            grid.append(("XGBoost", f"max_depth={depth}, n_estimators={n}", _xgb(depth, n, num_workers), False))
    return grid


def _xgb(depth: int, n: int, num_workers: int):
    # Import local : le module reste importable sur une machine sans xgboost
    from xgboost.spark import SparkXGBClassifier
    # SparkXGBClassifier : estimateur Spark ML. Au fit, les données sont réparties en
    # num_workers partitions ; chaque partition est traitée par UNE tâche Spark (sur un
    # executor) qui entraîne XGBoost sur sa part, et les tâches synchronisent les histogrammes
    # (communication « rabit/collective ») à chaque arbre : l'entraînement est distribué.
    return SparkXGBClassifier(features_col="features", label_col=LABEL, weight_col=WEIGHT,
                              num_workers=num_workers, max_depth=depth, n_estimators=n,
                              learning_rate=0.1, subsample=0.8, colsample_bytree=0.8,
                              random_state=42)


# ----------------------------------------------------------------------------------------
# 4. Métriques
# ----------------------------------------------------------------------------------------
def with_proba(pred: DataFrame) -> DataFrame:
    """Probabilité de retard (2e composante du vecteur « probability »)."""
    return pred.withColumn("p_delay", vector_to_array("probability")[1])


def auc_metrics(pred: DataFrame) -> dict:
    """ROC-AUC et PR-AUC (indépendantes du seuil), calculées par Spark."""
    ev = BinaryClassificationEvaluator(rawPredictionCol="p_delay", labelCol=LABEL)
    return {"roc_auc": ev.setMetricName("areaUnderROC").evaluate(pred),
            "pr_auc": ev.setMetricName("areaUnderPR").evaluate(pred)}


def confusion_by_threshold(pred: DataFrame, thresholds=THRESHOLDS) -> list:
    """Matrices de confusion pour tous les seuils en UNE seule agrégation distribuée."""
    y, p = F.col(LABEL), F.col("p_delay")
    aggs = []
    for i, t in enumerate(thresholds):
        aggs += [F.sum(((p >= t) & (y == 1)).cast("long")).alias(f"tp{i}"),
                 F.sum(((p >= t) & (y == 0)).cast("long")).alias(f"fp{i}")]
    r = pred.agg(F.sum(y).alias("pos"), F.count("*").alias("n"), *aggs).first()
    out = []
    for i, t in enumerate(thresholds):
        tp, fp = r[f"tp{i}"], r[f"fp{i}"]
        out.append(scores(t, tp, fp, r["pos"] - tp, r["n"] - r["pos"] - fp))
    return out


def scores(t, tp, fp, fn, tn) -> dict:
    prec = tp / (tp + fp) if tp + fp else 0.0
    rec = tp / (tp + fn) if tp + fn else 0.0
    f = lambda b: (1 + b * b) * prec * rec / (b * b * prec + rec) if prec + rec else 0.0
    return {"seuil": t, "tp": tp, "fp": fp, "fn": fn, "tn": tn,
            "precision": prec, "recall": rec, "f1": f(1), "f2": f(2)}


def best_f2(rows: list) -> dict:
    """Seuil maximisant F2 (choix E3 = B : le recall compte 2 fois plus que la precision)."""
    return max(rows, key=lambda r: r["f2"])


def at_threshold(pred: DataFrame, t: float) -> dict:
    """Métriques complètes à un seuil fixé (utilisé sur le test avec le seuil de la validation)."""
    return {**auc_metrics(pred), **confusion_by_threshold(pred, [t])[0]}


# ----------------------------------------------------------------------------------------
# 5. Entraînement d'une configuration
# ----------------------------------------------------------------------------------------
def fit_eval(prep_model: PipelineModel, estimator, train_p: DataFrame, val_p: DataFrame):
    """Entraîne sur le train préparé, évalue sur la validation. Renvoie (modèle, métriques)."""
    t0 = time.time()
    model = estimator.fit(train_p)
    secs = time.time() - t0
    pred = with_proba(model.transform(val_p)).select(LABEL, "p_delay").cache()
    rows = confusion_by_threshold(pred)
    m = {**auc_metrics(pred), **best_f2(rows), "train_s": round(secs, 1)}
    pred.unpersist()
    return model, m


def full_model(prep_model: PipelineModel, model) -> PipelineModel:
    """Pipeline complet (préparation + modèle) : ce qui est sauvegardé et réutilisé."""
    return PipelineModel(stages=list(prep_model.stages) + [model])

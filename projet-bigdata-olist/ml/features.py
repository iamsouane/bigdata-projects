"""Préparation des données ML (étape 3a) : événements Parquet -> table « 1 ligne par commande ».

Module partagé : le notebook 01_preparation l'importe, et l'application EMR (étape 4) l'importera
aussi. Une seule source de vérité pour la préparation (choix D4).

Règle anti-fuite (énoncé 3.2) : l'instant de prédiction est `order_approved_at`.
  - les FEATURES viennent uniquement des événements `order_approved` (+ la table de référence
    statique de géolocalisation) ;
  - le LABEL vient uniquement des événements `order_delivered`.
Les colonnes `label_*` sont gardées pour les contrôles (purge, vérifications) mais ne doivent
JAMAIS entrer dans le vecteur de features : la liste des features est fixée ci-dessous.
"""
import json
from datetime import datetime

from pyspark.sql import DataFrame, SparkSession, Window
from pyspark.sql import functions as F

TS = "yyyy-MM-dd HH:mm:ss"  # format des horodatages Olist (sans fuseau, lus en UTC)

# --- Découpage chronologique (choix D1 = option C2 : embargo + purge) ----------------------
START = "2017-01-01"        # 2016 exclue : 267 commandes, période presque vide et atypique
TRAIN_END = "2018-03-01"    # train      : validée avant le 01-03-2018 ...
VAL_START = "2018-04-01"    #              ... ET livrée avant le 01-04-2018 (purge)
                            # mars 2018 = EMBARGO : dans aucun ensemble (tampon d'un mois)
TEST_START = "2018-06-01"   # validation : validée en avril-mai 2018
END = "2018-09-01"          # test       : validée de juin à août 2018

TOP_CATEGORIES = 15         # catégories les plus fréquentes DU TRAIN ; les autres -> « autre »

# --- Liste fermée des features (tout ce qui n'est pas ici n'entre pas dans le modèle) -------
NUM_FEATURES = [
    "est_delivery_days",     # délai promis au client (estimée - achat), affiché dès l'achat
    "approval_hours",        # temps de validation du paiement (validée - achat)
    "shipping_limit_days",   # délai laissé au vendeur pour remettre au transporteur (fixé à la validation)
    "n_items", "n_sellers", "n_products",
    "price_total", "freight_total", "freight_ratio",
    "weight_total_g", "volume_total_cm3", "photos_mean",
    "payment_installments_max", "n_payments",
    "distance_km",           # distance client - vendeur principal (géolocalisation, D2 = B)
    # purchase_month RETIRÉ (choix F1 = A, étape 3b) : chaque mois du calendrier n'existe qu'une
    # fois dans le train ; les arbres apprenaient des événements ponctuels (Black Friday 2017,
    # crise de février-mars 2018) -> XGBoost : ROC-AUC 0,660 avec, 0,708 sans (validation).
    "approved_dow", "approved_hour",
]
CAT_FEATURES = ["customer_state", "seller_state", "category_grp", "payment_type_main"]
BIN_FEATURES = ["same_state"]
LABEL = "is_delayed"


def read_events(spark: SparkSession, lake: str) -> DataFrame:
    """Lit les événements validés du streaming.

    On lit le DOSSIER : Spark suit `_spark_metadata` et n'expose que les fichiers des micro-batchs
    validés. dropDuplicates(event_id) = filet de sécurité batch pour les doublons arrivés au-delà
    du watermark de 10 min (étape 2).
    """
    ev = spark.read.parquet(f"{lake}/events")
    return ev.filter(F.col("source") == "historical").dropDuplicates(["event_id"])


def read_geolocation(spark: SparkSession, path: str) -> DataFrame:
    """Table de référence : 1 point (lat, lng moyens) par préfixe de code postal.

    Lu SANS inferSchema : le préfixe doit rester une chaîne (« 01037 »), sinon le zéro initial
    serait perdu et la jointure avec les événements échouerait.
    Filtre géographique : le fichier contient quelques points aberrants hors du Brésil.
    """
    g = spark.read.option("header", True).csv(path)
    g = (g.select(F.col("geolocation_zip_code_prefix").alias("zip"),
                  F.col("geolocation_lat").cast("double").alias("lat"),
                  F.col("geolocation_lng").cast("double").alias("lng"))
         .filter(F.col("lat").between(-34.0, 5.5) & F.col("lng").between(-74.0, -34.0)))
    return g.groupBy("zip").agg(F.avg("lat").alias("lat"), F.avg("lng").alias("lng"))


def _haversine_km(lat1, lng1, lat2, lng2):
    """Distance à vol d'oiseau (km) entre deux points, calculée par des expressions Spark."""
    r = F.lit(6371.0)
    dlat = F.radians(lat2 - lat1)
    dlng = F.radians(lng2 - lng1)
    a = (F.sin(dlat / 2) ** 2
         + F.cos(F.radians(lat1)) * F.cos(F.radians(lat2)) * F.sin(dlng / 2) ** 2)
    return 2 * r * F.asin(F.sqrt(a))


def build_orders(events: DataFrame, geo: DataFrame) -> DataFrame:
    """Une ligne par commande validée, avec ses features (aucune information postérieure)."""
    ap = events.filter(F.col("event_type") == "order_approved").select("order_id", "order.*")
    ap = (ap.withColumn("purchase_ts", F.to_timestamp("order_purchase_timestamp", TS))
            .withColumn("approved_ts", F.to_timestamp("order_approved_at", TS))
            .withColumn("estimated_ts", F.to_timestamp("order_estimated_delivery_date", TS)))

    # --- Agrégation des articles : N lignes (article) -> 1 ligne (commande) ----------------
    # explode crée une ligne par article ; le « vendeur principal » est celui de l'article
    # le plus cher (max_by) : c'est lui qui pèse le plus dans l'expédition.
    it = ap.select("order_id", F.explode("items").alias("i")).select("order_id", "i.*")
    it = it.withColumn("volume_cm3",
                       F.col("product_length_cm") * F.col("product_height_cm") * F.col("product_width_cm"))
    items = it.groupBy("order_id").agg(
        F.count("*").alias("n_items"),
        F.countDistinct("seller_id").alias("n_sellers"),
        F.countDistinct("product_id").alias("n_products"),
        F.sum("price").alias("price_total"),
        F.sum("freight_value").alias("freight_total"),
        F.sum("product_weight_g").alias("weight_total_g"),
        F.sum("volume_cm3").alias("volume_total_cm3"),
        F.avg("product_photos_qty").alias("photos_mean"),
        F.max(F.to_timestamp("shipping_limit_date", TS)).alias("shipping_limit_ts"),
        F.max_by("product_category_name", "price").alias("category_main"),
        F.max_by("seller_state", "price").alias("seller_state"),
        F.max_by("seller_zip_code_prefix", "price").alias("seller_zip"),
    )

    # --- Agrégation des paiements : moyen de paiement principal = celui du plus gros montant ---
    pay = (ap.select("order_id", F.explode("payments").alias("p")).select("order_id", "p.*")
             .groupBy("order_id").agg(
                 F.count("*").alias("n_payments"),
                 F.max("payment_installments").alias("payment_installments_max"),
                 F.max_by("payment_type", "payment_value").alias("payment_type_main")))

    # Jointures gauches : on garde toutes les commandes ; les manques deviennent des null,
    # traités ensuite par le pipeline (Imputer) ou filtrés (commandes sans article).
    df = (ap.select("order_id", "customer_zip_code_prefix", "customer_state",
                    "purchase_ts", "approved_ts", "estimated_ts")
            .join(items, "order_id", "left")
            .join(pay, "order_id", "left"))

    # --- Distance : 2 jointures sur la table de référence (client, puis vendeur) -----------
    gc = geo.select(F.col("zip").alias("customer_zip_code_prefix"),
                    F.col("lat").alias("c_lat"), F.col("lng").alias("c_lng"))
    gs = geo.select(F.col("zip").alias("seller_zip"),
                    F.col("lat").alias("s_lat"), F.col("lng").alias("s_lng"))
    df = (df.join(F.broadcast(gc), "customer_zip_code_prefix", "left")   # broadcast : ~19 000 lignes,
            .join(F.broadcast(gs), "seller_zip", "left"))                # copiée sur chaque executor

    hours = lambda a, b: (F.col(a).cast("long") - F.col(b).cast("long")) / 3600.0
    return (df
        .withColumn("est_delivery_days", hours("estimated_ts", "purchase_ts") / 24)
        .withColumn("approval_hours", hours("approved_ts", "purchase_ts"))
        .withColumn("shipping_limit_days", hours("shipping_limit_ts", "approved_ts") / 24)
        .withColumn("freight_ratio", F.col("freight_total") / F.greatest(F.col("price_total"), F.lit(0.01)))
        .withColumn("distance_km", _haversine_km(F.col("c_lat"), F.col("c_lng"), F.col("s_lat"), F.col("s_lng")))
        .withColumn("same_state", (F.col("customer_state") == F.col("seller_state")).cast("int"))
        .withColumn("approved_dow", F.dayofweek("approved_ts"))
        .withColumn("approved_hour", F.hour("approved_ts"))
        .withColumn("category_main", F.coalesce("category_main", F.lit("inconnue")))
        .fillna(0, subset=["n_items"])     # commande sans article : left join -> null -> 0
        .drop("c_lat", "c_lng", "s_lat", "s_lng", "seller_zip", "customer_zip_code_prefix"))


def build_labels(events: DataFrame) -> DataFrame:
    """Label par commande, depuis les seuls événements de livraison (calculé en streaming)."""
    return (events.filter(F.col("event_type") == "order_delivered")
            .select("order_id", F.col("is_delayed"),
                    F.to_timestamp("delivery.order_delivered_customer_date", TS).alias("label_delivered_ts")))


def split(orders: DataFrame, labels: DataFrame):
    """Sépare labellisées / à scorer, puis découpe chronologiquement (option C2).

    Purge seule (option C1) testée puis rejetée : elle retirait 3 778 commandes de fin mars
    dont 39,6 % en retard (les retards arrivent plus tard, donc dépassent la coupure) ->
    biais de sélection. Avec un embargo d'un mois, la purge ne retire plus que ~300 lignes.

    Renvoie (train, validation, test, scoring, stats) ; stats quantifie chaque règle.
    """
    labeled = orders.join(labels, "order_id", "inner")
    # À scorer : validées SANS événement de livraison, et avec au moins un article (D3 = B).
    no_label = orders.join(labels, "order_id", "left_anti")
    scoring = no_label.filter(F.col("n_items") > 0)

    a = F.col("approved_ts")
    in_period = labeled.filter((a >= START) & (a < END))
    embargo = in_period.filter((a >= TRAIN_END) & (a < VAL_START))
    train_all = in_period.filter(a < TRAIN_END)
    # PURGE : au 01-04-2018, le label d'une commande encore en transit n'est pas connu.
    train = train_all.filter(F.col("label_delivered_ts") < VAL_START)
    val = in_period.filter((a >= VAL_START) & (a < TEST_START))
    test = in_period.filter(a >= TEST_START)

    stats = {
        "commandes_validees": orders.count(),
        "labellisees": labeled.count(),
        "hors_periode_ecartees": labeled.count() - in_period.count(),
        "embargo_mars_2018_ecartees": embargo.count(),
        "train_avant_purge": train_all.count(),
        "purgees_livrees_apres_coupure": train_all.count() - train.count(),
        "sans_label": no_label.count(),
        "sans_label_sans_article_ecartees": no_label.count() - scoring.count(),
    }
    return train, val, test, scoring, stats


def fit_category_groups(train: DataFrame, k: int = TOP_CATEGORIES) -> list:
    """Top-k des catégories, appris sur le TRAIN seul (sinon fuite de la validation / du test)."""
    rows = (train.groupBy("category_main").count()
            .orderBy(F.desc("count"), "category_main").limit(k).collect())
    return [r["category_main"] for r in rows]


def apply_category_groups(df: DataFrame, top: list) -> DataFrame:
    return df.withColumn("category_grp",
                         F.when(F.col("category_main").isin(top), F.col("category_main"))
                          .otherwise(F.lit("autre")))


def output_columns(with_label: bool) -> list:
    """Colonnes enregistrées : identifiant, date de prédiction, features, puis label et contrôles."""
    cols = ["order_id", "approved_ts"] + NUM_FEATURES + CAT_FEATURES + BIN_FEATURES
    return cols + ([LABEL, "label_delivered_ts"] if with_label else [])


def prepare(spark: SparkSession, lake: str, geo_csv: str, out: str) -> dict:
    """Chaîne complète : lecture, features, découpage, écriture Parquet + métadonnées JSON."""
    events = read_events(spark, lake).cache()
    orders = build_orders(events, read_geolocation(spark, geo_csv)).cache()
    train, val, test, scoring, stats = split(orders, build_labels(events))

    top = fit_category_groups(train)
    sets = {"train": (train, True), "validation": (val, True), "test": (test, True),
            "scoring": (scoring, False)}
    meta = {"genere_le": datetime.now().isoformat(timespec="seconds"),
            "decoupage": {"debut": START, "debut_validation": VAL_START,
                          "fin_train": TRAIN_END, "debut_test": TEST_START, "fin": END,
                          "embargo": "[fin_train, debut_validation) : dans aucun ensemble",
                          "purge_train": "label_delivered_ts < debut_validation"},
            "top_categories_train": top, "features_numeriques": NUM_FEATURES,
            "features_categorielles": CAT_FEATURES, "features_binaires": BIN_FEATURES,
            "label": LABEL, "filtrage": stats, "ensembles": {}}
    for name, (df, with_label) in sets.items():
        df = apply_category_groups(df, top).select(output_columns(with_label))
        # coalesce(2) : ~100 000 lignes au total, inutile de produire 8 petits fichiers par ensemble
        df.coalesce(2).write.mode("overwrite").parquet(f"{out}/{name}")
        d = spark.read.parquet(f"{out}/{name}")
        info = {"lignes": d.count()}
        if with_label:
            r = d.agg(F.sum(LABEL).alias("pos"), F.min("approved_ts").alias("min"),
                      F.max("approved_ts").alias("max")).first()
            info.update(retards=int(r["pos"]), taux_retard_pct=round(100 * r["pos"] / info["lignes"], 2),
                        premiere_validation=str(r["min"]), derniere_validation=str(r["max"]))
        meta["ensembles"][name] = info
    with open(f"{out}/metadata.json", "w", encoding="utf-8") as f:
        json.dump(meta, f, ensure_ascii=False, indent=2)
    events.unpersist(); orders.unpersist()
    return meta

# Rapport — Plateforme Big Data e-commerce (Olist) : analyse en flux et prédiction des retards

**Binôme : Serigne Ismaila SOUANE, Moussa NIANG** · M2 SI, Université Alioune Diop de Bambey · module Big Data & NoSQL · décembre 2026

> Rapport de synthèse. Les décisions détaillées, les chiffres complets et les difficultés sont dans `docs/journal.md` ; la reproduction pas à pas dans `README.md`.

## 0. Architecture et flux de données
Chaîne obligatoire respectée : **simulateur Python → topic Kafka partitionné → Spark Structured Streaming sur cluster Docker → Parquet → Amazon S3 → application PySpark autonome sur EMR → modèle, métriques et prédictions dans S3.** Instant de prédiction : la **validation de la commande** (`order_approved_at`) ; deux types d'événements (`order_approved` porte les features, `order_delivered` porte le label) rendent l'anti-fuite structurelle.

![Architecture](captures/00b_architecture.png)

## 1. Données et cible (étape 0)
- Dataset Olist : 9 fichiers CSV, 99 441 commandes (2016-09 → 2018-10).
- Cible : `is_delayed = 1` si `date(order_delivered_customer_date) > date(order_estimated_delivery_date)`, sur les commandes `delivered` ayant les deux dates : **96 470 commandes, 6,77 % en retard** (classes déséquilibrées, ~1 pour 14).
- Anti-fuite : la prédiction a lieu à `order_approved_at` ; aucune information postérieure n'est utilisée comme variable.

![Environnement (sortie de terminal rendue en image)](captures/00_environnement.png)

## 2. Cluster Docker (étape 1 bis)
**Architecture.** 1 master Spark, 2 workers (2 cœurs, executor de 512 Mo), 1 conteneur Jupyter qui sert de driver, 1 broker Kafka en mode KRaft (sans ZooKeeper), tous sur le réseau Docker `olist-net`. Le dossier du projet est monté au même chemin dans les conteneurs Spark.

**Choix techniques.** Spark 4.3.0 (Scala 2.13, Java 21, Python 3.12), Kafka 4.3.2 natif, xgboost 3.4.1. Contrainte : machine de 8 Go et réseau de 10 à 20 Ko/s, d'où une image construite à partir du pyspark déjà présent sur le disque (aucun téléchargement de Spark).

**Volumes, réseau, ressources, arrêt (partie B.5).** Réseau bridge `olist-net` : les conteneurs se joignent par leur nom (`spark-master`, `kafka`, `jupyter`). Kafka a deux listeners annoncés : `kafka:9092` pour les conteneurs, `localhost:9094` pour le producteur lancé sur le Mac ; ports publiés liés à 127.0.0.1. Volumes : le dossier du projet est monté sur `/opt/workspace` **au même chemin dans tous les conteneurs Spark** (les executors écrivent eux-mêmes le Parquet et les checkpoints) ; volume nommé `olist-kafka-data` pour les journaux de Kafka (les messages survivent à un redémarrage). Ressources (VM Docker de 4,8 Gio) :

| Conteneur | Limite mémoire | Spark |
|---|---|---|
| spark-master | 512 Mo | démon 192 Mo |
| spark-worker-1 / -2 | 1 280 Mo chacun | 2 cœurs, 1 executor de 512 Mo (+ 384 Mo hors heap déclarés) |
| jupyter (driver) | 1 280 Mo | driver 512 Mo |
| kafka (natif GraalVM) | 384 Mo | — |

`spark.sql.shuffle.partitions = 8` (2 × 4 cœurs) au lieu de 200. Deux modes : `./scripts/start.sh streaming` (avec Kafka) et `./scripts/start.sh ml` (sans Kafka, pour libérer la mémoire pendant l'entraînement). Arrêt : `./scripts/stop.sh` (conteneurs arrêtés) ou `./scripts/stop.sh down` (conteneurs et réseau supprimés) ; dans les deux cas le volume Kafka, les données et les checkpoints sont conservés, et un `start.sh` relance tout dans le même état.

**Résultat.** 5 conteneurs `healthy` ; un job de test réparti 4 + 4 tâches sur les deux workers et lisant les 99 441 commandes.

*Captures d'écran (navigateur et notebook) :*

![Interface du master : 2 workers ALIVE](captures/02_spark_master_ui_workers.png)
![Session Jupyter connectée au master](captures/03_jupyter_session_cluster.png)
![Driver et executors enregistrés](captures/03b_executors_enregistres.png)
![Répartition des 8 tâches : 4 par worker](captures/05_taches_par_worker.png)
![Versions des bibliothèques sur les executors](captures/06b_versions_executors.png)
![Executors et tâches (UI du driver)](captures/04_spark_job_executors.png)
![XGBoost distribué sur les executors](captures/06_xgboost_sur_executors.png)

*Sorties de terminal (vraie sortie des commandes, horodatée, rendue en image par `scripts/terminal_png.py`) :*

![Conteneurs healthy](captures/01_compose_ps.png)
![Mémoire des conteneurs pendant un job](captures/07_docker_stats.png)
![Kafka](captures/08_kafka_healthy.png)
![Logs des workers : lancement des executors](captures/09_logs_workers.png)

## 3. Ingestion Kafka et streaming (étape 2)
**Événements.** Un simulateur Python rejoue l'historique Olist dans le topic `olist.orders` (4 partitions, une par cœur du cluster), dans l'ordre chronologique, à 500 messages/s. Deux types d'événements : `order_approved` (émis à la validation, avec uniquement les informations connues à cet instant : client, articles, produits, vendeurs, paiements, date estimée) et `order_delivered` (émis à la livraison réelle, sert au label). La clé Kafka est `order_id` : les deux événements d'une commande vont dans la même partition et restent ordonnés. L'anti-fuite est garantie par construction.

**Schéma JSON d'un événement** (clé métier `order_id`, identifiant d'événement déterministe `event_id`) :
```json
{"event_id": "<order_id>-approved", "event_type": "order_approved", "event_time": "2017-03-25 18:15:08",
 "order_id": "...", "source": "historical", "schema_version": 1,
 "order": {"customer_id", "customer_unique_id", "customer_zip_code_prefix", "customer_city", "customer_state",
           "order_purchase_timestamp", "order_approved_at", "order_estimated_delivery_date",
           "items": [{"order_item_id", "product_id", "seller_id", "shipping_limit_date", "price", "freight_value",
                      "product_category_name", "product_weight_g", "product_length_cm", "product_height_cm",
                      "product_width_cm", "product_photos_qty", "seller_zip_code_prefix", "seller_city", "seller_state"}],
           "payments": [{"payment_sequential", "payment_type", "payment_installments", "payment_value"}]},
 "delivery": null}
```
`order_delivered` : même enveloppe, `order: null`, `delivery: {order_delivered_customer_date, order_estimated_delivery_date}`. Exclus de `order_approved` (anti-fuite) : statut final, dates transporteur et de livraison, avis. **Topic** : 4 partitions (une par cœur du cluster, donc 4 tâches par micro-batch) ; clé `order_id` (répartition équilibrée, environ 49 400 messages par partition, et les deux événements d'une commande restent ordonnés dans la même partition ; `customer_state` aurait surchargé une partition, SP ≈ 42 %). **Producteur** paramétrable : vitesse (`--rate`), source (`--data-dir`), nombre d'événements (`--max-events`), anomalies (`--anomaly-rate`, marquées `source = simulated` et par un en-tête Kafka). **Contrôles** : `check_topic.py` lit les offsets de fin de chaque partition et un message par partition avec sa clé.

**Streaming.** Spark Structured Streaming lit le topic avec `readStream`, parse le JSON avec un schéma explicite, applique des contrôles qualité (JSON invalide, `order_id` manquant, prix négatif, dates manquantes…), dédoublonne sur `event_id` (watermark de 10 min) et écrit en Parquet : `data/lake/events/` (partitionné par type) et `data/lake/quarantine/` (messages rejetés avec leur raison), chacun avec son checkpoint.

**Résultats.** 197 664 messages publiés (dont 1 % d'anomalies injectées, marquées `simulated`) = 195 737 événements valides (0 doublon) + 1 449 rejetés + 478 doublons supprimés. Label : 6,77 % de commandes en retard. Après un arrêt brutal en plein flux, le job a repris depuis son checkpoint sans perte ni doublon. Garanties : au moins une fois entre producteur et Kafka, exactement une fois entre Kafka et le Parquet.

*Interfaces Spark pendant un rejeu de démonstration (pages rendues hors écran par WebKit, `scripts/web_png.swift`) :*

![Application de streaming RUNNING sur les 4 cœurs](captures/13_streaming_ui_running.png)
![Requêtes events et quarantine actives](captures/13b_structured_streaming_liste.png)
![Statistiques de la requête events : débit, durée des batchs, watermark, état](captures/13c_structured_streaming_events.png)

*Sorties de terminal (rendues en image) :*

![Topic à 4 partitions](captures/10_topic_4_partitions.png)
![Producteur : 197 664 messages à 500 msg/s](captures/11_producteur.png)
![Offsets par partition et messages lus avec leur clé](captures/12_check_topic.png)
![Reprise après arrêt depuis le checkpoint](captures/14_reprise_checkpoint.png)
![Bilan du Parquet : 0 doublon, quarantaine, label](captures/15_bilan_parquet.png)

## 4. Préparation et modèle (étape 3)
**Table d'apprentissage.** Une ligne par commande, construite à partir des événements Parquet du streaming : features issues des seuls `order_approved` (articles agrégés, vendeur principal = article le plus cher, paiements, délais promis et imposés au vendeur, distance client – vendeur via la géolocalisation), label issu des seuls `order_delivered`. 23 features (22 après le retrait de `purchase_month` à l'étape 3b), toutes connues à l'instant de validation.

**Schéma des datasets préparés** (`processed/{train,validation,test,scoring}`, Parquet, 1 ligne par commande) :

| Colonnes | Type | Contenu |
|---|---|---|
| `order_id`, `approved_ts` | string, timestamp | identifiant et instant de prédiction (non utilisés comme features) |
| `est_delivery_days`, `approval_hours`, `shipping_limit_days` | double | délai promis au client, délai de validation, délai laissé au vendeur |
| `n_items`, `n_sellers`, `n_products`, `n_payments` | long | taille de la commande |
| `price_total`, `freight_total`, `freight_ratio`, `weight_total_g`, `volume_total_cm3`, `photos_mean` | double | agrégats des articles |
| `payment_installments_max` | int | échéances maximales |
| `distance_km` | double | distance client – vendeur principal (géolocalisation, haversine) |
| `approved_dow`, `approved_hour` | int | jour et heure de validation |
| `customer_state`, `seller_state`, `category_grp`, `payment_type_main` | string | catégories (`category_grp` : top 15 du train, sinon `autre`) |
| `same_state` | int | client et vendeur principal dans le même État |
| `is_delayed`, `label_delivered_ts` | int, timestamp | label et date de livraison (absents du scoring ; la date sert à la purge, jamais de feature) |

Règles d'agrégation : vendeur principal = vendeur de l'article le plus cher ; moyen de paiement principal = celui du plus gros montant ; jointure gauche avec la géolocalisation (moyenne par préfixe de code postal, jointure *broadcast*). `shipping_limit_date` est gardée car fixée à la validation de la commande. Le détail des valeurs manquantes et des distributions est dans le notebook 01.

**Découpage chronologique avec embargo et purge.** Train : commandes validées de janvier 2017 à février 2018 et livrées avant le 01-04-2018 (56 559, 6,05 % de retards) ; mars 2018 en embargo ; validation : avril-mai 2018 (13 579, 5,60 %) ; test : juin-août 2018 (18 645, 3,60 %) ; scoring : 2 196 commandes sans livraison. Une purge seule aurait retiré surtout des retards (39,6 % des lignes purgées), d'où l'embargo d'un mois.

![Taux de retard par mois et selon la distance](captures/16_eda_retard_mois_distance.png)

**Protocole.** Pipeline Spark ML appris sur le train seul (plafonnement des outliers aux quantiles 1 %/99 %, imputation par la médiane, `StringIndexer` + `OneHotEncoder`, `VectorAssembler`, et pour la LR `log1p` + standardisation). Déséquilibre traité par des poids de classe (un retard pèse 15,5), sans duplication. 14 configurations (LR 6, RF 4, XGBoost distribué avec `xgboost.spark` 4) entraînées sur le train et comparées sur la validation. Critère : **PR-AUC** ; seuil de décision : celui qui maximise **F2** (un retard manqué coûte plus qu'une alerte inutile). `purchase_month` a été retirée : chaque mois n'apparaissant qu'une fois au train, les arbres apprenaient des événements ponctuels.

| Modèle (validation, avril-mai 2018) | Precision | Recall | F1 | ROC-AUC | PR-AUC |
|---|---:|---:|---:|---:|---:|
| **Logistic Regression** (sans régularisation, seuil 0,57) | 0,134 | 0,586 | 0,217 | **0,750** | **0,151** |
| Random Forest (100 arbres, profondeur 12, seuil 0,49) | 0,122 | 0,463 | 0,194 | 0,687 | 0,112 |
| XGBoost (profondeur 4, 200 arbres, seuil 0,48) | 0,105 | 0,630 | 0,180 | 0,708 | 0,130 |
| *Aléatoire* | | | | 0,500 | 0,056 |

**Choix : régression logistique.** Meilleure PR-AUC, la plus rapide (3,8 s) et la plus simple à déployer. Les modèles flexibles se dégradent quand leur complexité augmente : avec un signal faible et des données qui dérivent, le modèle simple généralise mieux. Au seuil retenu, sur la validation, elle détecte 445 retards sur 760 au prix de 2 889 alertes inutiles (environ 6,5 alertes par vrai retard), ce qui est acceptable si l'action déclenchée est peu coûteuse (vérification, message au client).

![Courbes precision-recall et F2 (validation)](captures/17_courbes_validation.png)

*Entraînement XGBoost réellement distribué : chaque `fit` est un stage Spark de 2 tâches (une par executor), qui échangent leurs histogrammes à chaque arbre ; les données ne passent pas par le driver.*

![Job d'entraînement XGBoost : 1 stage, 2 tâches](captures/19_xgboost_job_entrainement.png)
![Stage 135 : une tâche sur chaque worker](captures/19b_xgboost_stage_detail.png)
![Executors actifs pendant la grille XGBoost](captures/19c_xgboost_executors.png)

**Test (juin-août 2018, évalué une seule fois).** Precision 0,048, recall 0,415, F1 0,086, ROC-AUC 0,624, PR-AUC 0,063 (aléatoire : 0,036). La performance chute nettement. L'analyse de dérive l'explique : à l'été 2018, Olist raccourcit ses promesses de livraison (délai promis médian 27 j en juin, 13,5 j en août) et le délai laissé au vendeur (6 → 4 jours), tandis que les livraisons accélèrent (délai réel médian 7 j contre 11 j au train). Le modèle, qui a appris « promesse courte = risque », multiplie les alertes (31 % des commandes) alors que la relation a changé : décalage des covariables et dérive de concept. **Principale limite du projet** : en production, il faudrait réentraîner régulièrement sur une fenêtre glissante et surveiller la dérive.

![Dérive temporelle](captures/18_derive_temporelle.png)
## 5. Industrialisation sur Amazon EMR (étape 4)
**Application autonome.** `emr/train_and_score.py`, lancée par `spark-submit` avec le module partagé `ml/` (`--py-files ml.zip`). Elle relève les versions sur le driver et sur chaque executor, lit les données préparées sur S3, **réapprend** sur le train la préparation (plafonds, poids, pipeline) et **réentraîne** le modèle retenu (régression logistique, hyperparamètres et seuil 0,57 de l'étape 3b, dans `config_retenue.json`), calcule les métriques sur la validation et le test, prédit le risque de retard des commandes à scorer, puis écrit modèle, métriques et prédictions sous un `run_id`. Testée d'abord sur le cluster Docker.

**Données et S3.** Les événements du streaming sont compactés (195 737 lignes, 58 → 25 Mo, sans le journal `_spark_metadata` dont les chemins sont locaux) puis envoyés avec les données préparées et l'application. Organisation : `raw/` (événements Kafka → Spark), `processed/{train,validation,test,scoring}/`, `application/`, `results/{model,metrics,predictions}/run_id=<id>/`, `logs/`. Données de test (labellisées) et commandes à scorer (sans label) sont dans des préfixes séparés et chaque prédiction porte `ensemble` et `run_id` ; les événements simulés ont été écartés dès le streaming.

**Cluster.** EMR 7.14.0 (Spark 3.5.8, Python 3.11), 1 nœud primaire + 2 nœuds core m5.xlarge, créé par la CLI **avec son step** et l'option d'arrêt automatique : le cluster est **éphémère**, il lit tout dans S3, y écrit ses résultats, puis disparaît. Rôles IAM : rôle de service EMR et rôle des instances limité au bucket du projet (moindre privilège). Pas de bootstrap : le modèle retenu n'utilise que pyspark et numpy, présents sur EMR (versions vérifiées sur les nœuds core). Durée de vie 8 min 22 s, step 1 min 41 s, coût ≈ 0,10 $.

**Résultat.** Step `COMPLETED`, cluster `TERMINATED`. Les métriques obtenues sur EMR sont **identiques au chiffre près** à celles du cluster local (test : ROC-AUC 0,6238, PR-AUC 0,0625, 279 retards détectés, 5 574 fausses alertes), ce qui prouve la reproductibilité et la compatibilité du code entre Spark 4.3 et 3.5. 699 des 2 196 commandes à scorer reçoivent une alerte.

**Difficultés.** Compte AWS offert bloqué pour EMR par une *Service Control Policy* d'organisation → compte personnel avec un utilisateur IAM dédié ; premier cluster refusé en 40 s (sans coût) car la politique `AmazonEMRServicePolicy_v2` exige des ressources taguées `for-use-with-amazon-emr-managed-policies=true` ; envoi S3 sur une connexion de 10 à 20 Ko/s (client de transfert classique, reprises automatiques).

![Console EMR : cluster terminé automatiquement après le step](captures/24_emr_console_cluster.png)
![Cluster et step EMR](captures/20_emr_cluster_step.png)
![Sortie du driver sur EMR](captures/21_emr_step_stdout.png)
![Objets produits dans S3](captures/22_emr_objets_s3.png)
## 6. Conclusion, limites et perspectives
**Ce qui fonctionne.** La chaîne complète est opérationnelle et reproductible : 197 664 événements publiés dans un topic Kafka de 4 partitions, consommés par Spark Structured Streaming avec un schéma explicite, des contrôles de qualité, une quarantaine et un dédoublonnage ; reprise après arrêt démontrée (exactement une fois entre Kafka et le Parquet) ; table d'apprentissage sans fuite, découpage chronologique avec embargo et purge ; trois familles de modèles entraînées sur le cluster, dont XGBoost réellement distribué (2 tâches barrière sur les 2 executors) ; application autonome réentraînée sur EMR, avec des métriques identiques au local et des résultats tracés par `run_id`.

**Résultat ML.** La régression logistique est retenue (PR-AUC 0,151 sur la validation, 2,7 fois le niveau aléatoire ; recall 59 % au seuil choisi pour F2). Le signal disponible à la validation de la commande est modeste : les retards dépendent surtout de ce qui se passe après (transporteur, météo, pics d'activité).

**Limites.**
- **Dérive temporelle** : au test (été 2018), Olist raccourcit ses promesses de livraison et accélère ses livraisons ; ROC-AUC 0,624 contre 0,750 en validation. Le seuil choisi au printemps produit trop d'alertes en été.
- **Peu de précision** : environ 6,5 alertes pour un vrai retard en validation (20 au test) ; acceptable seulement si l'action déclenchée est peu coûteuse.
- **Simulation** : le flux est un rejeu accéléré de l'historique (2 ans en 6 min 30), avec un broker unique et un cluster local sous-dimensionné (8 Go) ; la réplication Kafka et la tolérance aux pannes d'un broker ne sont pas démontrées.
- **Versions** : Spark 4.3 en local et 3.5 sur EMR, imposées par la connexion (10 à 20 Ko/s) ; compatibilité vérifiée par l'exécution, mais deux environnements à maintenir.

**Perspectives.** Réentraînement régulier sur une fenêtre glissante (en incluant la validation, purgée), suivi de la dérive (distribution des features, taux d'alertes, calibration) ; features d'historique calculées à l'instant de prédiction (taux de retard passé par vendeur et par route) ; calibration des probabilités ; scoring en continu dans le streaming (chargement du `PipelineModel` dans `foreachBatch`) ; Kafka à 3 brokers avec réplication.

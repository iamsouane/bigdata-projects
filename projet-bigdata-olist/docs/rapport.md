# Rapport — Plateforme Big Data e-commerce (Olist) : analyse en flux et prédiction des retards

> Brouillon écrit étape par étape en même temps que les captures. Les décisions détaillées et les difficultés sont dans `journal.md`.

## 1. Données et cible (étape 0)
- Dataset Olist : 9 fichiers CSV, 99 441 commandes (2016-09 → 2018-10).
- Cible : `is_delayed = 1` si `date(order_delivered_customer_date) > date(order_estimated_delivery_date)`, sur les commandes `delivered` ayant les deux dates : **96 470 commandes, 6,77 % en retard** (classes déséquilibrées, ~1 pour 14).
- Anti-fuite : la prédiction a lieu à `order_approved_at` ; aucune information postérieure n'est utilisée comme variable.

![Environnement](captures/00_environnement.png)

## 2. Cluster Docker (étape 1 bis)
**Architecture.** 1 master Spark, 2 workers (2 cœurs, executor de 512 Mo), 1 conteneur Jupyter qui sert de driver, 1 broker Kafka en mode KRaft (sans ZooKeeper), tous sur le réseau Docker `olist-net`. Le dossier du projet est monté au même chemin dans les conteneurs Spark.

**Choix techniques.** Spark 4.3.0 (Scala 2.13, Java 21, Python 3.12), Kafka 4.3.2 natif, xgboost 3.4.1. Contrainte : machine de 8 Go et réseau de 10 à 20 Ko/s, d'où une image construite à partir du pyspark déjà présent sur le disque (aucun téléchargement de Spark).

**Résultat.** 5 conteneurs `healthy` ; un job de test réparti 4 + 4 tâches sur les deux workers et lisant les 99 441 commandes.

![Conteneurs](captures/01_compose_ps.png)
![Interface du master](captures/02_spark_master_ui_workers.png)
![Tâches par worker](captures/05_taches_par_worker.png)
![Mémoire des conteneurs](captures/07_docker_stats.png)
![Kafka](captures/08_kafka_healthy.png)

## 3. Streaming (étape 2) — à écrire
## 4. Modèle (étape 3) — à écrire
## 5. EMR (étape 4) — à écrire
## 6. Conclusion — à écrire

# Rapport — Plateforme Big Data e-commerce (Olist) : analyse en flux et prédiction des retards

> Brouillon écrit étape par étape en même temps que les captures. Les décisions détaillées et les difficultés sont dans `journal.md`.

## 1. Données et cible (étape 0)
- Dataset Olist : 9 fichiers CSV, 99 441 commandes (2016-09 → 2018-10).
- Cible : `is_delayed = 1` si `date(order_delivered_customer_date) > date(order_estimated_delivery_date)`, sur les commandes `delivered` ayant les deux dates : **96 470 commandes, 6,77 % en retard** (classes déséquilibrées, ~1 pour 14).
- Anti-fuite : la prédiction a lieu à `order_approved_at` ; aucune information postérieure n'est utilisée comme variable.

![Environnement (sortie de terminal rendue en image)](captures/00_environnement.png)

## 2. Cluster Docker (étape 1 bis)
**Architecture.** 1 master Spark, 2 workers (2 cœurs, executor de 512 Mo), 1 conteneur Jupyter qui sert de driver, 1 broker Kafka en mode KRaft (sans ZooKeeper), tous sur le réseau Docker `olist-net`. Le dossier du projet est monté au même chemin dans les conteneurs Spark.

**Choix techniques.** Spark 4.3.0 (Scala 2.13, Java 21, Python 3.12), Kafka 4.3.2 natif, xgboost 3.4.1. Contrainte : machine de 8 Go et réseau de 10 à 20 Ko/s, d'où une image construite à partir du pyspark déjà présent sur le disque (aucun téléchargement de Spark).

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
**Table d'apprentissage.** Une ligne par commande, construite à partir des événements Parquet du streaming : features issues des seuls `order_approved` (articles agrégés, vendeur principal = article le plus cher, paiements, délais promis et imposés au vendeur, distance client – vendeur via la géolocalisation), label issu des seuls `order_delivered`. 23 features, toutes connues à l'instant de validation.

**Découpage chronologique avec embargo et purge.** Train : commandes validées de janvier 2017 à février 2018 et livrées avant le 01-04-2018 (56 559, 6,05 % de retards) ; mars 2018 en embargo ; validation : avril-mai 2018 (13 579, 5,60 %) ; test : juin-août 2018 (18 645, 3,60 %) ; scoring : 2 196 commandes sans livraison. Une purge seule aurait retiré surtout des retards (39,6 % des lignes purgées), d'où l'embargo d'un mois.

![Taux de retard par mois et selon la distance](captures/16_eda_retard_mois_distance.png)

*Modèles et métriques : étape 3b, à écrire.*
## 5. EMR (étape 4) — à écrire
## 6. Conclusion — à écrire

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
**Table d'apprentissage.** Une ligne par commande, construite à partir des événements Parquet du streaming : features issues des seuls `order_approved` (articles agrégés, vendeur principal = article le plus cher, paiements, délais promis et imposés au vendeur, distance client – vendeur via la géolocalisation), label issu des seuls `order_delivered`. 23 features (22 après le retrait de `purchase_month` à l'étape 3b), toutes connues à l'instant de validation.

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
## 6. Conclusion — à écrire

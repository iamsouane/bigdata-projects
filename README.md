# Projets Big Data — M2 SI

Ce dépôt regroupe mes travaux du module Big Data : Hadoop, AWS (EC2, S3, EMR), PySpark, Kafka et MongoDB.
Chaque dossier est un projet indépendant, avec son propre README.

| Dossier | Projet | Technologies |
|---|---|---|
| [`kit-installation-hadoop/`](kit-installation-hadoop/) | Kit d'installation Hadoop pour s'entraîner | Docker, Hadoop, MapReduce (Python) |
| [`Assignment1/hadoop-assignment/`](Assignment1/hadoop-assignment/) | Devoir 1 : cluster Hadoop distribué et jobs MapReduce | Docker Compose, HDFS, YARN, Hadoop Streaming |
| [`aws/`](aws/) | Notes de TP sur AWS EC2 | EC2, Nginx, Security Groups |
| [`aws_PySpark/`](aws_PySpark/) | Devoir maison Amazon EMR / PySpark | S3, IAM, EMR, Spark, YARN |
| [`devoir-mongodb/`](devoir-mongodb/) | Devoir maison MongoDB sur le dataset Olist | MongoDB 8, mongosh, agrégations, index |
| [`projet-bigdata-olist/`](projet-bigdata-olist/) | Projet final : analyse en flux et prédiction des retards de livraison | Kafka, Spark Structured Streaming, Docker, S3, EMR, ML |

## kit-installation-hadoop

Un Dockerfile basé sur `apache/hadoop:3.4.1` avec les fichiers de configuration
(`core-site.xml`, `hdfs-site.xml`, `mapred-site.xml`, `yarn-site.xml`) et un premier exemple
MapReduce en Python (`mapper.py`, `reducer.py`) sur un petit fichier de ventes (`sales.csv`).
C'est la base qui a servi à se familiariser avec Hadoop avant le devoir 1.

## Assignment1 — Cluster Hadoop et MapReduce

- **Partie A** : un cluster Hadoop 3.4.1 entièrement distribué avec Docker Compose
  (1 NameNode, 3 DataNodes, 1 ResourceManager, 3 NodeManagers, réplication HDFS = 2, blocs de 1 Mio).
  Le détail est dans `partieA.md`.
- **Partie B** : quatre jobs MapReduce (Hadoop Streaming en Python) sur `transactions.csv` :
  chiffre d'affaires par pays (C1), statistiques par catégorie (C2), top produits en deux étapes (C3)
  et moyens de paiement par pays (C4). Chaque job a un script `validate.py` qui compare la sortie
  Hadoop au résultat attendu.

## aws — Notes EC2

Notes sur la création d'une instance EC2, l'installation de Nginx et la configuration des Security Groups.

## aws_PySpark — Devoir Amazon EMR / PySpark

Un traitement PySpark (`spark.py`) qui calcule le chiffre d'affaires par pays à partir de `transaction.csv`,
exécuté sur un cluster Amazon EMR :

1. dépôt des données et du script dans S3 ;
2. rôles IAM, VPC, Security Group et paire de clés ;
3. création du cluster EMR, connexion SSH au nœud primaire, soumission du job (`spark-submit`) ;
4. vérification de la sortie Parquet avec `verify.py`, comparée à une référence calculée avec pandas
   (`reference_pandas.py`) ;
5. arrêt du cluster et nettoyage des ressources.

Les commandes sont dans `commandes.md`, les captures d'écran dans `captures_index/` et le rapport au format Word.

## devoir-mongodb — Devoir maison MongoDB

Analyse du dataset e-commerce brésilien Olist (9 CSV, environ 1,5 million de documents) avec MongoDB,
uniquement en scripts mongosh :

1. import avec `mongoimport` et conversion des types ;
2. modélisation (références ou documents imbriqués) ;
3. analyses commerciales (CA mensuel, meilleurs vendeurs, catégories, clients récurrents) ;
4. délais de livraison et satisfaction client ;
5. résultats matérialisés avec `$merge` et `$out` ;
6. performances : `explain()` avant et après index, index composé selon la règle ESR.

Les scripts sont numérotés dans `scripts/` ; le rapport (et sa version PDF) est dans `rapport/`.
Les CSV ne sont pas fournis : voir le README du dossier pour les télécharger.

## projet-bigdata-olist — Projet final (en binôme)

Une chaîne de traitement complète sur les commandes Olist :

```
simulateur Python → Kafka (KRaft, 4 partitions) → Spark Structured Streaming (cluster Docker)
→ Parquet → Amazon S3 → application PySpark sur Amazon EMR → modèle, métriques et prédictions dans S3
```

Le flux est contrôlé (schéma, qualité, quarantaine, suppression des doublons), puis un modèle de prédiction
des retards de livraison est entraîné (régression logistique, Random Forest, XGBoost) et réexécuté sur EMR.
Le journal, le rapport et la préparation de l'oral sont dans `docs/`.

## Énoncés

- [`Devoir_maison_MongoDB.pdf`](Devoir_maison_MongoDB.pdf) : énoncé du devoir MongoDB.
- [`Projet_Big_Data_Kafka_Spark_Docker_EMR_M2.pdf`](Projet_Big_Data_Kafka_Spark_Docker_EMR_M2.pdf) : énoncé du projet final Olist.
- L'énoncé du devoir EMR / PySpark est dans `aws_PySpark/Devoir_Maison_Amazon_EMR_PySpark.pdf`.

## Données et fichiers non versionnés

Les jeux de données volumineux (`*.zip`, CSV Olist), les clés (`*.pem`, `*accessKeys.csv`),
les environnements virtuels (`.venv/`) et les sorties générées ne sont pas versionnés
(voir `.gitignore` et ceux de chaque dossier). Chaque README explique comment les récupérer ou les régénérer.

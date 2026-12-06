# Plateforme Big Data e-commerce : analyse en flux et prédiction des retards de livraison (Olist)

Projet de fin de module Big Data, M2 SI, Université Alioune Diop de Bambey. **Binôme : Serigne Ismaila SOUANE, Moussa NIANG.**

Chaîne complète : **simulateur Python → Kafka (4 partitions, KRaft) → Spark Structured Streaming sur un cluster Docker → Parquet → Amazon S3 → application PySpark autonome sur Amazon EMR → modèle, métriques et prédictions dans S3.**

```mermaid
flowchart LR
  subgraph Mac["Cluster Docker (Mac M1)"]
    P["producer.py<br/>rejeu Olist + anomalies"] -->|JSON, clé order_id| K[("Kafka 4.3.2 KRaft<br/>topic olist.orders, 4 partitions")]
    K -->|readStream| S["Spark Structured Streaming<br/>schéma, qualité, dédoublonnage"]
    S --> L[("Parquet<br/>data/lake/events + quarantine")]
    L --> J["Jupyter (driver) + 2 workers<br/>préparation, LR / RF / XGBoost"]
    J --> D[("data/processed<br/>train / validation / test / scoring")]
  end
  subgraph AWS["AWS (us-east-1)"]
    S3[("S3<br/>raw/ processed/ application/")] --> E["EMR 7.14 : 1 primaire + 2 core<br/>step spark-submit train_and_score.py"]
    E --> R[("S3 results/<br/>model, metrics, predictions par run_id")]
  end
  L -. compactage .-> S3
  D -. aws s3 sync .-> S3
```

Le détail des décisions, des chiffres et des difficultés est dans [`docs/journal.md`](docs/journal.md) ; la synthèse est dans [`docs/rapport.md`](docs/rapport.md) (PDF : `docs/rapport.pdf`) ; la préparation de l'oral dans [`docs/oral.md`](docs/oral.md).

## Résultats en bref

| | Valeur |
|---|---|
| Événements publiés dans Kafka | 197 664 (dont 1 % d'anomalies simulées) → 195 737 valides, 1 449 en quarantaine, 478 doublons supprimés |
| Cible `is_delayed` | 6,77 % de retards (classes déséquilibrées) |
| Modèle retenu (PR-AUC sur la validation) | **Régression logistique**, seuil 0,57 (max F2) : validation ROC-AUC 0,750 / PR-AUC 0,151 |
| Test (juin-août 2018, une seule fois) | ROC-AUC 0,624, PR-AUC 0,063 (aléatoire : 0,036) : chute expliquée par une dérive temporelle (`notebooks/03_derive.ipynb`) |
| EMR | step `COMPLETED` en 1 min 41 s, cluster éteint seul après 8 min 22 s, ≈ 0,10 $ ; **métriques identiques au local** |

## Arborescence

```
docker-compose.yml          Kafka, Spark master, 2 workers, Jupyter (profils ml / streaming)
docker/                     Dockerfile.spark, Dockerfile.jupyter, Dockerfile.kafka, spark-defaults.conf, requirements-spark.txt
scripts/                    start.sh, stop.sh, get_data.sh, get_jars.sh, outils de capture
producer/                   create_topic.py, producer.py (simulateur), check_topic.py
streaming/                  stream_orders.py (Structured Streaming), check_output.py
ml/                         features.py (préparation), modeling.py (pipeline, modèles, métriques) : partagés notebooks / EMR
notebooks/                  00 vérification du cluster, 01 préparation + EDA, 02 modèles, 03 dérive
emr/                        train_and_score.py, config_retenue.json, compact_raw.py, package.sh, run_emr.sh, policy_ec2_olist_s3.json
docs/                       journal.md, rapport.md / .pdf, oral.md, captures/, preuves/
```
Non versionnés : `data/` (dataset Olist, lac Parquet, datasets préparés), `checkpoints/`, `models/`, `logs/`, `.env`.

## Versions

| Composant | Local (Docker) | EMR |
|---|---|---|
| Spark | 4.3.0 (Scala 2.13) | 3.5.8 (EMR 7.14.0) |
| Python | 3.12.16 | 3.11.18 |
| Java | 21.0.13 | (EMR) |
| Kafka | 4.3.2 natif (`apache/kafka-native`), KRaft | — |
| Connecteur Kafka – Spark | `spark-sql-kafka-0-10_2.13:4.3.0`, `kafka-clients` 3.9.2 | — |
| Bibliothèques ML | numpy 2.5.5, pandas 3.1.1, pyarrow 26.0.1, xgboost 3.4.1 | numpy 1.26.4 (xgboost non requis : modèle retenu = LR) |
| Client Kafka du producteur | kafka-python 3.0.13 | — |

Le code ML n'utilise que des API présentes dans Spark 3.5 et 4.x (vérifié par l'exécution EMR).

## 1. Prérequis

- Docker Desktop (testé : 29.8.2, Compose v5.6.0) réglé à **5 Go de RAM, 6 CPU, 1 Go de swap** (machine de 8 Go).
- Un venv Python 3.12 contenant `pyspark==4.3.0` et `kafka-python` (le paquet pyspark est **copié dans l'image Docker** : aucun téléchargement de Spark). Par défaut : `~/Developer/.venvs/bigdata` ; sinon, corriger `PYSPARK_SITE` dans `.env`.
  ```bash
  python3.12 -m venv ~/Developer/.venvs/bigdata && ~/Developer/.venvs/bigdata/bin/pip install pyspark==4.3.0 kafka-python==3.0.13
  ```
- Le dataset Kaggle *Brazilian E-Commerce Public Dataset by Olist* (9 CSV), jamais commité.
- Pour la partie cloud : AWS CLI v2 et un utilisateur IAM avec un profil configuré (`aws configure --profile <profil>`). **Aucun identifiant n'est stocké dans le dépôt.**

## 2. Données

```bash
cp .env.example .env            # puis adapter PYSPARK_SITE (start.sh génère le jeton Jupyter s'il manque)
./scripts/get_data.sh           # place les 9 CSV dans data/raw/olist/ (zip déposé dans data/ ou ../data.zip, ou API Kaggle)
```

## 3. Cluster Docker

```bash
./scripts/start.sh streaming --build    # 1er lancement : construit les images (pyspark copié depuis le venv)
./scripts/start.sh streaming            # master + 2 workers + jupyter + kafka
./scripts/start.sh ml                   # sans Kafka (libère ~384 Mo pour l'entraînement)
docker compose --profile streaming ps   # conteneurs healthy
```
Interfaces : master http://localhost:8080 · workers :8081 / :8082 · JupyterLab http://localhost:8888 (jeton dans `.env`) · driver Spark http://localhost:4040.

| Conteneur | Ressources | Rôle |
|---|---|---|
| spark-master | 512 Mo | master standalone `spark://spark-master:7077` |
| spark-worker-1 / -2 | 1 280 Mo chacun, 2 cœurs, executor 512 Mo | exécutent les tâches (xgboost installé) |
| jupyter | 1 280 Mo, driver 512 Mo | notebooks et `spark-submit` (le driver) |
| kafka | 384 Mo | broker + contrôleur KRaft ; `kafka:9092` (réseau Docker), `localhost:9094` (Mac) |

Réseau : bridge `olist-net`. Volumes : le dossier projet est monté sur `/opt/workspace` **au même chemin dans tous les conteneurs Spark** (les executors écrivent eux-mêmes le Parquet) ; volume nommé `olist-kafka-data` pour les messages Kafka. Ports liés à 127.0.0.1 uniquement.

Arrêt et redémarrage :
```bash
./scripts/stop.sh          # arrête les conteneurs (redémarrage rapide avec start.sh)
./scripts/stop.sh down     # supprime conteneurs et réseau ; le volume Kafka et data/ sont conservés (jamais « down -v »)
```
Vérification du cluster : `notebooks/00_verification_cluster.ipynb` (2 executors, tâches réparties sur les 2 workers, versions sur les executors, XGBoost distribué).

## 4. Ingestion : Kafka → Structured Streaming → Parquet

```bash
PY=~/Developer/.venvs/bigdata/bin/python
$PY producer/create_topic.py                       # topic olist.orders, 4 partitions
docker compose exec jupyter spark-submit /opt/workspace/streaming/stream_orders.py     # laisser tourner
$PY producer/producer.py --rate 500 --anomaly-rate 0.01      # autre terminal : rejeu complet (~6 min 30)
$PY producer/check_topic.py                        # offsets par partition + 1 message lu par partition
docker compose exec -w /opt/workspace jupyter python streaming/check_output.py --base /opt/workspace
```
Options du producteur : `--rate` (msg/s), `--max-events`, `--data-dir` (source), `--anomaly-rate`, `--seed`, `--topic`. Sorties : `data/lake/events/` (partitionné par `event_type`), `data/lake/quarantine/`, checkpoints distincts dans `checkpoints/`. Reprise : arrêter puis relancer `stream_orders.py` avec le même checkpoint. Repartir de zéro : supprimer `data/lake/`, `checkpoints/` **et** le topic.

## 5. Préparation et modèles (notebooks, sur le cluster)

```bash
./scripts/start.sh ml
docker compose exec -w /opt/workspace/notebooks jupyter jupyter nbconvert --to notebook --execute --inplace 01_preparation.ipynb   # ~2 min
docker compose exec -w /opt/workspace/notebooks jupyter jupyter nbconvert --to notebook --execute --inplace 02_modeles.ipynb       # ~3 min
docker compose exec -w /opt/workspace/notebooks jupyter jupyter nbconvert --to notebook --execute --inplace 03_derive.ipynb        # ~1 min
```
- `01_preparation` : table 1 ligne par commande, cible, analyse exploratoire, découpage chronologique (train ≤ 02-2018 avec purge, embargo mars 2018, validation 04-05/2018, test 06-08/2018), écriture de `data/processed/`.
- `02_modeles` : pipeline Spark ML, 14 configurations (LR, RF, `xgboost.spark`), choix sur la validation (PR-AUC, seuil max F2), test une seule fois, `docs/preuves/17_resultats_modeles.json`.
- `03_derive` : explication de l'écart validation / test.

## 6. Application autonome : test local puis EMR

Test local, identique à ce que fait EMR :
```bash
./emr/package.sh --raw      # data/s3_staging/ = copie du futur bucket (raw/ compacté, processed/, application/)
S=data/s3_staging
docker compose exec -w /opt/workspace jupyter spark-submit --py-files $S/application/ml.zip \
  $S/application/train_and_score.py --data $S/processed --config $S/application/config_retenue.json \
  --results data/results_local --run-id test-local
```

Configuration AWS (dans `.env`, **noms seulement**, jamais de clé) : `AWS_PROFILE`, `AWS_REGION`, `S3_BUCKET`, `EMR_SERVICE_ROLE`, `EMR_INSTANCE_PROFILE`, `EMR_SUBNET`, `EMR_SG_MASTER`, `EMR_SG_SLAVE` (voir `.env.example`). Les rôles EMR doivent exister ; le rôle des instances reçoit la politique `emr/policy_ec2_olist_s3.json` (remplacer `<bucket>`), limitée au bucket du projet. Avec la politique gérée `AmazonEMRServicePolicy_v2`, le sous-réseau et les groupes de sécurité doivent porter le tag `for-use-with-amazon-emr-managed-policies=true`.

```bash
export AWS_PROFILE=<profil>
aws s3 mb s3://<bucket> --region us-east-1
aws s3 sync data/s3_staging/ s3://<bucket>/          # connexion lente : voir le journal (client « classic »)
./emr/run_emr.sh check                               # gratuit : identité, budgets, rôles, versions EMR, instances, VPC
./emr/run_emr.sh create emr-7.14.0                   # PAYANT : cluster 1 + 2 m5.xlarge avec le step, arrêt automatique
./emr/run_emr.sh status <cluster-id>                 # suivi jusqu'à TERMINATED
./emr/run_emr.sh results                             # objets produits
```

Organisation S3 :
```
s3://<bucket>/raw/events/event_type=*/      événements issus de Kafka (Parquet compacté, zstd)
s3://<bucket>/raw/quarantine/               messages rejetés par le streaming
s3://<bucket>/processed/{train,validation,test,scoring}/
s3://<bucket>/application/                  train_and_score.py, ml.zip, config_retenue.json
s3://<bucket>/results/model/run_id=<id>/                 PipelineModel complet
s3://<bucket>/results/metrics/run_id=<id>/               métriques, configuration, versions (JSON)
s3://<bucket>/results/predictions/run_id=<id>/{test,scoring}[_csv]/   order_id, prediction, probability_delay
s3://<bucket>/logs/                         journaux EMR (sortie du driver : steps/<step>/stdout.gz)
```
Run de référence : `run_id=20261204-165010`, cluster `j-01216711EUQZCJQCTX8B`.

## 7. Arrêt des ressources et nettoyage

```bash
./scripts/stop.sh                                    # cluster Docker
./emr/run_emr.sh status <cluster-id>                 # vérifier TERMINATED (le cluster s'arrête seul après le step)
aws s3 rm s3://<bucket> --recursive && aws s3 rb s3://<bucket>    # quand les résultats ne sont plus utiles
```
Après le rendu : retirer la politique `Olist-S3-Access` du rôle des instances EMR, désactiver puis supprimer la clé d'accès de l'utilisateur IAM du projet (ou supprimer l'utilisateur).

## Sécurité

Aucun identifiant, clé ou jeton dans le dépôt : `.env` et `~/.aws` sont hors git, les preuves masquent numéros de compte et nom du bucket, les captures sont recadrées. Les ports Docker sont liés à 127.0.0.1.

# Journal de bord — Projet Big Data Olist

> Sert de base au README, au rapport et à l'oral. Mis à jour à chaque étape.

## Étape 0 — Environnement, dataset, aperçu de la cible (03-12-2026)

### Environnement relevé

| Élément | Valeur |
|---|---|
| OS | macOS 26.4.1 (Darwin 25.4.0) |
| Puce | Apple M1, arm64 |
| RAM | 8 Go |
| Cœurs | 8 (4 performance + 4 efficacité) |
| Disque libre | ~9,4 Go sur 108 Go (89 % utilisé) |
| Docker | 29.8.2 ; Docker Compose v5.6.0 ; Docker Desktop **éteint** pendant le relevé ; mémoire de la VM réglée à 8192 MiB (toute la RAM de la machine) |
| Python (hôte) | /usr/bin/python3 = 3.9.6 ; Homebrew python3.12 disponible ; pas de pandas |
| Java (hôte) | OpenJDK 21.0.12.1 (Homebrew) ; sert peu, Spark tournera dans Docker |
| git | 2.50.1 ; dépôt `bigdata-projects`, branche `devoir-emr-pyspark`, remote `origin` (GitHub, SSH) |

### Dataset Olist (`../data.zip`, SHA-256 `bcc71ae4…7627f8`, non modifié)

| Fichier | Taille | Lignes | Colonnes |
|---|---:|---:|---:|
| olist_customers_dataset.csv | 9,0 Mo | 99 441 | 5 |
| olist_geolocation_dataset.csv | 61,3 Mo | 1 000 163 | 5 |
| olist_order_items_dataset.csv | 15,4 Mo | 112 650 | 7 |
| olist_order_payments_dataset.csv | 5,8 Mo | 103 886 | 5 |
| olist_order_reviews_dataset.csv | 14,5 Mo | 99 224 | 7 |
| olist_orders_dataset.csv | 17,7 Mo | 99 441 | 8 |
| olist_products_dataset.csv | 2,4 Mo | 32 951 | 9 |
| olist_sellers_dataset.csv | 0,2 Mo | 3 095 | 4 |
| product_category_name_translation.csv | 2,6 Ko | 71 | 2 |

Les 9 fichiers attendus sont présents. Points à retenir :
- `product_category_name_translation.csv` commence par un BOM UTF-8 : lire avec l'encodage `utf-8-sig` ou renommer la colonne.
- Les fautes de frappe d'origine sont conservées : `product_name_lenght`, `product_description_lenght`.
- `olist_order_reviews_dataset.csv` contient des retours à la ligne dans les commentaires : avec Spark, utiliser `multiLine=true` et `escape='"'`. Ce fichier sera de toute façon exclu des features (anti-fuite).

### Aperçu de la cible (`olist_orders_dataset.csv`)

| order_status | n | % |
|---|---:|---:|
| delivered | 96 478 | 97,02 |
| shipped | 1 107 | 1,11 |
| canceled | 625 | 0,63 |
| unavailable | 609 | 0,61 |
| invoiced | 314 | 0,32 |
| processing | 301 | 0,30 |
| created | 5 | 0,01 |
| approved | 2 | 0,00 |
| **Total** | **99 441** | |

- `delivered` avec les deux dates : **96 470**. Écartées : 8 `delivered` sans date de livraison, plus 2 963 commandes d'autres statuts.
- **is_delayed = 0 : 89 936 (93,23 %) ; is_delayed = 1 : 6 534 (6,77 %)**. Les classes sont très déséquilibrées (environ 1 pour 14).
- Effet de la comparaison « calendaire » : `order_estimated_delivery_date` est toujours à 00:00:00. Une comparaison par horodatage compterait **1 292** retards en plus (livraisons le jour J mais après minuit). La définition de l'énoncé les classe à 0.
- Période des achats : 2016-09-04 → 2018-10-17. Les commandes livrées sont surtout entre 2017-01 et 2018-08 ; 2016 est presque vide.
- 14 commandes `delivered` n'ont pas de `order_approved_at` (c'est l'instant de prédiction) : règle à définir à l'étape 3.

### Décisions prises
| Décision | Choix | Justification |
|---|---|---|
| Dataset | **Copie** de `data.zip` vers `data/raw/olist/` (9 CSV, tailles identiques au zip, SHA-256 du zip inchangé) | Le zip reste la source de référence intacte |
| Stack | **Spark 3.5.10 / Scala 2.12 / Java 17 / Python 3.10**, **Kafka 4.3.2 (KRaft)**, connecteur `spark-sql-kafka-0-10_2.12:3.5.10`, **xgboost 2.1.4** | Spark 3.5 comme EMR 7.14 (3.5.8). Driver et workers sur la même image, donc le même Python. xgboost 2.1.4 fonctionne sur Python 3.9 (EMR par défaut) et 3.10 (local) |
| Branche git | `projet-olist` créée depuis `main` (main n'a aucun historique commun avec `devoir-emr-pyspark`) | Isoler le projet du devoir EMR précédent |
| Docker Desktop | 5 Go RAM, 6 CPU, 1 Go swap (relu par `docker info` : 6 CPU, environ 4,8 Gio) | Laisser environ 3 Go à macOS |

### Vérifications de compatibilité
- **Client Kafka du connecteur et broker 4.x** : le POM de `spark-sql-kafka-0-10_2.12:3.5.10` embarque `kafka-clients` **3.4.1** (et `commons-pool2` 2.11.1).
  Kafka 4.0 a supprimé les anciennes versions du protocole client (KIP-896), mais il accepte tous les clients Java **≥ 2.1**. Le client 3.4.1 est donc compatible avec un broker 4.3.2.
- **Dépendances de `xgboost.spark` (2.1.4)** : numpy et scipy (cœur de xgboost), et l'extra `[pyspark]` qui apporte cloudpickle, scikit-learn et pyspark.
  `xgboost.spark` utilise `mapInPandas`, il faut donc aussi **pandas** et **pyarrow**.
  On n'installe pas `pyspark` par pip, car il est déjà dans `$SPARK_HOME/python` de l'image. Le réinstaller créerait deux versions concurrentes.
  Pas de dépendance NCCL sur aarch64 (et pas de GPU de toute façon).

### Docker avant nettoyage (`docker system df`)
Images : 14 (3,85 Go) ; conteneurs arrêtés : 13 (52 Mo) ; volumes : 3 (141 Mo, **on n'y touche pas**) ; cache de build : 1,7 Go.
Ces données viennent d'autres projets (sante-uadb, detection-tumeurs). Liste de suppression soumise à l'étudiant avant toute action.

### Nettoyage Docker (avec accord de l'étudiant)
- Supprimés : 10 conteneurs arrêtés du projet Compose `sante-uadb`, les 6 images `sante-uadb/*` et le cache de build (1,7 Go), avec `docker rm` sans `-v`.
- Conservés : **tous les volumes** (dont `sante-uadb_donnees-postgres`), tout `detection-tumeurs-cerebrales-irm`, les images tierces (grafana, prometheus, postgres, nginx).
- Disque libre : 9,1 Go → **11 Go**.

## Étape 1 — Cluster Docker (écrite ; vérifications à faire dans Codespaces)

### Choix validés
| | Choix | Raison |
|---|---|---|
| D1 | `docker/Dockerfile.spark` (base commune) puis `docker/Dockerfile.jupyter` construit à partir d'elle (+ jupyterlab) | Même Python et même PySpark pour le driver et les executors ; rôles séparés |
| D2 | 2 workers × 2 cœurs, executor de 512 Mo de heap | 4 tâches en parallèle, donc `num_workers=4` possible pour XGBoost (mode barrière) |
| D3 | Jars Kafka téléchargés au build, vérifiés par SHA-1 | Fonctionne hors ligne, reproductible, présent sur tous les nœuds |
| D4 | Dossier projet monté sur `/opt/workspace` dans tous les conteneurs Spark | Les executors écrivent eux-mêmes le Parquet : il faut un système de fichiers partagé |
| + | Kafka dans un profil Compose `streaming` | Il n'est lancé qu'à l'étape 2, ce qui libère 640 Mo pendant le ML |

### Budget mémoire, cible GitHub Codespaces (4 cœurs / 16 Go, x86_64)
Le conteneur worker contient **3 consommateurs** de mémoire, et la limite cgroup Docker s'applique à leur total :

| Dans un worker | Estimation |
|---|---:|
| JVM du démon Worker (`SPARK_DAEMON_MEMORY` = 256 Mo + métadonnées et threads) | ~0,35 Go |
| JVM de l'executor (heap `spark.executor.memory` = 2 Go + ~0,5 Go hors heap) | ~2,5 Go |
| Processus Python : 1 par cœur actif, soit 2 (pandas, pyarrow, xgboost et les partitions via `mapInPandas`) | ~0,7 Go |
| **Total estimé / limite** | **~3,55 / 4 Go** |

Avec 2 Go de heap, Spark réserve 300 Mo, et 60 % du reste (~1 Go) sert à l'exécution (jointures, tris) et au cache. C'est largement suffisant pour ~100 000 commandes.

| Conteneur | Réglage | mode ml | mode streaming |
|---|---|---:|---:|
| spark-master | démon 256 Mo | 0,5 Go | 0,5 Go |
| spark-worker-1 | 2 cœurs, executor de 2 Go | 4 Go | 4 Go |
| spark-worker-2 | 2 cœurs, executor de 2 Go | 4 Go | 4 Go |
| jupyter | driver 1 Go (~1,4 Go JVM) + noyau Python (`toPandas` pour les graphiques) + serveur | 2,5 Go | 2,5 Go |
| kafka | heap 512 à 768 Mo | — | 1,25 Go |
| **Somme des limites** | | **11 Gio** | **12,25 Gio** |

Il reste environ **3,75 Gio** pour l'OS du Codespace, le serveur VS Code (~1 Go) et dockerd.
Côté CPU, les 4 cœurs sont partagés : les executors en déclarent 4 (2 × 2), plus le driver et Kafka. Ce léger surengagement est acceptable, car le driver et Kafka consomment peu de CPU.

**`spark.executor.memoryOverhead`** (512m) : déclaré, mais **ignoré en standalone**. Seuls YARN et Kubernetes l'ajoutent au conteneur demandé ; ici, c'est la limite cgroup qui protège. La valeur est à recalibrer pour EMR (YARN) à l'étape 4.
**`spark.executor.pyspark.memory`** : non utilisé pour l'instant. Sous Linux, il borne chaque processus Python par un `RLIMIT_AS` (mémoire **virtuelle**) égal à valeur ÷ cœurs, alors que numpy, pyarrow et OpenMP réservent beaucoup d'espace virtuel. **Hypothèse à tester.**
**Contrôle prévu** : `docker stats` pendant le test XGBoost du notebook 00 (code de sortie 137 = conteneur tué pour dépassement mémoire).

> Historique : la première version visait le Mac (VM Docker de 4,8 Gio). L'étudiant avait corrigé un premier budget à 5,75 Go qui dépassait la VM, puis une version à 4,19 / 4,31 Gio avait été calculée (executor de 512 Mo, workers à 1,4 Go). Elle a été abandonnée avec le passage à Codespaces.

### Fichiers
`docker-compose.yml`, `docker/Dockerfile.spark`, `docker/Dockerfile.jupyter`, `docker/requirements-spark.txt`, `docker/conf/spark-defaults.conf`,
`../.devcontainer/devcontainer.json`, `scripts/get_data.sh`, `scripts/start.sh` (`ml` | `streaming`, option `--build`), `scripts/stop.sh` (`stop` ou `down`, **jamais `-v`**), `.env.example`, `notebooks/00_verification_cluster.ipynb`.

### Commandes
```bash
bash scripts/get_data.sh          # dataset (lancé automatiquement à la création du Codespace)
./scripts/start.sh ml --build     # 1er lancement : construit les images
./scripts/start.sh streaming      # ajoute Kafka (étape 2)
./scripts/stop.sh                 # arrêt (redémarrage rapide)
./scripts/stop.sh down            # suppression des conteneurs et du réseau, volumes conservés
```

### Difficultés et solutions
- **Réseau trop lent pour construire le cluster sur le Mac** (03-12) : 8 à 20 Ko/s mesurés, puis ~490 Ko/s sur une autre connexion, vite retombés à ~12 Ko/s.
  Trois `docker pull` ont échoué : `TLS handshake timeout` sur `auth.docker.io`, `context deadline exceeded`, puis `unexpected EOF` sur une couche de 325 Mo.
  Il fallait environ 1,5 Go d'images et ~150 Mo de paquets Python.
- **Décision : faire tourner le cluster dans GitHub Codespaces** (machine 4 cœurs / 16 Go, x86_64, Docker-in-Docker). Justification :
  - les téléchargements (Docker Hub, PyPI, Maven, Kaggle) se font sur le réseau du datacenter, et plus sur la connexion de l'étudiant ;
  - 16 Go de RAM au lieu de 4,8 Gio : on dimensionne de façon réaliste, plus seulement pour survivre ;
  - le navigateur n'échange que l'interface (VS Code, Spark UI, JupyterLab), ce qui reste supportable en bas débit ;
  - architecture **x86_64 comme les instances EMR m5/m6i** : les wheels Python utilisés en local seront les mêmes que sur EMR.
  Contreparties : quota d'heures limité (arrêter le Codespace après chaque séance), Codespace arrêté après 30 min d'inactivité et supprimé après une longue période d'inactivité, nécessité d'une connexion pour travailler.
- Conséquences techniques du passage en x86_64 et sous Linux :
  - `xgboost` → **`xgboost-cpu==2.1.4`** : même module, mais sans `nvidia-nccl-cu12` (~200 Mo, GPU inutile) qu'installe `xgboost` sur Linux x86_64 ;
  - **uid de « spark » aligné sur 1000** (`vscode`) : sous Linux, le bind mount garde les droits de l'hôte, et l'uid 185 d'origine ne pourrait pas écrire le Parquet ni les checkpoints ;
  - JupyterLab derrière le proxy Codespaces : `allow_origin_pat` sur `*.app.github.dev` pour les websockets.
- **Dataset dans le Codespace** sans le commiter : `scripts/get_data.sh`, lancé automatiquement à la création.
  Ordre : fichiers déjà présents, puis zip déposé à la main, puis API Kaggle avec les **secrets Codespaces** `KAGGLE_USERNAME` et `KAGGLE_KEY` (variables d'environnement passées à curl par stdin, jamais écrites).
  Méthode recommandée : Kaggle. Déposer le zip de 42 Mo prendrait environ 1 h à 12 Ko/s.
- Le `CLUSTER_ID` KRaft doit être un UUID encodé en base64 (22 caractères) ; une chaîne quelconque est refusée.
- `pyspark` n'est pas installé par pip : il est déjà dans l'image. Une seconde copie risquerait d'avoir une version différente de la JVM.

## Captures à faire

| Fichier | Quoi montrer | Étape |
|---|---|---|
| `docs/captures/00_environnement.png` | Terminal : `uname -m`, `docker version`, `docker compose version` | 0 |
| `docs/captures/01_compose_ps.png` | `./scripts/start.sh ml` puis `docker compose ps` : 4 conteneurs `healthy` / `running` | 1 |
| `docs/captures/02_spark_master_ui_workers.png` | http://localhost:8080 : 2 workers ALIVE (2 cœurs, 512 Mo) et l'application « 00-verification-cluster » en RUNNING | 1 |
| `docs/captures/03_jupyter_session_cluster.png` | Notebook 00, sortie de la 1re cellule : `spark://spark-master:7077` et parallélisme 4 | 1 |
| `docs/captures/04_spark_job_executors.png` | http://localhost:4040/executors : driver + 2 executors (spark-worker-1/2) avec leurs tâches terminées | 1 |
| `docs/captures/05_taches_par_worker.png` | Sortie de la cellule « Tâches par worker » et page Stages (8 tâches) | 1 |
| `docs/captures/06_xgboost_sur_executors.png` | Tableau des versions renvoyé par les 2 executors, puis le test XGBoost distribué | 1 |
| `docs/captures/07_logs_worker.png` | `docker compose logs spark-worker-1 \| grep -i executor` : lancement de l'executor | 1 |
| `docs/captures/08_docker_stats.png` | `docker stats --no-stream` pendant le test XGBoost : mémoire sous les limites | 1 |
| `docs/captures/09_kafka_up.png` | `./scripts/start.sh streaming` puis `kafka-topics.sh --list` qui répond | 1 |

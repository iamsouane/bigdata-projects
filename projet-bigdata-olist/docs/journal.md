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

## Étape 1 — Cluster Docker pour Codespaces (ABANDONNÉE le 04-12-2026, remplacée par l'étape 1 bis)

> Le code n'a jamais été testé dans Codespaces (branche jamais poussée). Le cluster tourne maintenant en local : voir l'étape 1 bis plus bas. Cette section est gardée pour l'historique (budget mémoire 16 Go, Spark 3.5.10).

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

## Étape 1 bis — Cluster Docker léger en local sur le Mac (04-12-2026)

### Pourquoi on change encore
Codespaces n'a jamais été utilisé et l'échéance est le 07-12. On refait tourner le cluster sur le Mac, mais le réseau (10 à 20 Ko/s) interdit de télécharger ~1,5 Go d'images Spark. Idée : **réutiliser ce qui est déjà sur le disque**. Le venv `~/Developer/.venvs/bigdata` contient pyspark 4.3.0, qui embarque tous les jars de Spark.

### Décisions (option A choisie par l'étudiant, option B en secours)
| Décision | Choix | Justification |
|---|---|---|
| Cluster | **A** : Docker léger (master + 2 workers + Jupyter). **B** (secours) : Spark `local[4]` depuis le venv + Kafka seul dans Docker | A respecte l'énoncé (cluster Docker). B coûte presque rien en réseau |
| Image | `python:3.12-slim` + `openjdk-21-jre-headless` (apt) + pyspark/py4j **copiés** depuis le venv (`additional_contexts` de Compose) | Aucun téléchargement de Spark. Image 2,76 Go (3,75 Go avant `COPY --chown`) |
| Spark | **4.3.0 / Scala 2.13 / Java 21 / Python 3.12** (au lieu de 3.5.10) | C'est la version du venv. À revérifier pour EMR à l'étape 4 : le code PySpark reste compatible |
| Connecteur Kafka | 4 jars dans `docker/jars/` via `scripts/get_jars.sh` (SHA-1 vérifiés) : `spark-sql-kafka-0-10_2.13:4.3.0`, `spark-token-provider-kafka-0-10_2.13:4.3.0`, `kafka-clients:3.9.2`, `commons-pool2:2.13.1` | Servent à l'image ET au Spark du Mac (plan B). Les autres dépendances sont déjà dans pyspark/jars |
| Kafka | `apache/kafka-native:4.3.2` (GraalVM, sans JVM) + mini-image `Dockerfile.kafka` | ~3 fois moins de RAM : limite 384 Mo au lieu de 1,25 Go |
| Mémoire | master 512 Mo ; worker 1280 Mo chacun (executor 512 Mo, 2 cœurs) ; jupyter 1280 Mo (driver 512 Mo) ; kafka 384 Mo | Somme 4,7 Gio pour une VM Docker de 4,8 Gio (mode streaming) |

### Versions exactes (figées dans `docker/requirements-spark.txt`)
Spark 4.3.0, py4j 0.10.9.9, Java 21.0.13, Python 3.12.16, numpy 2.5.5, pandas 3.1.1, pyarrow 26.0.1, scipy 1.18.1, scikit-learn 1.9.1, cloudpickle 3.1.3, xgboost 3.4.1, Kafka 4.3.2.

### Vérification réalisée
Job lancé depuis le conteneur Jupyter : master `spark://spark-master:7077`, parallélisme 8, **tâches par worker : spark-worker-1 = 4, spark-worker-2 = 4**, lecture de `olist_orders_dataset.csv` = **99 441 lignes**. `docker stats` : kafka 346/384 Mo, master 214/512, workers ~200-230/1280, jupyter 238/1280.

### Commandes de lancement
```bash
./scripts/start.sh streaming          # master + 2 workers + jupyter + kafka (1er lancement : ajouter --build)
./scripts/start.sh ml                 # sans Kafka
./scripts/stop.sh                     # arrêt ; « down » supprime les conteneurs, jamais -v
docker compose --profile streaming ps
```
`start.sh` crée `.env` (jeton Jupyter, `PYSPARK_SITE`) et lance `get_jars.sh` si les jars manquent.

### Difficultés et solutions
- **Healthcheck du master** : testait `127.0.0.1:7077`, mais le master écoute sur l'adresse de `spark-master` (option `--host`). Corrigé : test sur `spark-master:7077`.
- **Kafka natif : `AccessDeniedException` sur `/var/lib/kafka/data`.** L'image tourne en `appuser` (uid 1000) et ce dossier n'existait pas : Docker le crée à root au montage du volume. Solution : `docker/Dockerfile.kafka` crée le dossier avec le bon propriétaire (un volume vide reprend les droits du dossier de l'image).
- **Pas de `kafka-topics.sh` dans l'image native.** Les topics seront créés avec un client Python (étape 2). Healthcheck Kafka : `nc -z localhost 9092`.
- **Disque plein (445 Mo libres)** : `docker compose up --build` reconstruit l'image Spark une fois par service qui la partage (3 fois en parallèle), d'où 4,3 Go de cache de build. Erreur `input/output error`, puis VM Docker en lecture seule. Corrigé avec l'accord de l'étudiant : `docker builder prune`, `pip cache purge`, `brew cleanup`, redémarrage de Docker Desktop (~150 s). Aucun volume ni image tierce touchés. Disque libre : 3,8 Go. **À retenir : ne pas relancer `--build` à répétition.**
- **Erreur de diagnostic** : j'ai cru Docker bloqué après 12 minutes alors qu'il avait démarré en ~150 s. Les commandes `docker info` en boucle ont retardé la vérification.
- **Point ouvert** : pandas 3.1.1 est signalé « not fully supported » par PySpark. À trancher à l'étape 3 (fixer pandas 2.x ?) car `xgboost.spark` utilise `mapInPandas`. → **Clos à l'étape 3b** : pandas 3.1.1 gardé ; `xgboost.spark` (`mapInPandas`, Arrow) a entraîné les 4 configurations sans erreur sur les executors (captures 19). Sur EMR, Spark 3.5 viendra avec pandas 2.x.

### Questions de l'oral (réponses de référence, à reformuler)
**1. Pourquoi monter le dossier du projet au même chemin dans tous les conteneurs Spark ?**
Les executors écrivent eux-mêmes leurs fichiers (Parquet, checkpoints) et lisent les CSV avec le chemin que leur donne le driver. Sans dossier partagé au même chemin, chaque worker garderait sa part de la sortie dans son propre conteneur et le driver ne verrait pas les fichiers. En production, ce rôle est tenu par un stockage partagé (HDFS, S3).

**2. Que signifie « 4 tâches sur chaque worker » ? Comment Spark décide-t-il du parallélisme ?**
Le RDD avait 8 partitions, donc 8 tâches (1 tâche = 1 partition). Le cluster a 2 executors × 2 cœurs = 4 emplacements, donc 4 tâches simultanées : 2 vagues de 4. Le planificateur donne chaque tâche au premier emplacement libre ; ici le résultat est 4 par worker. Le « 8 » du parallélisme vient de `spark.default.parallelism` (réglé dans `spark-defaults.conf`), pas du nombre de cœurs.

**3. Pourquoi deux listeners Kafka (`kafka:9092` et `localhost:9094`) ?**
Un client se connecte à l'adresse d'amorçage, puis le broker lui répond avec son adresse *annoncée* (`advertised.listeners`) et le client se reconnecte dessus. Dans le réseau Docker, `kafka` se résout ; depuis le Mac, non : il faut `localhost:9094`, le port publié. Une seule adresse annoncée ne peut pas servir les deux. Le listener `CONTROLLER` (9093) sert au quorum KRaft.

## Étape 2 — Simulateur → Kafka partitionné → Structured Streaming → Parquet (04-12-2026)

### Décisions (choisies par l'étudiant)
| Décision | Choix | Justification |
|---|---|---|
| D1 Partitions | **4** | 1 partition par cœur du cluster (2 workers × 2 cœurs) : 4 tâches Spark en parallèle par micro-batch |
| D2 Clé Kafka | **`order_id`** | Répartition équilibrée (~49 400 messages par partition) ; les 2 événements d'une commande vont dans la même partition, donc restent dans l'ordre. `customer_state` aurait surchargé une partition (SP ≈ 42 %) |
| D3 Cadence | **Rejeu chronologique** (tri sur `event_time`) à débit fixe, **500 msg/s** | Proche d'un vrai flux ; 2 ans d'historique en 6 min 35 s |
| D4 Événements | **2 types** dans le même topic : `order_approved` (à `order_approved_at`) et `order_delivered` (à `order_delivered_customer_date`) | Anti-fuite **par construction** : l'événement de validation ne contient rien de postérieur. Les commandes « à scorer » = `approved` sans `delivered` |
| D5 Client Kafka | **`kafka-python` 3.0.13** (pur Python, ~250 Ko) | `confluent-kafka` (librdkafka) trop lourd à télécharger ; 500 msg/s largement tenus |

Proposé par défaut et accepté : anomalies injectées (`--anomaly-rate`), marquées par l'en-tête Kafka `anomaly` et `source = "simulated"`.

### Schéma JSON d'un événement (clé métier : `order_id` ; identifiant d'événement : `event_id`)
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
`order_delivered` : même enveloppe, `order: null`, `delivery: {order_delivered_customer_date, order_estimated_delivery_date}`.
- `event_id` **déterministe** (`<order_id>-approved` / `-delivered`) : un renvoi produit le même identifiant, donc il est dédoublonnable.
- Exclus de `order_approved` (anti-fuite) : `order_status` (statut final), `order_delivered_carrier_date`, `order_delivered_customer_date`, avis.
- `order_estimated_delivery_date` est gardée : elle est affichée au client dès l'achat. `shipping_limit_date` (date limite de remise au transporteur, fixée à la validation) est transportée ; son usage comme feature sera tranché à l'étape 3.
- Les articles restent en tableau (détail par article et vendeur) : l'agrégation « 1 ligne par commande » se fait à l'étape 3.

### Règles de filtrage du producteur (quantifiées)
99 441 commandes → 160 écartées sans `order_approved_at` (pas d'instant de prédiction) → **99 281 `order_approved`**.
Événements `order_delivered` : commandes `delivered` avec les deux dates → **96 456** (8 `delivered` sans date de livraison, 14 `delivered` sans `order_approved_at` écartées). 629 `order_approved` n'ont aucun article (commandes annulées / indisponibles).

### Application de streaming (`streaming/stream_orders.py`)
`readStream` Kafka (`kafka:9092`, `startingOffsets=earliest`, `maxOffsetsPerTrigger=20000`, en-têtes inclus) → `from_json` avec schéma explicite → contrôles qualité (`json_invalide`, `order_id_manquant`, `event_type_inconnu`, `event_time_invalide`, `contenu_order_manquant`, `prix_negatif`, `dates_livraison_manquantes`) → valides : watermark 10 min sur `kafka_timestamp` + `dropDuplicatesWithinWatermark(event_id)` + `is_delayed` + `n_items` → Parquet `data/lake/events/` partitionné par `event_type` ; rejetés : `data/lake/quarantine/` avec le message brut et la raison. Déclencheur 10 s. Deux checkpoints : `checkpoints/events/`, `checkpoints/quarantine/`.

### Commandes de lancement
```bash
./scripts/start.sh streaming
python producer/create_topic.py                                   # topic olist.orders, 4 partitions
docker compose exec jupyter spark-submit /opt/workspace/streaming/stream_orders.py   # streaming (laisser tourner)
python producer/producer.py --anomaly-rate 0.01                    # autre terminal : rejeu (~6,5 min)
python producer/check_topic.py                                     # offsets et 1 message par partition
docker compose exec -w /opt/workspace jupyter python streaming/check_output.py --base /opt/workspace
```
(`python` = celui du venv `~/Developer/.venvs/bigdata`.) Repartir de zéro : supprimer `data/lake/` et `checkpoints/` ET le topic.

### Résultats (run du 04-12-2026)
- Producteur : 197 664 messages en 395 s (500 msg/s) = 195 737 réels + 1 927 anomalies (426 JSON tronqués, 490 sans `order_id`, 533 prix négatifs, 478 doublons). Par partition : 49 329 / 49 159 / 49 500 / 49 676.
- **Reprise après arrêt** : job tué (SIGTERM) après le micro-batch 17 (offsets 20 571 / 20 432 / 20 380 / 20 559, soit 81 942 messages), pendant que le producteur continuait. Relancé avec le même checkpoint : reprise au batch 18, fin au batch 40 = offsets de fin du topic.
- **Bilan** : 197 664 = **195 737 valides** (99 281 approved + 96 456 delivered, 0 doublon : 195 737 `event_id` distincts) + **1 449 en quarantaine** + **478 doublons supprimés**. Tous les messages simulés sont écartés : aucun `source = simulated` dans les valides.
- Label : `is_delayed = 1` pour **6 534 (6,77 %)**, `0` pour 89 922 (93,23 %) → classes déséquilibrées (à traiter à l'étape 3).
- Preuves : `docs/preuves/10_create_topic.txt`, `11_checkpoint_offsets_avant_arret.txt`, `12_bilan_streaming.txt`, `13_check_topic.txt`, `14_producer_run.txt`.

### Garanties de traitement obtenues
- Producteur → Kafka : **au moins une fois** (`acks=all`, `retries=5`) ; un renvoi peut créer un doublon.
- Kafka → Parquet : **exactement une fois** sur la sortie. Le checkpoint enregistre les offsets d'un micro-batch AVANT de l'exécuter (`offsets/`), puis le valide (`commits/`) ; le sink fichier n'expose un fichier qu'une fois inscrit dans `_spark_metadata`. Un batch interrompu est rejoué avec les mêmes offsets, et ses fichiers orphelins sont ignorés par les lecteurs.
- De bout en bout : **effectivement une fois** pour les doublons arrivant à moins de 10 min (watermark) de l'original ; au-delà, l'`event_id` déterministe permet un dédoublonnage en batch à l'étape 3.

### Difficultés et solutions
- `describe_topics` de kafka-python 3 renvoie `partition_index`, `leader_id`, `name` (et pas `partition`, `topic`) : script corrigé.
- Application `demo-captures` (séance précédente) gardait les 4 cœurs : en standalone, la 1re application prend tout, la suivante reste `WAITING`. Arrêtée avec l'accord de l'étudiant.
- **Lecture du Parquet depuis le Mac impossible** : `_spark_metadata` contient des chemins absolus vus des conteneurs (`file:/opt/workspace/...`). La vérification se fait donc dans le conteneur Jupyter. **À retenir pour l'étape 4** : une fois copié sur S3, ce journal pointe vers des chemins invalides ; il faudra lire les fichiers Parquet sans `_spark_metadata` (copier seulement les `part-*` ou lire `events/event_type=*/`), en sachant qu'on perd alors le filtrage des fichiers de batchs avortés (ici aucun batch avorté côté écriture).
- Watermark sur `kafka_timestamp` et non sur `event_time` : le rejeu fait défiler ~2 jours d'historique par seconde ; un watermark en temps métier aurait supprimé l'état trop tôt.

### Questions de l'oral (réponses de référence, à reformuler)
**1. D'où viennent les doublons, et qu'est-ce qui les arrête ?**
Du producteur : avec `acks=all` et `retries`, si l'accusé de réception du broker se perd, le producteur renvoie un message pourtant déjà écrit (garantie « au moins une fois »). Ils peuvent aussi venir d'une source qui réémet. Deux mécanismes : (a) l'`event_id` **déterministe** (`<order_id>-approved`) donne la même identité au renvoi ; (b) `dropDuplicatesWithinWatermark(event_id)` supprime en streaming les doublons arrivés dans les 10 min (478 supprimés). Au-delà du watermark, un `dropDuplicates(event_id)` en batch à l'étape 3 sert de filet. Côté Spark, le checkpoint + `_spark_metadata` évitent que Spark lui-même crée des doublons lors d'une reprise.

**2. Comment Spark sait-il quel batch refaire ?**
Le journal en deux temps du checkpoint : `offsets/N` est écrit **avant** d'exécuter le batch N (les plages d'offsets à lire), `commits/N` **après** sa réussite. Au redémarrage, s'il existe `offsets/18` sans `commits/18`, Spark rejoue le batch 18 avec exactement les mêmes plages d'offsets ; sinon il en planifie un nouveau à partir du dernier offset validé. Les fichiers écrits par le batch avorté ne figurent pas dans `_spark_metadata`, donc les lecteurs les ignorent. Sans le dossier `checkpoints/events`, Spark repartirait de `startingOffsets=earliest` : tout le topic serait relu et réécrit (environ 195 000 doublons dans le Parquet), et l'état du dédoublonnage serait perdu.

**3. Pourquoi un événement `order_delivered` séparé ? Quelles commandes sont « à scorer » ?**
Parce que le modèle prédit à l'instant `order_approved_at`. Si la date de livraison réelle voyageait dans l'événement de validation, on transporterait une information du futur, ce qui est une fuite potentielle : il suffirait d'une erreur de sélection de colonne pour l'utiliser comme feature. Avec deux événements, la séparation est structurelle : les features viennent **uniquement** d'`order_approved`, le label **uniquement** d'`order_delivered`, et on les relie par `order_id`. Commandes à scorer : les `order_approved` sans `order_delivered` (pas encore livrées, donc sans label connu). Attention : ce groupe contient aussi des commandes annulées ou indisponibles, qui ne seront jamais livrées ; la règle exacte sera fixée à l'étape 3.

### Captures 13 et 14 : rejeu de démonstration isolé
Réalisées le 04-12-2026 à 06:11-06:16 : 40 000 événements à 100 msg/s. Topic `olist.orders.demo`, sorties `data/lake_demo/`, checkpoints `checkpoints_demo/` (options `--topic`, `--lake`, `--checkpoints` de `stream_orders.py`). On ne rejoue jamais dans `olist.orders` : un événement renvoyé plus de 10 min après l'original passerait le watermark et créerait de vrais doublons dans `data/lake/`.

## Étape 3a — Table « 1 ligne par commande », analyse exploratoire, découpage chronologique (04-12-2026)

### Décisions (choisies par l'étudiant)
| Décision | Choix | Justification |
|---|---|---|
| D1 Découpage (sur `order_approved_at`) | **C2 : embargo + purge**. Train : validée du 01-01-2017 au 28-02-2018 **et** livrée avant le 01-04-2018 ; mars 2018 dans aucun ensemble ; validation : avril-mai 2018 ; test : juin-août 2018 | Au 01-04-2018, une commande encore en transit n'a pas de label connu : la purge l'écarte du train. La purge seule (C1) retirait 3 778 commandes dont **39,6 %** en retard (les retards arrivent plus tard, donc dépassent la coupure) : biais de sélection (taux du train 7,97 % → 5,99 %). Avec un mois d'embargo, la purge ne retire plus que 323 lignes. Prix à payer : mars 2018 (7 083 commandes, mois de pic à 19 %) n'est utilisé nulle part |
| D2 Features | **B** : features de l'événement `order_approved` + **distance client – vendeur** (table de référence géolocalisation) | La distance est discriminante (taux de retard 4,6 % sous 250 km, ~13 % vers 2 250 km). Table statique, connue à la validation, donc pas de fuite. L'historique vendeur (C) a été écarté : risque de fuite et délai |
| D3 Scoring | **B** : `order_approved` sans `order_delivered`, **avec au moins un article** | L'absence d'article est connue dès la validation (contenu de l'événement) : critère légitime. 629 écartées |
| D4 Code | **B** : module `ml/features.py` importé par le notebook et (étape 4) l'application EMR | Une seule source de vérité pour la préparation |
| `shipping_limit_date` | **Incluse** (`shipping_limit_days` = limite − validation) | Fixée par la plateforme à la validation de la commande : disponible à l'instant de prédiction |
| 2016 | **Exclue** (267 commandes) | Période presque vide et atypique |
| Top catégories | 15 plus fréquentes **du train**, les autres → `autre` | Calculées sur le train seul : sinon la validation et le test influenceraient la préparation (fuite) |

### Compatibilité avec EMR (rappel de l'étape 0)
L'étape 0 avait choisi Spark 3.5 / xgboost 2.1.4 pour coller à EMR 7.14 (Spark 3.5.8). L'étape 1 bis a dû passer en local à Spark 4.3 / Python 3.12 / xgboost 3.4.1 (réseau). Règle adoptée : **le code ML n'utilise que des API présentes dans Spark 3.5 et Python 3.9-3.11** (`max_by` existe depuis Spark 3.3), et à l'étape 3b uniquement des paramètres de `SparkXGBClassifier` communs à xgboost 2.1 et 3.x. EMR réentraîne le modèle avec ses propres versions, donc aucun modèle n'est transféré entre versions.

### Règles de jointure et d'agrégation (1 ligne par commande)
- Articles : `explode(items)` puis `groupBy(order_id)` : nombre d'articles, vendeurs et produits distincts, sommes (prix, fret, poids, volume L×H×l), moyenne des photos, `shipping_limit_date` maximale.
- Vendeur principal = vendeur de l'article le plus cher (`max_by(…, price)`) : fournit `seller_state` et la position pour la distance.
- Paiements : nombre, échéances max, moyen de paiement du plus gros montant (`max_by(…, payment_value)`).
- Géolocalisation : préfixe lu en **chaîne** (sinon « 01037 » perd son zéro), points hors Brésil écartés, moyenne lat/lng par préfixe (19 010 préfixes), jointure **broadcast** côté client puis côté vendeur, distance haversine.
- Label : jointure interne avec `order_delivered` (`is_delayed` déjà calculé par le streaming) ; `label_delivered_ts` gardé pour la purge et les contrôles, **jamais comme feature** (liste fermée `NUM_FEATURES` / `CAT_FEATURES` / `BIN_FEATURES`).
- Doublons : `dropDuplicates(event_id)` en batch (0 retiré) ; `source = historical` uniquement.

### Résultats (run du 04-12-2026, `docs/preuves/16_metadata_preparation.json`)
| Règle | Lignes |
|---|---:|
| Commandes validées (1 ligne par commande, 99 281 `order_id` distincts) | 99 281 |
| Labellisées | 96 456 |
| – hors période (2016) | 267 |
| – embargo mars 2018 | 7 083 |
| – purgées (livrées après le 01-04-2018 ; 97,5 % en retard) | 323 |
| Sans label | 2 825 |
| – sans article (scoring) | 629 |

| Ensemble | Lignes | Retards | Taux | Validations |
|---|---:|---:|---:|---|
| train | 56 559 | 3 424 | 6,05 % | 2017-01-05 → 2018-02-28 |
| validation | 13 579 | 760 | 5,60 % | 2018-04-01 → 2018-05-31 |
| test | 18 645 | 672 | 3,60 % | 2018-06-01 → 2018-08-29 |
| scoring | 2 196 | — | — | |

Contrôles : 0 `order_id` commun entre les 4 ensembles ; max livraison du train (2018-03-31) < début validation ; 23 features (22 après le retrait de `purchase_month` à l'étape 3b), aucune postérieure à `order_approved_at` ; le scoring n'a pas de colonne de label.
Valeurs manquantes : `photos_mean` 2,03 %, `distance_km` 1,13 %, poids et volume 0,65 %, colonnes d'articles 0,63 % (commandes sans article), paiement 1 commande → **Imputer (médiane, appris sur le train)** à l'étape 3b.
Valeurs extrêmes à traiter en 3b : `shipping_limit_days` de −6,4 à 1 051 j, `approval_hours` jusqu'à 741 h, prix jusqu'à 13 440. Distributions très asymétriques : `log1p` + standardisation pour la LR.

### Fichiers et commandes
- `ml/features.py` (préparation), `notebooks/01_preparation.ipynb` (exécuté en entier, sorties enregistrées), sorties `data/processed/{train,validation,test,scoring}/` (Parquet, non versionnées) + `data/processed/metadata.json`.
```bash
./scripts/start.sh ml
docker compose exec -w /opt/workspace/notebooks jupyter jupyter nbconvert --to notebook --execute --inplace 01_preparation.ipynb   # ~2 min
cat data/processed/metadata.json
```

### Difficultés et solutions
- **Purge plus forte que prévu** (3 778 lignes, 39,6 % de retards) : biais de sélection découvert en mesurant le taux de retard des lignes purgées → embargo d'un mois (option C2).
- Graphique mensuel écrasé par 2016-09 (1 commande, 100 % de retard) : restreint à la période étudiée.
- `metadata.json` est écrit avec `open()` côté driver : valable en local (volume partagé), **à adapter pour S3 à l'étape 4**.
- Non-stationnarité : taux de retard de 1,2 % (juin 2018) à 19,2 % (mars 2018) ; le test, calme (3,6 %), aura une PR-AUC mécaniquement plus basse.

### Questions de l'oral (réponses de référence, à reformuler)
**1. Pourquoi le top 15 des catégories est-il calculé sur le train seulement ?**
Tout ce que la préparation « apprend » (liste de catégories, médianes d'imputation, moyennes de standardisation) est un paramètre du modèle. Le calculer sur toutes les données ferait entrer des informations de la validation et du test dans l'entraînement : une catégorie devenue fréquente seulement en été 2018 serait gardée parce qu'on a « vu » le futur. En production, au moment de l'entraînement, on ne connaît que le passé. Même règle pour l'`Imputer` et le `StandardScaler` en 3b : `fit` sur le train, `transform` partout.

**2. Que change `F.broadcast` sur la jointure avec la géolocalisation ?**
Une jointure normale (sort-merge) redistribue (*shuffle*) les deux tables par clé sur le réseau. Avec `broadcast`, la petite table (19 010 préfixes, quelques centaines de Ko) est copiée entière sur chaque executor, et la grande table est jointe sur place, sans shuffle. Adapté quand une table tient en mémoire (seuil automatique par défaut : 10 Mo, `spark.sql.autoBroadcastJoinThreshold`). Sur une table trop grosse, cela saturerait la mémoire des executors (512 Mo ici).

**3. Le test a 3,6 % de retards contre 6 % au train : effet sur la PR-AUC et la ROC-AUC ?**
La PR-AUC d'un classifieur aléatoire vaut le taux de positifs : 0,036 sur le test contre 0,056 en validation. La precision dépend directement de la proportion de positifs (moins de retards → plus de faux positifs pour un même seuil), donc la PR-AUC du test sera mécaniquement plus basse, même si le modèle est aussi bon. La ROC-AUC compare des taux calculés **à l'intérieur** de chaque classe (TPR, FPR) : elle est insensible à la proportion de positifs, mais elle paraît optimiste quand les négatifs dominent. C'est pourquoi on compare les modèles sur un même ensemble (validation) et on commente le test à part.

## Étape 3b — Pipeline, 3 familles de modèles, choix sur la validation, test, dérive (04-12-2026)

### Décisions (choisies par l'étudiant)
| Décision | Choix | Justification |
|---|---|---|
| E1 Déséquilibre | **Poids de classe** : retard = nb « à l'heure » / nb retards du train = **15,52**, à l'heure = 1 (`weightCol` LR et RF, `weight_col` XGBoost) | Toutes les données gardées, aucune ligne dupliquée (interdit par l'énoncé) ; les 2 classes pèsent autant dans la perte |
| E2 Critère de choix | **PR-AUC sur la validation** | Indépendante du seuil, centrée sur la classe rare ; ROC-AUC optimiste quand les négatifs dominent ; accuracy exclue |
| E3 Seuil | **Maximise F2** sur la validation (99 seuils, 0,01 à 0,99) | Un retard manqué (faux négatif : client mécontent, avis négatif, service client) coûte plus qu'une alerte inutile (faux positif : vérification logistique, SMS) ; F2 donne 2 fois plus de poids au recall |
| E4 Hyperparamètres | **Grille de 14 configurations sur la validation fixe** (pas de `CrossValidator` : plis aléatoires = fuite temporelle) | Respect de la chronologie, ~3 min de calcul |
| F1 `purchase_month` | **Retiré** (22 features) | Chaque mois n'apparaît qu'une fois au train : les arbres apprenaient des événements ponctuels. Test rapide (validation) : XGBoost ROC-AUC 0,660 avec, 0,708 sans ; LR inchangée (0,744 / 0,745) |
| G1 Analyse de dérive | **Faite** (notebook 03, descriptive, aucune décision modifiée) | Expliquer la chute validation → test par des chiffres |

### Pipeline (`ml/modeling.py`, fit sur le train, transform partout)
Avant le pipeline (`base_frame`) : cast en double, **plafonnement aux quantiles 1 % / 99 % du train** (`approxQuantile`, ex. `shipping_limit_days` borné à [3,55 ; 18,73]), catégories manquantes → `inconnu`, poids de classe.
Pipeline : [`SQLTransformer` log1p (LR)] → `Imputer` (médiane) → `StringIndexer` (`handleInvalid="keep"`) → `OneHotEncoder` → `VectorAssembler` (91 dimensions) → [`StandardScaler` (LR)]. Deux variantes : « linéaire » (LR) et « arbres » (RF, XGBoost, insensibles aux transformations monotones). Le modèle sauvegardé est le `PipelineModel` complet (préparation + modèle).
Compatibilité EMR : uniquement des API Spark ≥ 3.0 et des paramètres `SparkXGBClassifier` communs à xgboost 2.1 et 3.x (`features_col`, `label_col`, `weight_col`, `num_workers`, `max_depth`, `n_estimators`, `learning_rate`, `subsample`, `colsample_bytree`, `random_state`).

### Résultats sur la validation (avril-mai 2018 ; 13 579 commandes, 760 retards)
Grille complète : `docs/preuves/17_resultats_modeles.json`. Meilleure configuration par famille :

| Modèle | Configuration | Precision | Recall | F1 | ROC-AUC | PR-AUC | Seuil F2 | Entraînement |
|---|---|---:|---:|---:|---:|---:|---:|---:|
| **Logistic Regression** | sans régularisation (`regParam=0`) | 0,134 | 0,586 | 0,217 | **0,750** | **0,151** | 0,57 | 3,8 s |
| XGBoost | `max_depth=4`, 200 arbres | 0,105 | 0,630 | 0,180 | 0,708 | 0,130 | 0,48 | 9,8 s |
| Random Forest | 100 arbres, profondeur 12 | 0,122 | 0,463 | 0,194 | 0,687 | 0,112 | 0,49 | 26,8 s |
| Aléatoire | | | | | 0,500 | 0,056 | | |

Matrices de confusion (validation) : LR TP 445 / FN 315 / FP 2 889 / TN 9 930 ; XGBoost 479 / 281 / 4 073 / 8 746 ; RF 352 / 408 / 2 526 / 10 293.
Tendances de la grille : la LR s'améliore quand on **réduit** la régularisation (0,1 + L1 → PR-AUC 0,079) ; XGBoost se **dégrade** quand on augmente sa complexité (400 arbres ou profondeur 6) ; RF plafonne à 0,11. Lecture : signal faible et données qui dérivent → les modèles flexibles apprennent des particularités de 2017 qui ne se reproduisent pas.
Remarque : avec `regParam=0`, `elasticNetParam` n'a aucun effet ; les configurations 0/0 et 0/0,5 sont le même modèle (écart à la 5e décimale).

**Modèle retenu : régression logistique sans régularisation, seuil 0,57.** Conséquence pour l'étape 4 : xgboost n'est pas nécessaire sur EMR pour le modèle final.

### Test (juin-août 2018 ; 18 645 commandes, 672 retards), évalué une seule fois
| Precision | Recall | F1 | F2 | ROC-AUC | PR-AUC | TP | FN | FP | TN |
|---:|---:|---:|---:|---:|---:|---:|---:|---:|---:|
| 0,048 | 0,415 | 0,086 | 0,163 | 0,624 | 0,063 (aléatoire 0,036) | 279 | 393 | 5 574 | 12 399 |

Chute nette par rapport à la validation. Rien n'a été modifié après avoir vu le test.

### Analyse de la dérive (`notebooks/03_derive.ipynb`, `docs/captures/18_derive_temporelle.png`)
| Ensemble | Retards réels | Proba moyenne prédite | Alertes (seuil 0,57) | Délai promis médian | Délai réel médian | ROC-AUC |
|---|---:|---:|---:|---:|---:|---:|
| train | 6,05 % | 0,446 | 23,5 % | 24,1 j | 10,9 j | 0,703 |
| validation | 5,60 % | 0,463 | 24,6 % | 22,5 j | 8,8 j | 0,750 |
| test | 3,60 % | 0,485 | 31,4 % | 20,0 j | 7,0 j | 0,624 |

Mois du test : délai promis médian **27,3 j (juin) → 19,4 j (juillet) → 13,5 j (août)** ; délai limite d'expédition médian **6 j → 4 j** à partir de juillet (4 j n'existait au train qu'en janvier-février 2017) ; délai réel en baisse continue (13,4 j en février 2018 → 6,6 j en août).
**Interprétation** : Olist a changé sa politique en été 2018 (promesses plus courtes, vendeurs pressés) pendant que les livraisons accéléraient. Le modèle a appris « promesse courte = risque » : il lève plus d'alertes en juillet-août (proba moyenne 0,52-0,54) alors que la vraie relation a changé. C'est à la fois un **décalage des covariables** (valeurs jamais vues au train) et une **dérive de concept** (le lien promesse → retard n'est plus le même). Juin est l'inverse : promesses longues, livraisons rapides, 1,2 % de retards.
**Pistes (non réalisées, faute de temps)** : réentraîner régulièrement (fenêtre glissante), features relatives (promesse comparée à la moyenne récente de la même route), surveillance de la dérive (distribution des features et taux d'alertes) en production.

### Fichiers et commandes
`ml/modeling.py`, `notebooks/02_modeles.ipynb` (grille, choix, test ; ~3 min), `notebooks/03_derive.ipynb` (~1 min), `models/03b_LogisticRegression/` (non versionné), `docs/preuves/17_resultats_modeles.json` (configuration retenue, plafonds, poids, grille, test).
```bash
./scripts/start.sh ml
docker compose exec -w /opt/workspace/notebooks jupyter jupyter nbconvert --to notebook --execute --inplace 02_modeles.ipynb
docker compose exec -w /opt/workspace/notebooks jupyter jupyter nbconvert --to notebook --execute --inplace 03_derive.ipynb
```

### Difficultés et solutions
- Arbres moins bons que la LR au premier essai → `purchase_month` identifiée comme source de surapprentissage temporel (F1).
- `eval_metric="aucpr"` de XGBoost affichait la PR-AUC **du train pondéré** à chaque arbre (0,84, trompeur et verbeux) : retiré ; l'évaluation se fait sur la validation.
- `VectorAssembler` refuse les null : `same_state` mis à 0 quand l'état du vendeur manque.
- Graphique de dérive : échelle ×100 erronée sur la probabilité → second axe.
- Captures 19 : faites par l'agent (application `02-modeles-xgboost-captures`, `logs/capture_xgb.py` : rejoue les 4 configurations XGBoost puis garde la session ouverte 4 min). Dans l'UI, le stage d'entraînement ne s'appelle pas `collect at .../xgboost/spark/core.py` mais **`fit at /opt/workspace/ml/modeling.py:194`** : Spark affiche la ligne du code utilisateur qui a déclenché le job. On le reconnaît à ses **2 tâches** (= `num_workers`) de plusieurs secondes, une par executor.

### Questions de l'oral (réponses de référence, à reformuler)
**1. Pourquoi un seuil de 0,57 et pas 0,5 ? Pourquoi le choisir sur la validation ?**
0,5 n'est le bon seuil que si les probabilités sont calibrées et que les deux erreurs coûtent pareil. Ici, aucune des deux conditions : les poids de classe (×15,5) font monter les probabilités (moyenne ≈ 0,45 alors que 6 % des commandes sont en retard), et on veut privilégier le recall (F2). On teste donc 99 seuils et on garde celui qui maximise F2. Le seuil est un **hyperparamètre** : le choisir sur le test reviendrait à régler le modèle sur les données censées mesurer sa performance future, et la mesure serait trop optimiste. Le test doit rester une donnée jamais vue.

**2. Coût d'une alerte vs d'un retard manqué ; pourquoi F2 ?**
Sur la validation, au seuil 0,57 : 445 retards détectés, 315 manqués, 2 889 fausses alertes. Une fausse alerte (FP) coûte une action préventive inutile : vérifier l'expédition, relancer le vendeur, envoyer un message au client. C'est peu cher et automatisable. Un retard manqué (FN) coûte un client mécontent, un avis négatif (les avis d'Olist chutent fortement en cas de retard), des contacts avec le service client, voire une annulation. Le FN coûte plus cher, donc on accepte plus de FP pour gagner du recall : F2 pondère le recall 2 fois plus que la precision (β = 2). Le prix : une precision de 13 %, soit environ 6,5 alertes pour un vrai retard. Acceptable si l'action déclenchée est bon marché.

**3. Pourquoi pas d'accuracy ?**
Avec 96,4 % de commandes à l'heure dans le test, un modèle qui répond toujours « à l'heure » obtient **96,4 % d'accuracy** (17 973 / 18 645) et ne détecte aucun retard (recall 0). Notre modèle a une accuracy plus faible (≈ 68 %, (279 + 12 399) / 18 645) alors qu'il est plus utile. L'accuracy est dominée par la classe majoritaire : elle récompense l'inaction. On regarde donc recall, precision, F1/F2 et PR-AUC de la classe « retard ».

## Étape 4 — Application autonome et EMR (04-12-2026)

### Relecture face à l'énoncé avant l'étape 4
Couvert : 3.1, 3.2, 5.1, 5.2, 6, 7.1-7.3, sécurité (aucun secret suivi par git). À faire à l'étape 5 : **README** (livrable 2), partie **B.5** dans le rapport (volume `olist-kafka-data`, réseau `olist-net`, ressources, arrêt/redémarrage), schémas JSON et datasets dans le rapport, noms du binôme. Branche poussée sur GitHub le 04-12-2026 (sauvegarde).

### Décisions (recommandations acceptées par l'étudiant)
| Décision | Choix | Justification |
|---|---|---|
| H1 Cluster | EMR 7.x (Spark 3.5) sur EC2 : **1 primaire + 2 core m5.xlarge**, `--auto-terminate` après le step, arrêt après 1 h d'inactivité | Distribution réelle à montrer ; < 1 $ pour une exécution |
| H2 Dépendances | **Pas de bootstrap** : la régression logistique n'utilise que pyspark et numpy, présents sur EMR. Le programme relève les versions sur chaque executor | Énoncé : XGBoost « si le modèle sélectionné l'exige » |
| H3 Données d'entraînement | **Train seul**, seuil 0,57 fixé à l'étape 3b | Les métriques EMR doivent retrouver celles du local (reproductibilité) ; train + validation = piste de production |
| H4 Dépôt S3 | `processed/` (8,2 Mo) + `raw/` compacté (25 Mo) + `application/` | Chaîne obligatoire complète (Parquet du streaming → S3) malgré la connexion lente |

Compte AWS : compte personnel (carte bancaire). **Écart repéré** : le compte de la CLI n'est pas celui annoncé par l'étudiant → confirmation demandée avant toute commande payante. Aucun numéro de compte n'est écrit dans le dépôt.

### Fichiers
- `emr/train_and_score.py` : application autonome (versions driver + executors, lecture `processed/`, préparation apprise sur le train, réentraînement, métriques validation et test au seuil fixé, prédictions test et scoring, écritures sous `run_id=<id>`). Le JSON des métriques est écrit **via Spark** (et non `open()`), pour fonctionner sur S3.
- `emr/config_retenue.json` : modèle, hyperparamètres, seuil (issus de `docs/preuves/17_resultats_modeles.json`).
- `emr/compact_raw.py` : relit le lac (avec `_spark_metadata`) et réécrit 2 fichiers zstd par dossier, **sans** `_spark_metadata` (chemins `file:/opt/workspace/...` invalides sur S3). 195 737 événements et 1 449 rejets, relus à l'identique ; 58 Mo → 25 Mo.
- `emr/package.sh [--raw]` : construit `data/s3_staging/` (non versionné), copie exacte du bucket : `raw/`, `processed/`, `application/` (`train_and_score.py`, `ml.zip`, `config_retenue.json`).

### Organisation S3 prévue
`raw/events/event_type=*/`, `raw/quarantine/` · `processed/{train,validation,test,scoring}/` · `application/` · `results/model/run_id=<id>/` · `results/metrics/run_id=<id>/` · `results/predictions/run_id=<id>/{test,scoring}[_csv]/` · `logs/` (journaux EMR).
**Séparation test / production simulée** : `processed/test/` (labellisé, sert aux métriques) et `processed/scoring/` (sans label, commandes à scorer) sont deux préfixes distincts ; chaque prédiction porte `ensemble` et `run_id`. Les événements simulés (anomalies) ont été écartés dès le streaming (`source = historical` uniquement, rejets en quarantaine).

### Pourquoi ce découpage S3 / EMR (à expliquer à l'oral)
- **Stockage et calcul séparés.** S3 garde les données et les résultats en permanence, pour quelques centimes par mois. Le cluster EMR n'existe que le temps du calcul : on le crée avec son step, il exécute `spark-submit`, puis s'éteint seul (`--auto-terminate`). C'est le modèle **éphémère** du cloud : on paie le calcul à la seconde, et rien n'est perdu quand le cluster disparaît, puisque tout est dans S3.
- **Préfixes par rôle.** `raw/` (événements tels que sortis du streaming), `processed/` (données préparées), `application/` (code et configuration), `results/` (sorties, une par `run_id`), `logs/` (journaux EMR). On peut relancer l'application sans écraser un run précédent, et on sait toujours quel code et quelles données ont produit un résultat.
- **Le cluster ne garde rien.** Code, configuration et données sont lus sur S3 au démarrage : n'importe quel cluster neuf peut refaire le calcul (reproductibilité).
- **Pour l'oral : le cluster est éphémère.** Il lit le code et les données dans S3, écrit ses résultats dans S3, puis disparaît. Après sa destruction, il ne reste que ce qui est dans S3 : c'est pour cette raison que le `run_id` est indispensable pour retrouver quel run a produit quels résultats.
- **Commandes par phases, chacune validée par l'étudiant** : 0 alerte de budget, 1 bucket et envoi, 2 vérifications gratuites, 3 cluster avec step (seule phase payante), 4 preuves et arrêt.

### Phases réalisées
- **Phase 0** : budget `olist-emr-5usd` (5 $/mois, coût **hors crédits** : `IncludeCredit=false`), e-mails à 50 % et 100 %.
- **Phase 1** : bucket `s3://<bucket>` (nom dans `.env`, non versionné) créé dans `eu-north-1`, blocage de l'accès public activé (4 protections).
- **Phase 2** (`./emr/run_emr.sh check`) : m5.xlarge disponible dans les 3 zones, VPC par défaut présent, rôles EMR absents. **BLOCAGE** : `elasticmapreduce:ListReleaseLabels`, `elasticmapreduce:ListClusters` et `emr-serverless:ListApplications` → `AccessDeniedException ... with an explicit deny in a service control policy`. Le compte « crédits » est membre d'une **AWS Organization** dont il n'est pas le compte de gestion ; une SCP interdit EMR. Une SCP s'applique à **tous** les utilisateurs du compte membre, root compris, et ne peut être modifiée que depuis le compte de gestion de l'organisation. Décision à prendre par l'étudiant.

### Changement de compte AWS (option A choisie par l'étudiant)
- Compte « crédits » bloqué par une SCP (voir plus haut) → **compte personnel** de l'étudiant, via un **utilisateur IAM dédié `olist-emr`** (jamais les clés du root) et le profil CLI `olist-perso`, région **`us-east-1`**. `.env` (non versionné) contient seulement les noms : `AWS_PROFILE`, `AWS_REGION`, `S3_BUCKET`, `EMR_SERVICE_ROLE`, `EMR_INSTANCE_PROFILE`.
- Vérifications gratuites (`./emr/run_emr.sh check`) : EMR **7.14.0** disponible, m5.xlarge dans 5 zones, VPC par défaut, budget existant `TP-EMR-budget` (2 $/mois).
- **Rôles réutilisés** du devoir EMR précédent : `EMRServiceRole-TP` (service) et `EMREC2Role-TP` (profil d'instance). Ce dernier n'avait accès qu'à l'ancien bucket ; on lui a **ajouté** la politique en ligne `Olist-S3-Access` (`emr/policy_ec2_olist_s3.json`) : lecture de `application/`, `processed/`, `raw/`, écriture dans `results/` et `logs/` du bucket Olist uniquement (**moindre privilège**). `create-default-roles` écarté : son rôle EC2 donne accès à tous les buckets du compte.
- Nouveau bucket privé `s3://<bucket>` (us-east-1, accès public bloqué). Le bucket du compte « crédits » (envoi complet, inutilisé) sera supprimé à la fin.
- Incident de sécurité : la clé d'accès a été collée dans la conversation. Elle est à **désactiver et supprimer juste après l'exécution EMR**, et le CSV `~/Downloads/olist-emr_accessKeys.csv` à supprimer. Configuration de la CLI faite par un script qui lit le CSV sans afficher la clé.

### Difficultés et solutions
- **1er cluster (`j-07226452QYGN017XHX12`, 16:47) : `TERMINATED_WITH_ERRORS` en 40 s**, step `CANCELLED`, **0 heure d'instance facturée**. Raison : `Service role EMRServiceRole-TP has insufficient EC2 permissions`. La politique gérée `AmazonEMRServicePolicy_v2` n'autorise EMR à créer ou modifier des ressources EC2 que si elles portent le tag `for-use-with-amazon-emr-managed-policies=true` (la console l'ajoutait au devoir précédent, pas la CLI). Correction dans `run_emr.sh` : sous-réseau et groupes de sécurité EMR déjà tagués (ceux du devoir précédent, références dans `.env`) passés dans `--ec2-attributes`, et tag ajouté au cluster.
- **Clé d'accès renouvelée** par l'étudiant (l'ancienne, exposée, est supprimée). Piège rencontré : dans `aws configure`, la valeur entre crochets est la valeur actuelle ; appuyer sur Entrée sans rien taper la conserve.
- **Envoi S3 interrompu** : `AWS_ERROR_HTTP_CHANNEL_THROUGHPUT_FAILURE`. Le client de transfert CRT de la CLI v2 coupe les connexions sous un débit minimum, et la connexion (10-20 Ko/s) est en dessous ; puis coupure réseau. Solution sans modifier `~/.aws/config` : fichier de configuration temporaire (`AWS_CONFIG_FILE`) avec `preferred_transfer_client = classic` et `max_concurrent_requests = 2`, `AWS_RETRY_MODE=adaptive`, `AWS_MAX_ATTEMPTS=10`, et `aws s3 sync` relancé en boucle (il ne renvoie que les fichiers manquants).

### Test local de l'application (cluster Docker, `--run-id test-local`)
```bash
./emr/package.sh --raw
S=data/s3_staging
docker compose exec -w /opt/workspace jupyter spark-submit --py-files $S/application/ml.zip \
  $S/application/train_and_score.py --data $S/processed --config $S/application/config_retenue.json \
  --results data/results_local --run-id test-local
```
Résultat : réentraînement en 13 s ; validation ROC-AUC 0,7496 / PR-AUC 0,1509 ; **test ROC-AUC 0,6238 / PR-AUC 0,0625, TP 279, FP 5 574, FN 393, TN 12 399 : identique au notebook 02**. Scoring : 699 alertes sur 2 196 commandes. Executors : `spark-worker-1` et `spark-worker-2` (Python 3.12.16, numpy 2.5.5, pyspark 4.3.0).

### Exécution EMR réussie (2e cluster, 04-12-2026)
| Élément | Valeur |
|---|---|
| Cluster | `j-01216711EUQZCJQCTX8B`, EMR **7.14.0**, Spark, 1 primaire + 2 core **m5.xlarge**, `us-east-1c` |
| Chronologie | créé 16:50:14 → `RUNNING` ~16:55 → step 16:55:03 → 16:56:44 (**1 min 41 s**) → `TERMINATED` 16:58:36 (« Steps completed », arrêt automatique) |
| Step | `train-and-score-20261204-165010` : **COMPLETED** |
| Run | `run_id = 20261204-165010` ; réentraînement 16,3 s ; programme complet 55,3 s |
| Versions relevées | driver et **2 executors sur 2 nœuds core distincts** : Python **3.11.18**, pyspark **3.5.8+amzn.0**, numpy 1.26.4, xgboost absent (inutile pour la LR), master `yarn`, parallélisme 8 |
| Coût | 24 heures normalisées (3 nœuds × 8, m5.xlarge arrondi à l'heure dans ce compteur) ; facturation réelle à la seconde : ~8,4 min × 3 nœuds × (0,192 $ EC2 + 0,048 $ EMR)/h ≈ **0,10 $**. 1er cluster : 0 $ |

**Métriques EMR = métriques locales, au chiffre près** (preuve de reproductibilité, et de la compatibilité du code Spark 4.3 / Python 3.12 → Spark 3.5 / Python 3.11) :

| Ensemble | ROC-AUC | PR-AUC | Precision | Recall | F1 | TP | FP | FN | TN |
|---|---:|---:|---:|---:|---:|---:|---:|---:|---:|
| validation | 0,7496 | 0,1510 | 0,1335 | 0,5855 | 0,2174 | 445 | 2 889 | 315 | 9 930 |
| test | 0,6238 | 0,0625 | 0,0477 | 0,4152 | 0,0855 | 279 | 5 574 | 393 | 12 399 |

Scoring : **699 alertes sur 2 196 commandes** à scorer.

**Chemins exacts des résultats** (`<bucket>` = valeur de `S3_BUCKET` dans `.env`) :
- modèle : `s3://<bucket>/results/model/run_id=20261204-165010/` (PipelineModel complet : SQLTransformer, Imputer, StringIndexer, OneHotEncoder, VectorAssembler, StandardScaler, LogisticRegression)
- métriques : `s3://<bucket>/results/metrics/run_id=20261204-165010/part-00000-*.txt` (JSON : métriques, configuration, plafonds, poids, versions)
- prédictions : `s3://<bucket>/results/predictions/run_id=20261204-165010/{test,scoring}/` (Parquet : `order_id`, `prediction`, `probability_delay`, `ensemble`, `run_id`, `approved_ts`, + `is_delayed` pour le test) et `{test,scoring}_csv/` (`order_id`, `prediction`, `probability_delay`)
- journaux EMR : `s3://<bucket>/logs/j-01216711EUQZCJQCTX8B/` (sortie du driver : `steps/<step>/stdout.gz`)

Preuves : `docs/preuves/20_emr_cluster_step.txt`, `21_emr_step_stdout.txt`, `22_emr_objets_s3.txt`, `23_emr_metrics_run_20261204-165010.json` (nom du bucket et numéros de compte masqués) ; images `docs/captures/20-22_*.png`.

### Commandes de l'étape 4 (reproductibles)
```bash
./emr/package.sh --raw                                   # data/s3_staging/ (copie du futur bucket)
aws s3 sync data/s3_staging/ s3://<bucket>/              # connexion lente : client classic (voir difficultés)
./emr/run_emr.sh check                                   # vérifications gratuites
./emr/run_emr.sh create emr-7.14.0                       # cluster + step, arrêt automatique (payant)
./emr/run_emr.sh status <cluster-id>                     # suivi
./emr/run_emr.sh results                                 # objets produits
```

### Relecture de l'étape 4 face à l'énoncé (partie D et § 9)
D.1 dépôt S3 (préparées, scoring, application) ✅ · D.2 cluster, rôles IAM, permissions S3, configuration et coût justifiés ✅ · D.3 dépendances vérifiées sur les nœuds core (pas de XGBoost : modèle retenu = LR) ✅ · D.4 step `spark-submit` ✅ · D.5 lecture S3, préparation identique, **réentraînement**, métriques, prédictions test et scoring ✅ · D.6 modèle, métriques, prédictions dans S3, chemins exacts et preuves ✅ · D.7 cluster terminé (automatiquement) ✅ · § 9 organisation S3 (+ `processed/validation/`, `raw/`) ✅, fichier de prédictions avec `order_id`, `prediction`, `probability_delay` ✅, `run_id` ✅ · § 4 transfert local → S3 et séparation test / production simulée décrits ✅ · § 10.5 preuve « étape EMR réussie et objets produits dans S3 » ✅ (captures 20, 21, 22, 24).

### Reste à faire (nettoyage, sur accord)
- ~~Supprimer le bucket du compte « crédits »~~ **fait le 04-12 à 17:21** (18 objets, 32,9 Mo ; preuve `docs/preuves/24_bucket_credits_avant_suppression.txt`). Le budget `olist-emr-5usd` de ce compte est gratuit et peut rester.
- Après le rendu : retirer `AdministratorAccess` de `olist-emr` (ou supprimer l'utilisateur et sa clé), retirer la politique `Olist-S3-Access` du rôle `EMREC2Role-TP`, vider le bucket Olist si on ne le garde pas.

## Étape 5 — Documentation et préparation de l'oral (04-12-2026)

### Décisions (choisies par l'étudiant)
| Décision | Choix | Justification |
|---|---|---|
| I1 Format du rapport | **Markdown (`docs/rapport.md`) + PDF généré** (`docs/rapport.pdf`, 20 pages A4) | Une seule source ; PDF pour le dépôt |
| I2 Schéma d'architecture | **Mermaid** dans le README (affiché par GitHub) + **PNG** (`docs/captures/00b_architecture.png`) pour le rapport et le PDF | Lisible partout |
| I3 Démonstration | **Hybride** : chaîne Kafka → Streaming → Parquet en direct (topic neuf `olist.orders.oral`), EMR par les captures | Fiable, gratuite |
| Binôme | Serigne Ismaila SOUANE, Moussa NIANG | |

### Fichiers
- `README.md` : prérequis, versions, données, cluster (ressources, réseau, volumes, arrêt / redémarrage), ingestion, notebooks, application et EMR, organisation S3, arrêt et nettoyage, sécurité.
- `docs/rapport.md` complété : en-tête du binôme, § 0 architecture, partie **B.5** (volumes, réseau, ressources, arrêt), **schéma JSON** de l'événement, justification du topic, **schéma des datasets** préparés, § 6 conclusion, limites et perspectives.
- `docs/oral.md` : déroulé minuté et répartition de la parole, scénario de démo (avec plan de secours), chiffres clés, toutes les questions / réponses de référence (étapes 0 à 4), questions pièges.
- `.env.example` : variables AWS (noms seulement).
- Outils PDF sans téléchargement : `scripts/md_html.py` (Markdown → HTML avec `mistune`, dans le conteneur) et `scripts/html_pdf.swift` (HTML → PDF paginé A4 avec WebKit).
```bash
docker compose exec -w /opt/workspace jupyter python scripts/md_html.py docs/rapport.md docs/rapport.html
swift scripts/html_pdf.swift docs/rapport.html docs/rapport.pdf
```

### Vérifications
- Tous les fichiers et images cités dans `README.md`, `rapport.md` et `oral.md` existent (contrôle automatique).
- **Démo de l'oral exécutée** : topic `olist.orders.oral` créé (4 partitions), streaming lancé, 2 000 événements à 100 msg/s (+ 12 anomalies) → 2 012 messages (492 / 530 / 495 / 495 par partition), 56 fichiers Parquet dans `data/lake_oral/events/event_type=*/`, quarantaine alimentée. Ce topic et ces dossiers ont servi au test : pour l'oral, en prendre de nouveaux (ou supprimer `data/lake_oral/`, `checkpoints_oral/` et changer de nom de topic).
- Livrables § 10 : 1 dépôt ✅ · 2 README ✅ · 3 notebooks 01-03 ✅ · 4 rapport + PDF ✅ · 5 preuves ✅ · 6 fiche d'oral ✅.

### À faire après le rendu
Retirer la politique `Olist-S3-Access` de `EMREC2Role-TP` ; désactiver et supprimer la clé de `olist-emr` (ou supprimer l'utilisateur) ; vider et supprimer le bucket Olist si on ne le garde pas ; le budget `olist-emr-5usd` du compte « crédits » peut rester (gratuit).

## Captures à faire

Ranger les images dans `docs/captures/` avec `./scripts/ranger_capture.sh <nom>` (déplace la dernière capture du Bureau et la renomme) ; elles sont référencées dans `docs/rapport.md`.
Les sorties de terminal sont aussi sauvées en texte dans `docs/preuves/` (00, 01, 07, 08, 09) : preuve de secours si une capture manque.
Les captures des pages web (8080, 4040) se font quand une application Spark est active ; sinon la page est vide.
Le notebook 00 a été exécuté en entier (`nbconvert --execute --inplace`) : ses sorties sont enregistrées dans le fichier et visibles à l'ouverture dans JupyterLab.

| Fichier | Quoi montrer | Étape | État |
|---|---|---|---|
| `00b_architecture.png` | Schéma d'architecture et de flux (local Docker → S3 → EMR) | 5 | ✅ généré (matplotlib) |
| `00_environnement.png` | `uname -m`, versions Docker et Compose | 0 | ✅ rendu texte |
| `01_compose_ps.png` | 5 conteneurs, Kafka et Spark `healthy` | 1 bis | ✅ rendu texte |
| `02_spark_master_ui_workers.png` | UI du master : 2 workers ALIVE (2 cœurs, 512 MiB) | 1 bis | ✅ capture (pas d'application en RUNNING visible : couvert par la capture 13, qui montre une application RUNNING sur le master) |
| `03_jupyter_session_cluster.png` | Notebook 00, cellule 1 : `spark://spark-master:7077`, parallélisme 8 | 1 bis | ✅ capture |
| `03b_executors_enregistres.png` | Notebook 00, cellule 2 : driver + 2 executors enregistrés | 1 bis | ✅ capture |
| `04_spark_job_executors.png` | UI du driver /executors : driver + 2 executors, 19 tâches | 1 bis | ✅ capture |
| `05_taches_par_worker.png` | Notebook 00, cellule « tâches par worker » : 4 + 4 | 1 bis | ✅ capture (VS Code, 06:25) |
| `06_xgboost_sur_executors.png` | Fin de l'entraînement XGBoost distribué (11,1 s) et prédictions | 1 bis | ✅ capture |
| `06b_versions_executors.png` | Notebook 00 : tableau des versions renvoyées par les 2 workers | 1 bis | ✅ capture (VS Code, 06:25) |
| `07_docker_stats.png` | Mémoire sous les limites pendant un job | 1 bis | ✅ rendu texte |
| `08_kafka_healthy.png` | Kafka `healthy`, port 9092 ouvert | 1 bis | ✅ rendu texte |
| `09_logs_workers.png` | Logs des workers : « Asked to launch executor » | 1 bis | ✅ rendu texte |
| `10_topic_4_partitions.png` | `create_topic.py` : 4 partitions, leader 1 | 2 | ✅ rendu texte |
| `11_producteur.png` | Fin du producteur : 197 664 messages, 500 msg/s, répartition par partition | 2 | ✅ rendu texte |
| `12_check_topic.png` | Offsets par partition + 1 message lu par partition, avec sa clé | 2 | ✅ rendu texte |
| `13_streaming_ui_running.png` | UI master (8080) : `olist-stream-olist.orders.demo` en RUNNING ; UI driver 4040 onglet *Structured Streaming* (débit, durée des batchs) | 2 | ✅ rendu WebKit (+ `13b` liste des requêtes, `13c` statistiques de `events`) |
| `14_reprise_checkpoint.png` | Checkpoint avant arrêt, arrêt, relance, batchs 15-17 qui rattrapent la coupure | 2 | ✅ rendu texte (`docs/preuves/15`) |
| `15_bilan_parquet.png` | `check_output.py` : 0 doublon, quarantaine par raison, label 6,77 % | 2 | ✅ rendu texte |
| `16_eda_retard_mois_distance.png` | Notebook 01 : taux de retard par mois (coupures embargo / validation / test) et selon la distance | 3a | ✅ figure générée par le notebook |
| `17_courbes_validation.png` | Notebook 02 : courbes precision-recall et F2 selon le seuil, 3 meilleurs modèles (validation) | 3b | ✅ figure générée par le notebook |
| `18_derive_temporelle.png` | Notebook 03 : retards réels vs proba prédite par mois ; délai promis vs réel | 3b | ✅ figure générée par le notebook |
| `19_xgboost_job_entrainement.png` | UI driver 4040, job 65 : le `fit` XGBoost = 1 stage de **2/2 tâches** | 3b | ✅ rendu WebKit |
| `19b_xgboost_stage_detail.png` | Stage 135 : 2 tâches de 6-7 s, executor 0 sur `spark-worker-2`, executor 1 sur `spark-worker-1` | 3b | ✅ rendu WebKit |
| `19c_xgboost_executors.png` | Onglet Executors : driver + 2 executors actifs (202 tâches chacun) | 3b | ✅ rendu WebKit (preuve texte : `docs/preuves/19_xgboost_stages.txt`) |
| `20_emr_cluster_step.png` | Cluster EMR `TERMINATED` (« Steps completed »), step `COMPLETED`, configuration 1 + 2 m5.xlarge | 4 | ✅ rendu texte |
| `21_emr_step_stdout.png` | Sortie du driver du step : versions sur les nœuds core, réentraînement, métriques, chemins | 4 | ✅ rendu texte |
| `22_emr_objets_s3.png` | Objets dans S3 : raw/, processed/, application/, results/ (model, metrics, predictions par run_id) | 4 | ✅ rendu texte |
| `24_emr_console_cluster.png` | Console EMR (capture de l'étudiant) : cluster `Terminated`, EMR 7.14.0, Spark 3.5.8, 1 primaire + 2 core, 8 min 22 s, arrêt automatique après le dernier step | 4 | ✅ capture recadrée (onglets retirés), nom, numéro de compte et bucket masqués ; l'original reste hors dépôt (`logs/`) |

Les captures « rendu WebKit » sont les pages des interfaces Spark rendues hors écran par `swift scripts/web_png.swift <url> <png> [largeur] [attente_s]` (WebKit de macOS, aucun navigateur ouvert, aucun téléchargement) : c'est la page réellement servie à l'instant du rendu.
Les captures « rendu texte » ne sont pas des captures d'écran : `macOS` refuse `screencapture` à l'agent. Ce sont les vraies sorties des commandes (`docs/preuves/*.txt`, horodatées), rendues en PNG par `scripts/terminal_png.py`.
Captures Safari recadrées sous la barre d'onglets (pas d'onglets personnels dans le rapport).

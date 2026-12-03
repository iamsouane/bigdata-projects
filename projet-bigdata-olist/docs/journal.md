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

## Captures à faire

| Fichier | Quoi montrer | Étape |
|---|---|---|
| `docs/captures/00_environnement.png` | Terminal : `uname -m`, `docker version`, `docker compose version` | 0 |

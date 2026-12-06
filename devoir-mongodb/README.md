# Devoir maison MongoDB — dataset Olist

Analyse du dataset e-commerce brésilien Olist avec MongoDB (scripts mongosh, sans SQL).
Base : `olist_db`. Testé avec MongoDB 8.0.38 et mongosh, en local sur macOS.

## Contenu

| Dossier | Rôle |
|---|---|
| `scripts/` | Scripts numérotés à exécuter dans l'ordre (`01` en shell, `02` à `08` en mongosh) |
| `resultats/` | Sortie texte de chaque script (extraits cités dans le rapport) |
| `rapport/` | Rapport, une section par partie |
| `data/` | CSV Olist d'origine, **non fournis** (ignorés par git) |

## 1. Prérequis

- MongoDB Community 8.0 démarré sur `localhost:27017`
  (macOS : `brew services start mongodb-community@8.0`), avec `mongosh` et `mongoimport`
  (MongoDB Database Tools).
- Les 9 CSV du dataset « Brazilian E-Commerce Public Dataset by Olist » (Kaggle) copiés dans `data/`.

## 2. Importation (`scripts/01_import.sh`)

```bash
./scripts/01_import.sh            # ou : ./scripts/01_import.sh /chemin/vers/csv
# autre serveur : MONGO_URI="mongodb://hote:27017" ./scripts/01_import.sh
```

Chaque CSV est importé avec `mongoimport` dans une collection de `olist_db` :

| Fichier CSV | Collection | Documents |
|---|---|---|
| `olist_orders_dataset.csv` | `orders` | 99 441 |
| `olist_order_items_dataset.csv` | `order_items` | 112 650 |
| `olist_customers_dataset.csv` | `customers` | 99 441 |
| `olist_products_dataset.csv` | `products` | 32 951 |
| `olist_sellers_dataset.csv` | `sellers` | 3 095 |
| `olist_order_reviews_dataset.csv` | `reviews` | 99 224 |
| `olist_order_payments_dataset.csv` | `payments` | 103 886 |
| `olist_geolocation_dataset.csv` | `geolocation` | 1 000 163 |
| `product_category_name_translation.csv` | `category_translation` | 71 |

Options utilisées :
- `--type csv --headerline` : la première ligne donne les noms des champs, conservés tels quels.
- `--ignoreBlanks` : une cellule vide ne crée pas de champ. Une valeur manquante est donc un **champ
  absent**, et non `""` ni `null`.
- `--drop` : la collection est vidée avant l'import, donc le script est rejouable.
- `product_category_name_translation.csv` commence par un BOM UTF-8 : il est retiré à la volée avec `sed`,
  sinon le premier champ s'appellerait `﻿product_category_name`.

## 3. Conversions de types (`scripts/02_types_conversion.js`)

```bash
mongosh olist_db scripts/02_types_conversion.js
```

`mongoimport` infère les types : les dates restent des chaînes, et certains textes ou codes sont lus
comme des nombres. Le script corrige cela avec `updateMany` et des pipelines de mise à jour. Il est
idempotent : il ne modifie que les valeurs qui ne sont pas encore du bon type.

| Champs | Avant | Après | Méthode |
|---|---|---|---|
| `orders` : `order_purchase_timestamp`, `order_approved_at`, `order_delivered_carrier_date`, `order_delivered_customer_date`, `order_estimated_delivery_date` | string | Date | `$dateFromString`, format `%Y-%m-%d %H:%M:%S` |
| `order_items.shipping_limit_date`, `reviews.review_creation_date`, `reviews.review_answer_timestamp` | string | Date | idem |
| `order_items.price`, `freight_value`, `payments.payment_value` | double (déjà inféré) | double | `$toDouble` (garantie, 0 modification) |
| `order_item_id`, `payment_installments`, `payment_sequential`, `review_score` | int (déjà inféré) | int | `$toInt` (garantie, 0 modification) |
| `reviews.review_comment_title` (316), `review_comment_message` (28), `sellers.seller_city` (1) | nombre (textes du type « 10 ») | string | `$toString` |
| `customer_zip_code_prefix`, `seller_zip_code_prefix`, `geolocation_zip_code_prefix` | int (zéro initial perdu) | string de 5 caractères | `1037` → `"01037"` |

Remarques :
- Les dates sont stockées sans décalage horaire : l'heure brésilienne d'origine est lue comme de l'UTC,
  ce qui conserve le jour et le mois d'origine pour les regroupements.
- Les dates vides restent des champs absents. Par exemple, 2 965 commandes n'ont pas de date de livraison
  client, dont 8 ont pourtant le statut `delivered`. Le traitement de ces cas est expliqué dans le rapport
  (Parties 1 et 4).

## 4. Ordre d'exécution complet

```bash
./scripts/01_import.sh                                   # import
mongosh olist_db scripts/02_types_conversion.js          # P1 : conversions de types
mongosh olist_db scripts/03_relations.js                 # P1 : clés, orphelins, cardinalités, index
mongosh olist_db scripts/04_modelisation.js              # P2 : document commande enrichi (aucune écriture)
mongosh olist_db scripts/05_analyses_commerciales.js     # P3 : analyses commerciales (~45 s)
mongosh olist_db scripts/06_livraison_satisfaction.js    # P4 : délais et satisfaction
mongosh olist_db scripts/07_resultats_materialises.js    # P5 : crée seller_monthly_stats ($merge)
mongosh olist_db scripts/08_index_performances.js        # P6 : explain() avant/après index
```

Pour régénérer les sorties : `mongosh --quiet olist_db scripts/0N_….js > resultats/0N_….txt`.
Tous les scripts sont rejouables. Le script `08` supprime au début les index qu'il crée, pour repartir à
chaque fois d'une mesure « sans index » sur `customer_id`.

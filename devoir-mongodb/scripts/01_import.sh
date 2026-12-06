#!/usr/bin/env bash
# Partie 1 — Importation brute des CSV Olist dans olist_db (une collection par fichier).
# Usage : ./scripts/01_import.sh [dossier_csv]   (par défaut : ./data)
# Options mongoimport :
#   --headerline   : la 1re ligne du CSV fournit les noms de champs (noms d'origine conservés)
#   --ignoreBlanks : un champ vide n'est pas créé (champ absent plutôt que "")
#   --drop         : la collection est vidée avant import (script rejouable)
set -euo pipefail

DATA_DIR="${1:-$(dirname "$0")/../data}"
URI="${MONGO_URI:-mongodb://localhost:27017}"
DB="olist_db"

import() {  # $1 = fichier CSV, $2 = collection
  echo ">> $1 -> $DB.$2"
  mongoimport --uri "$URI" --db "$DB" --collection "$2" \
    --type csv --headerline --ignoreBlanks --drop \
    --file "$DATA_DIR/$1"
}

import olist_orders_dataset.csv               orders
import olist_order_items_dataset.csv          order_items
import olist_customers_dataset.csv            customers
import olist_products_dataset.csv             products
import olist_sellers_dataset.csv              sellers
import olist_order_reviews_dataset.csv        reviews
import olist_order_payments_dataset.csv       payments
import olist_geolocation_dataset.csv          geolocation

# Ce fichier commence par un BOM UTF-8 (octets EF BB BF) : on le retire à la volée
# pour que le premier champ s'appelle bien "product_category_name".
echo ">> product_category_name_translation.csv -> $DB.category_translation (BOM retiré)"
sed '1s/^\xEF\xBB\xBF//' "$DATA_DIR/product_category_name_translation.csv" |
  mongoimport --uri "$URI" --db "$DB" --collection category_translation \
    --type csv --headerline --ignoreBlanks --drop

echo ">> Import terminé"

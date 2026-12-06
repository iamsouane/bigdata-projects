#!/usr/bin/env bash
# Place les 9 CSV Olist dans data/raw/olist/ (dossier ignoré par git : le dataset n'est jamais commité).
# Sources essayées dans l'ordre :
#   1) déjà présents           -> simple contrôle
#   2) zip déposé à la main    -> data/olist.zip, data/data.zip ou ../data.zip (racine du dépôt)
#   3) API Kaggle              -> secrets Codespaces KAGGLE_USERNAME et KAGGLE_KEY (variables d'environnement)
set -euo pipefail
cd "$(dirname "$0")/.."

DEST=data/raw/olist
mkdir -p "$DEST"

# Tailles en octets relevées à l'étape 0 sur le zip d'origine (contrôle d'intégrité)
declare -A TAILLES=(
  [olist_customers_dataset.csv]=9033957
  [olist_geolocation_dataset.csv]=61273883
  [olist_order_items_dataset.csv]=15438671
  [olist_order_payments_dataset.csv]=5777138
  [olist_order_reviews_dataset.csv]=14451670
  [olist_orders_dataset.csv]=17654914
  [olist_products_dataset.csv]=2379446
  [olist_sellers_dataset.csv]=174703
  [product_category_name_translation.csv]=2613
)

verifier() {
  local ok=0
  for f in "${!TAILLES[@]}"; do
    if [[ ! -f "$DEST/$f" ]]; then echo "  MANQUANT  $f"; ok=1
    elif [[ $(stat -c %s "$DEST/$f") != "${TAILLES[$f]}" ]]; then
      echo "  TAILLE DIFFÉRENTE  $f ($(stat -c %s "$DEST/$f") au lieu de ${TAILLES[$f]}) : autre version du dataset ?"
    else echo "  ok  $f"; fi
  done
  return $ok
}

nb=$(find "$DEST" -maxdepth 1 -name '*.csv' | wc -l)
if [[ $nb -ge 9 ]]; then
  echo "Dataset déjà présent dans $DEST :"; verifier; exit 0
fi

ZIP=""
for z in data/olist.zip data/data.zip ../data.zip; do
  [[ -f "$z" ]] && ZIP="$z" && break
done

if [[ -z "$ZIP" ]]; then
  if [[ -n "${KAGGLE_USERNAME:-}" && -n "${KAGGLE_KEY:-}" ]]; then
    echo "Téléchargement depuis Kaggle (olistbr/brazilian-ecommerce)..."
    # Les identifiants passent par stdin (-K -) : ils n'apparaissent ni dans la ligne de commande (ps) ni sur disque
    printf 'user = "%s:%s"\n' "$KAGGLE_USERNAME" "$KAGGLE_KEY" | \
      curl -fL --retry 3 -K - -o data/olist.zip \
        https://www.kaggle.com/api/v1/datasets/download/olistbr/brazilian-ecommerce
    ZIP=data/olist.zip
  else
    cat <<'EOF'
Dataset absent. Deux possibilités :
  a) Ajouter les secrets Codespaces KAGGLE_USERNAME et KAGGLE_KEY, puis relancer : bash scripts/get_data.sh
  b) Déposer le zip (glisser-déposer dans l'explorateur VS Code) en data/olist.zip, puis relancer.
EOF
    exit 0   # ne bloque pas la création du Codespace
  fi
fi

command -v unzip >/dev/null || sudo apt-get install -y -qq unzip
# -j : on aplatit l'arborescence du zip (certains contiennent un dossier data/)
unzip -oqj "$ZIP" '*.csv' -d "$DEST"
echo "Dataset extrait de $ZIP vers $DEST :"
verifier

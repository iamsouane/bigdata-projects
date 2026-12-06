#!/usr/bin/env bash
# Prépare data/s3_staging/, copie exacte de ce qui sera déposé dans s3://<bucket>/ (étape 4).
#   raw/         événements compactés (compact_raw.py, exécuté sur le cluster Docker)
#   processed/   train, validation, test, scoring (sortie du notebook 01)
#   application/ train_and_score.py, ml.zip (module partagé), config_retenue.json, bootstrap éventuel
# Aucun identifiant AWS ici : l'envoi se fait ensuite avec « aws s3 sync » (profil de la CLI).
set -euo pipefail
cd "$(dirname "$0")/.."
S=data/s3_staging
rm -rf "$S/application" "$S/processed"
mkdir -p "$S/application" "$S/processed"
cp emr/train_and_score.py emr/config_retenue.json "$S/application/"
(zip -qr "$S/application/ml.zip" ml -x '*/__pycache__/*')           # importé via --py-files
for d in train validation test scoring; do
  rsync -a --exclude '.*' --exclude '_SUCCESS' "data/processed/$d" "$S/processed/"
done
cp data/processed/metadata.json "$S/processed/"
if [[ "${1:-}" == "--raw" ]]; then
  docker compose exec -T -w /opt/workspace jupyter spark-submit emr/compact_raw.py data/lake "$S/raw"
  find "$S/raw" -name '.*crc' -delete; find "$S/raw" -name '_SUCCESS' -delete
fi
find "$S" -name '.*crc' -delete; find "$S" -name '_SUCCESS' -delete
du -sh "$S"/* ; find "$S" -type f | wc -l | xargs echo "fichiers :"

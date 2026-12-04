#!/usr/bin/env bash
# Démarre le cluster local.
#   ./scripts/start.sh ml         -> master + 2 workers + jupyter (Kafka arrêté)   [par défaut]
#   ./scripts/start.sh streaming  -> idem + kafka (profil Compose « streaming »)
#   ./scripts/start.sh <mode> --build   -> reconstruit les images avant de démarrer
set -euo pipefail
cd "$(dirname "$0")/.."            # racine du projet, où se trouve docker-compose.yml

MODE="${1:-ml}"
BUILD=""
[[ "${2:-}" == "--build" ]] && BUILD="--build"

# Jeton Jupyter : généré une seule fois dans .env (fichier ignoré par git), jamais écrit en dur dans le dépôt
if [[ ! -f .env ]] || ! grep -q '^JUPYTER_TOKEN=' .env; then
  echo "JUPYTER_TOKEN=$(openssl rand -hex 16)" >> .env
  echo "Jeton Jupyter généré dans .env"
fi

# Chemin du site-packages du venv du Mac : on y prend pyspark (Spark complet) au build de l'image.
# Modifiable dans .env si le venv est ailleurs.
if ! grep -q '^PYSPARK_SITE=' .env; then
  echo "PYSPARK_SITE=$HOME/Developer/.venvs/bigdata/lib/python3.12/site-packages" >> .env
fi
SITE=$(grep '^PYSPARK_SITE=' .env | cut -d= -f2-)
[[ -d "$SITE/pyspark" ]] || { echo "pyspark introuvable dans $SITE (corriger PYSPARK_SITE dans .env)" >&2; exit 1; }
# Jars du connecteur Kafka : téléchargés une seule fois (rien ne se passe s'ils sont déjà là)
ls docker/jars/spark-sql-kafka-*.jar >/dev/null 2>&1 || ./scripts/get_jars.sh

case "$MODE" in
  ml)
    # Mode ML : Kafka n'est pas lancé (il libère environ 384 Mo pour l'entraînement)
    # Si Kafka tournait (mode streaming précédent), on l'arrête pour libérer sa mémoire. Son volume est conservé.
    docker compose --profile streaming stop kafka >/dev/null 2>&1 || true
    docker compose up -d $BUILD --wait spark-master spark-worker-1 spark-worker-2 jupyter
    ;;
  streaming)
    # Mode streaming : Kafka démarre en plus (profil Compose « streaming »)
    docker compose --profile streaming up -d $BUILD --wait
    ;;
  *)
    echo "Usage : $0 [ml|streaming] [--build]" >&2; exit 1 ;;
esac

TOKEN=$(grep '^JUPYTER_TOKEN=' .env | cut -d= -f2)
cat <<EOF

Cluster démarré en mode « $MODE » :
  Spark Master UI : http://localhost:8080
  Worker 1 / 2    : http://localhost:8081  /  http://localhost:8082
  JupyterLab      : http://localhost:8888/lab?token=$TOKEN
  Driver UI       : http://localhost:4040   (quand une SparkSession est active)
EOF
[[ "$MODE" == "streaming" ]] && echo "  Kafka (depuis le Mac) : localhost:9094   |   (depuis les conteneurs) : kafka:9092"
docker compose --profile streaming ps

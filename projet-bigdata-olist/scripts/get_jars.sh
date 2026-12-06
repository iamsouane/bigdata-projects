#!/usr/bin/env bash
# Télécharge une seule fois les jars du connecteur Kafka pour Spark 4.3.0 (Scala 2.13)
# dans docker/jars/. Ils servent à la fois :
#   - à l'image Docker (COPY au build, donc aucun téléchargement pendant le build) ;
#   - au Spark du Mac (option de secours B) via --jars / spark.jars.
# Chaque jar est vérifié par son empreinte SHA-1 publiée sur Maven Central.
set -euo pipefail

DEST="$(cd "$(dirname "$0")/.." && pwd)/docker/jars"
M2=https://repo1.maven.org/maven2
mkdir -p "$DEST"

# chemin Maven (groupe/artefact/version) ; les autres dépendances sont déjà dans pyspark/jars
JARS=(
  "org/apache/spark/spark-sql-kafka-0-10_2.13/4.3.0"
  "org/apache/spark/spark-token-provider-kafka-0-10_2.13/4.3.0"
  "org/apache/kafka/kafka-clients/3.9.2"
  "org/apache/commons/commons-pool2/2.13.1"
)

for p in "${JARS[@]}"; do
  art=$(basename "$(dirname "$p")"); ver=$(basename "$p")
  f="$art-$ver.jar"; url="$M2/$p/$f"
  attendu=$(curl -fsS --retry 5 "$url.sha1" | cut -c1-40)
  if [[ -f "$DEST/$f" ]] && [[ "$(shasum -a 1 "$DEST/$f" | cut -c1-40)" == "$attendu" ]]; then
    echo "déjà présent : $f"; continue
  fi
  # -C - : reprend un téléchargement interrompu (utile en connexion lente)
  curl -fSL --retry 10 --retry-all-errors -C - -o "$DEST/$f" "$url"
  obtenu=$(shasum -a 1 "$DEST/$f" | cut -c1-40)
  [[ "$obtenu" == "$attendu" ]] || { echo "SHA-1 invalide pour $f" >&2; rm -f "$DEST/$f"; exit 1; }
  echo "ok : $f"
done

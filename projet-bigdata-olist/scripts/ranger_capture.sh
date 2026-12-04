#!/usr/bin/env bash
# Range la dernière capture d'écran du Bureau dans docs/captures/ sous le nom voulu.
#   ./scripts/ranger_capture.sh 02_spark_master_ui_workers
# Raccourcis macOS pour capturer : Cmd+Maj+4 (une zone) ou Cmd+Maj+5 (fenêtre / écran).
# La capture arrive sur le Bureau ; ce script la déplace (elle n'est plus sur le Bureau ensuite).
set -euo pipefail
[[ $# -eq 1 ]] || { echo "Usage : $0 <nom_sans_extension>" >&2; exit 1; }
DEST="$(cd "$(dirname "$0")/.." && pwd)/docs/captures"
SRC=$(ls -t "$HOME"/Desktop/*.png 2>/dev/null | head -1 || true)
[[ -n "$SRC" ]] || { echo "Aucune capture .png sur le Bureau" >&2; exit 1; }
mkdir -p "$DEST"
mv "$SRC" "$DEST/$1.png"
echo "Rangée : $DEST/$1.png (source : $(basename "$SRC"))"

#!/usr/bin/env bash
# Génère rapport/rapport_devoir_mongodb_olist.pdf à partir de rapport/partie*.md
# Outils : python3 (stdlib) + swift (WebKit/PDFKit de macOS), aucune installation.
set -euo pipefail
cd "$(dirname "$0")/.."
python3 build/md2html.py build/rapport.html partie[1-6]_*.md
swift build/html2pdf.swift build/rapport.html rapport_devoir_mongodb_olist.pdf 2>&1 | grep -v CFURL
swift build/numeroter.swift rapport_devoir_mongodb_olist.pdf 2>&1 | grep -v CFURL

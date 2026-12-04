"""Convertit un fichier Markdown en HTML autonome, prêt à imprimer en PDF (rapport).
Exécuté dans le conteneur Jupyter (mistune y est installé avec nbconvert) :
    python scripts/md_html.py docs/rapport.md docs/rapport.html
"""
import sys
import mistune

src, dst = sys.argv[1], sys.argv[2]
md = mistune.create_markdown(plugins=["table", "strikethrough"], escape=False)
body = md(open(src, encoding="utf-8").read())
css = """
@page { size: A4; margin: 16mm 14mm; }
body { font-family: -apple-system, Helvetica, Arial, sans-serif; font-size: 10.5pt; line-height: 1.42; color: #222; }
h1 { font-size: 18pt; border-bottom: 2px solid #4C72B0; padding-bottom: 4px; }
h2 { font-size: 14pt; color: #2b4f81; border-bottom: 1px solid #ccc; margin-top: 22px; }
h3 { font-size: 11.5pt; }
table { border-collapse: collapse; margin: 8px 0; font-size: 9pt; page-break-inside: avoid; }
th, td { border: 1px solid #bbb; padding: 3px 6px; vertical-align: top; }
th { background: #eef2f7; }
code { font-family: Menlo, monospace; font-size: 8.6pt; background: #f4f4f4; padding: 0 2px; }
pre { background: #f6f8fa; border: 1px solid #ddd; padding: 6px; font-size: 7.8pt; white-space: pre-wrap; page-break-inside: avoid; }
pre code { background: none; }
img { max-width: 100%; display: block; margin: 6px auto; page-break-inside: avoid; border: 1px solid #ddd; }
blockquote { color: #555; border-left: 3px solid #ccc; margin-left: 0; padding-left: 10px; }
"""
html = f'<!doctype html><html lang="fr"><head><meta charset="utf-8"><title>Rapport Olist</title><style>{css}</style></head><body>{body}</body></html>'
open(dst, "w", encoding="utf-8").write(html)
print("HTML :", dst)

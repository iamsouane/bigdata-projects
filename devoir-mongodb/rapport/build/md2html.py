#!/usr/bin/env python3
"""Assemble les sections Markdown du rapport en un seul HTML imprimable (stdlib uniquement).

Sous-ensemble Markdown pris en charge (celui utilisé dans rapport/*.md) : titres #/##/###,
paragraphes, listes à puces et numérotées (lignes de continuation indentées), tableaux avec
alignement, blocs de code ```, et en ligne : **gras**, *italique*, `code`.
Usage : python3 md2html.py sortie.html partie1.md partie2.md ...
"""
import html
import re
import sys

CSS = """
@page { size: A4; margin: 18mm 16mm 18mm 16mm; }
body { font-family: -apple-system, "Helvetica Neue", Helvetica, Arial, sans-serif;
       font-size: 10pt; line-height: 1.42; color: #1a1a1a; }
h1 { font-size: 18pt; color: #13505b; border-bottom: 2px solid #13505b; padding-bottom: 4px;
     margin: 0 0 10px 0; page-break-before: always; }
h2 { font-size: 13pt; color: #13505b; margin: 18px 0 6px 0; page-break-after: avoid; }
h3 { font-size: 11pt; margin: 14px 0 4px 0; page-break-after: avoid; }
p, li { text-align: left; }
p { margin: 5px 0; }
ul, ol { margin: 4px 0 6px 0; padding-left: 22px; }
li { margin: 2px 0; }
code { font-family: Menlo, Monaco, monospace; font-size: 8.6pt; background: #f1f3f4;
       padding: 0 3px; border-radius: 3px; }
pre { background: #f6f8fa; border: 1px solid #dde1e4; border-radius: 4px; padding: 7px 9px;
      font-size: 8pt; line-height: 1.35; white-space: pre-wrap; word-break: break-word;
      page-break-inside: avoid; }
pre code { background: none; padding: 0; font-size: inherit; }
table { border-collapse: collapse; margin: 7px 0; font-size: 8.8pt; page-break-inside: avoid; }
th, td { border: 1px solid #c9d0d4; padding: 3px 7px; vertical-align: top; }
th { background: #e8f0f2; }
tr:nth-child(even) td { background: #fafbfc; }
.titre { page-break-after: always; text-align: center; padding-top: 70mm; }
.titre h1 { page-break-before: avoid; border: none; font-size: 24pt; }
.titre p { text-align: center; font-size: 12pt; margin: 8px 0; }
.toc { page-break-after: always; }
.toc h2 { font-size: 16pt; }
.toc li { font-size: 11pt; margin: 6px 0; }
"""


def inline(text):
    """Échappe le HTML puis applique code, gras et italique (le code est protégé)."""
    codes = []

    def proteger(m):
        codes.append("<code>" + html.escape(m.group(1)) + "</code>")
        return f"\x00{len(codes) - 1}\x00"

    p = re.sub(r"`([^`]+)`", proteger, text)          # le code peut être à l'intérieur du gras
    p = html.escape(p, quote=False)
    p = re.sub(r"\*\*(.+?)\*\*", r"<strong>\1</strong>", p)
    p = re.sub(r"(?<![\w*])\*(?!\s)(.+?)(?<!\s)\*(?![\w*])", r"<em>\1</em>", p)
    return re.sub(r"\x00(\d+)\x00", lambda m: codes[int(m.group(1))], p)


def split_row(line):
    line = line.strip()
    if line.startswith("|"):
        line = line[1:]
    if line.endswith("|"):
        line = line[:-1]
    # découpe sur | hors des `code`
    cells, cur, in_code = [], "", False
    for ch in line:
        if ch == "`":
            in_code = not in_code
        if ch == "|" and not in_code:
            cells.append(cur.strip()); cur = ""
        else:
            cur += ch
    cells.append(cur.strip())
    return cells


def convert(md):
    lines = md.split("\n")
    out, i, n = [], 0, len(lines)
    while i < n:
        line = lines[i]
        s = line.strip()
        if not s:
            i += 1
            continue
        # bloc de code
        if s.startswith("```"):
            i += 1
            buf = []
            while i < n and not lines[i].strip().startswith("```"):
                buf.append(lines[i]); i += 1
            i += 1
            out.append("<pre><code>" + html.escape("\n".join(buf)) + "</code></pre>")
            continue
        # titre
        m = re.match(r"^(#{1,6})\s+(.*)$", s)
        if m:
            lvl = len(m.group(1))
            out.append(f"<h{lvl}>{inline(m.group(2))}</h{lvl}>")
            i += 1
            continue
        # tableau
        if s.startswith("|") and i + 1 < n and re.match(r"^\|?\s*:?-+:?\s*(\|\s*:?-+:?\s*)*\|?$", lines[i + 1].strip()):
            head = split_row(s)
            aligns = []
            for c in split_row(lines[i + 1]):
                aligns.append("right" if c.endswith(":") and not c.startswith(":")
                              else "center" if c.startswith(":") and c.endswith(":") else "left")
            i += 2
            rows = []
            while i < n and lines[i].strip().startswith("|"):
                rows.append(split_row(lines[i])); i += 1
            t = ["<table><thead><tr>"]
            t += [f'<th style="text-align:{aligns[k] if k < len(aligns) else "left"}">{inline(c)}</th>'
                  for k, c in enumerate(head)]
            t.append("</tr></thead><tbody>")
            for r in rows:
                t.append("<tr>" + "".join(
                    f'<td style="text-align:{aligns[k] if k < len(aligns) else "left"}">{inline(c)}</td>'
                    for k, c in enumerate(r)) + "</tr>")
            t.append("</tbody></table>")
            out.append("".join(t))
            continue
        # liste (puces ou numérotée) ; les lignes indentées prolongent l'élément courant
        m = re.match(r"^(\s*)([-*]|\d+\.)\s+(.*)$", line)
        if m:
            ordered = m.group(2)[0].isdigit()
            base = len(m.group(1))
            tag = "ol" if ordered else "ul"
            start = int(m.group(2)[:-1]) if ordered else 1
            items = []
            while i < n:
                l = lines[i]
                mm = re.match(r"^(\s*)([-*]|\d+\.)\s+(.*)$", l)
                if mm and len(mm.group(1)) == base:
                    items.append([mm.group(3)]); i += 1
                elif l.strip() and (len(l) - len(l.lstrip())) > base and items:
                    items[-1].append(l.strip()); i += 1
                else:
                    break
            attr = f' start="{start}"' if ordered and start != 1 else ""
            out.append(f"<{tag}{attr}>" + "".join(
                "<li>" + inline(" ".join(it)) + "</li>" for it in items) + f"</{tag}>")
            continue
        # paragraphe
        buf = []
        while i < n and lines[i].strip() and not re.match(r"^(#{1,6}\s|```|\||\s*([-*]|\d+\.)\s)", lines[i].strip()):
            buf.append(lines[i].strip()); i += 1
        out.append("<p>" + inline(" ".join(buf)) + "</p>")
    return "\n".join(out)


def main():
    sortie, fichiers = sys.argv[1], sys.argv[2:]
    titres, corps = [], []
    for f in fichiers:
        md = open(f, encoding="utf-8").read()
        m = re.search(r"^#\s+(.*)$", md, re.M)
        titres.append(m.group(1) if m else f)
        corps.append(convert(md))
    page_titre = """<div class="titre">
<h1>Devoir maison MongoDB<br>Analyse du dataset Olist</h1>
<p>Master 2 — Big Data · UADB</p>
<p>Enseignant : Dr Diadié Sow</p>
<p>Étudiant : Serigne Ismaila SOUANE</p>
<p>Décembre 2026</p>
</div>"""
    toc = ('<div class="toc"><h2>Sommaire</h2><ol>'
           + "".join(f"<li>{inline(t)}</li>" for t in titres)
           + "</ol><p>Les scripts mongosh (<code>scripts/</code>), leurs sorties complètes "
             "(<code>resultats/</code>) et le README (import et conversions) accompagnent ce rapport. "
             "Environnement : MongoDB 8.0.38 local, base <code>olist_db</code>.</p></div>")
    doc = (f'<!DOCTYPE html><html lang="fr"><head><meta charset="utf-8">'
           f"<title>Devoir MongoDB Olist</title><style>{CSS}</style></head><body>"
           + page_titre + toc + "\n".join(corps) + "</body></html>")
    open(sortie, "w", encoding="utf-8").write(doc)


if __name__ == "__main__":
    main()

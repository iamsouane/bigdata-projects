"""Transforme la sortie texte d'une commande (docs/preuves/*.txt) en image façon terminal.

Ce n'est pas une capture d'écran : c'est la vraie sortie de la commande, enregistrée
au moment indiqué dans la 1re ligne, puis rendue en PNG pour le rapport.
Usage (dans le conteneur Jupyter, qui a matplotlib) :
    python3 scripts/terminal_png.py docs/preuves/01_compose_ps.txt docs/captures/01_compose_ps.png
"""
import sys
import matplotlib
matplotlib.use("Agg")                      # pas d'écran : rendu direct dans un fichier
import matplotlib.pyplot as plt

src, dst = sys.argv[1], sys.argv[2]
lignes = open(src, encoding="utf-8").read().rstrip("\n").splitlines()
largeur = max(len(l) for l in lignes)

# Taille de la figure proportionnelle au texte (police monospace de 11 pt)
fig = plt.figure(figsize=(max(6, 0.4 + largeur * 0.1), 0.6 + len(lignes) * 0.24), dpi=150)
fig.patch.set_facecolor("#1e1e1e")
for i, l in enumerate(lignes):
    # 1re ligne (« # commande (date) ») en vert, comme une invite de commande ; le reste en gris clair
    couleur = "#6a9955" if l.startswith("#") else "#d4d4d4"
    fig.text(0.015, 1 - (i + 1) / (len(lignes) + 1), l, family="monospace", size=11, color=couleur, va="center")
fig.savefig(dst, facecolor=fig.get_facecolor())
print("image :", dst)

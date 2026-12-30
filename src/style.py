import matplotlib.pyplot as plt
BLEU, ORANGE, VERT = "#257de0", "#f47230", "#00b894"
GRIS = "#c9c9c9"
plt.rcParams.update({"figure.dpi": 110, "savefig.dpi": 200, "savefig.bbox": "tight", "font.size": 10,
    "axes.spines.top": False, "axes.spines.right": False, "axes.edgecolor": "#c9c9c9", "axes.titleweight": "bold",
    "axes.titlelocation": "left", "text.color": "#191919", "axes.labelcolor": "#666666",
    "xtick.color": "#666666", "ytick.color": "#191919", "axes.axisbelow": True, "legend.frameon": False})
def barres(ax, noms, vals, fmt="{:.3f}", couleur=BLEU, xlim=None):
    y = range(len(noms)); b = ax.barh(y, vals, height=.6, color=couleur)
    ax.set_yticks(y, noms); ax.invert_yaxis(); ax.tick_params(length=0); ax.set_xticks([]); ax.spines["bottom"].set_visible(False)
    ax.bar_label(b, [fmt.format(v) for v in vals], padding=4, color="#191919")
    if xlim: ax.set_xlim(*xlim)


def pct(v):
    """Arrondi qui ne cache pas les rares erreurs."""
    return "<1%" if 0 < v < .005 else ">99%" if .995 <= v < 1 else f"{v:.0%}"


def matrice(ax, cm, noms, titre, taille=9, y=True):
    """Matrice de confusion en pourcentage de chaque famille reelle (chaque ligne fait 100 %)."""
    n = range(len(noms)); ax.imshow(cm, cmap="Blues", vmin=0, vmax=1.2); ax.tick_params(length=0); ax.grid(False)
    ax.set_xticks(n, noms, rotation=40, ha="right"); ax.set_yticks(n, noms if y else [""] * len(noms)); ax.set_title(titre)
    for i in n:
        for j in n: ax.text(j, i, pct(cm[i][j]), ha="center", va="center", fontsize=taille, color="white" if cm[i][j] > .6 else "#191919")

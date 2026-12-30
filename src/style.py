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

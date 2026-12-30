"""Trace reports/benchmark.jsonl."""
import json
from style import *; from common import RAPPORTS
L = [json.loads(l) for l in open(RAPPORTS / "benchmark.jsonl")]; fig, ax = plt.subplots(figsize=(7, 3.6))
for pref, col, nom in [("pandas", BLEU, "pandas"), ("spark 4", ORANGE, "Spark, 2 workers")]:
    p = [(r["lignes_M"], r["secondes"]) for r in L if r["moteur"].startswith(pref) and r["secondes"]]
    ax.plot(*zip(*p), color=col, lw=2, marker="o", ms=7); ax.annotate(nom, p[-1], (8, 0), textcoords="offset points", va="center", color="#191919")
ax.annotate("pandas s'arrête à 13,8 M de lignes\n(mémoire insuffisante, limite 6 Go)", (6.9, 30.3), (3.2, 44), arrowprops={"arrowstyle": "-", "color": "#9c9c9c"}, color="#191919", fontsize=9)
ax.set(xlim=(0, 34), ylim=(0, 52), xlabel="millions de lignes lues", ylabel="secondes"); ax.grid(axis="y", color="#efefef")
ax.set_title("Temps de traitement selon le volume"); fig.savefig(RAPPORTS / "figures/benchmark.png")

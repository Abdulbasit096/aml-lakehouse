"""Draw the report figures from the saved results. Run: uv run python docs/report/figures.py"""
import glob
import json
from pathlib import Path

import matplotlib

matplotlib.use("Agg")
import matplotlib.pyplot as plt
import numpy as np
import pyarrow.dataset as ds
from PIL import Image, ImageOps

HERE, ROOT = Path(__file__).parent, Path(__file__).parents[2]
BLUE, ORANGE, AQUA, INK, MUTED = "#222222", "#bdbdbd", "#ffffff", "#000000", "#000000"
plt.rcParams.update({"font.family": "Times New Roman", "font.size": 11.5, "axes.spines.top": False, "axes.spines.right": False,
                     "axes.edgecolor": "#000000", "hatch.linewidth": 0.6, "xtick.color": MUTED, "ytick.color": MUTED, "axes.labelcolor": MUTED,
                     "text.color": INK, "axes.titlesize": 12.5, "axes.titleweight": "bold", "axes.titlelocation": "left"})
R = {s: json.loads((ROOT / "docs" / f"results_{s}.json").read_text())["models"] for s in ("amlworld_hi_small", "samld")}
NAMES = {"amlworld_hi_small": "HI-Small", "samld": "SAML-D"}


def mean_sd(source, model, key):
    v = [r[key] for r in R[source][model]["runs"]]
    return np.mean(v), np.std(v, ddof=1) if len(v) > 1 else 0


def comparison():
    fig, axes = plt.subplots(1, 2, figsize=(7.4, 3.1), sharey=True)
    models = [("rules", "Fixed rules", AQUA), ("xgb_transaction", "Transaction features", ORANGE), ("xgb_graph", "Transaction and graph features", BLUE)]
    for ax, (key, title) in zip(axes, [("f1", "F1"), ("p_at_100", "Precision at 100 alerts per day")]):
        for i, (m, label, color) in enumerate(models):
            for x, s in enumerate(R):
                mean, sd = mean_sd(s, m, key)
                ax.bar(x + (i - 1) * 0.27, mean, 0.25, color=color, edgecolor="black", lw=0.7, hatch="///" if color == ORANGE else None, label=label if x == 0 else None)
                ax.text(x + (i - 1) * 0.27, mean + 0.02, f"{mean:.3f}", ha="center", fontsize=10)
        if key == "p_at_100":
            ceiling = R["samld"]["rules"]["runs"][0]["ceiling_at_100"]
            ax.plot([0.58, 1.42], [ceiling] * 2, color=INK, lw=1, ls="--")
            ax.text(1, ceiling + 0.085, f"highest possible {ceiling:.3f}", ha="center", fontsize=10, color=MUTED)
        ax.set_xticks(range(2), NAMES.values(), color=INK)
        ax.set_title(title)
        ax.set_ylim(0, 1.08)
        ax.tick_params(length=0)
        ax.grid(axis="y", color="#dddddd")
        ax.set_axisbelow(True)
    fig.legend(*axes[0].get_legend_handles_labels(), loc="lower center", ncol=3, frameon=False)
    fig.tight_layout(rect=(0, 0.08, 1, 1))
    fig.savefig(HERE / "comparison.png", dpi=200)


def daily():
    files = sorted(glob.glob(str(ROOT / "data/delta/gold/features/source=amlworld_hi_small/day=*/*.parquet")))
    d = ds.dataset(files).to_table(columns=["t", "label"]).to_pandas()
    g = d.groupby(d.t // 86400).label.agg(["size", "mean"])
    x = np.arange(1, len(g) + 1)
    fig, axes = plt.subplots(1, 2, figsize=(7.4, 2.5))
    for ax, v, title in [(axes[0], g["size"] / 1000, "Payments per day (thousands)"), (axes[1], g["mean"] * 100, "Illicit share per day (%)")]:
        ax.bar(x, v, 0.8, color=[BLUE if i <= 10 else ORANGE for i in x], edgecolor="black", lw=0.6, hatch=["" if i <= 10 else "///" for i in x])
        ax.set_title(title)
        ax.set_xlabel("September 2022")
        ax.set_xticks([1, 5, 10, 14, 18])
        ax.tick_params(length=0)
        ax.grid(axis="y", color="#dddddd")
        ax.set_axisbelow(True)
    axes[0].text(14.8, 130, "Sept 11 to 18:\n1,108 payments\nin total", ha="center", fontsize=10, color=MUTED)
    fig.tight_layout()
    fig.savefig(HERE / "tail.png", dpi=200)


comparison()
daily()
shot = Image.open(ROOT / "docs/images/dashboard.jpg").convert("L")
w, h = shot.size
shot = shot.crop((int(w * 0.187), int(h * 0.03), w, int(h * 0.455)))  # the charts only
# Dark theme to black on white, for printing.
ImageOps.autocontrast(ImageOps.invert(shot), cutoff=(1, 30)).save(HERE / "dashboard.jpg", quality=95)

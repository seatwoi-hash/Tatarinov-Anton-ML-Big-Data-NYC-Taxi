import csv
from pathlib import Path
import matplotlib
matplotlib.use("Agg")
import matplotlib.pyplot as plt
from matplotlib.ticker import MultipleLocator

out = Path("artifacts/pilot")
with (out / "zones.csv").open() as f:
    zone = next(csv.DictReader(f))
with (out / "predictions.csv").open() as f:
    rows = [r for r in csv.DictReader(f) if r["zone"] == zone["zone"]]
assert len(rows) == 168 and rows[0]["hour"] == "2024-01-25 00:00:00"
fig, ax = plt.subplots(figsize=(12, 4.8))
for key, label, color, style in [
    ("lag168", "Неделей ранее", "#b96b16", "--"),
    ("y", "Факт", "#162a42", "-"),
    ("lr", "Линейная регрессия", "#00887f", "-")]:
    ax.plot([float(r[key]) for r in rows], style, color=color, label=label, lw=1.8)
ax.set_title(f"{zone['name']}   /   Посадки по часам, с 25 по 31 января 2024 года", loc="left", fontsize=17, pad=40)
ax.legend(ncol=3, loc="lower left", bbox_to_anchor=(0, 1), frameon=False, borderaxespad=0)
ax.set_xticks(range(0, 168, 24), [f"{i} янв" for i in range(25, 32)])
ax.set(xlim=(0, 167), ylim=(0, None), ylabel="Поездок за час", xlabel="Местное время Нью-Йорка")
ax.xaxis.set_minor_locator(MultipleLocator(6))
ax.spines[:].set_visible(False)
ax.grid(alpha=.22)
fig.tight_layout()
fig.savefig(out / "forecast.png", dpi=145)

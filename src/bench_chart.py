"""Показывает на графике медиану, минимум и максимум времени по трём запускам."""
import csv
from pathlib import Path
import matplotlib
matplotlib.use("Agg")
import matplotlib.pyplot as plt

out = Path("artifacts/benchmark")
with (out / "summary.csv").open() as f:
    data = {(r["variant"], r["threads"]): [float(r[k]) for k in ("median_s", "min_s", "max_s")]
            for r in csv.DictReader(f)}

fig, axes = plt.subplots(1, 2, figsize=(12, 5.2), layout="constrained",
                         gridspec_kw={"width_ratios": [1.35, 1]})
fig.suptitle("Время запроса Spark на одном MacBook", fontsize=18)
variants = [
    [("ORC · ZSTD · 1 поток", "orc_zstd", "1"), ("ORC · ZSTD · 2 потока", "orc_zstd", "2"),
     ("ORC · ZSTD · 4 потока", "orc_zstd", "4"), ("Parquet · ZSTD · 4 потока", "parquet_zstd", "4"),
     ("ORC · без сжатия · 4 потока", "orc_none", "4"), ("Кеш · 4 потока", "cached", "4")],
    [("Все месяцы", "scan_dec", "4"), ("Только декабрь", "prune_dec", "4")]]
for ax, rows, title in zip(axes, variants, ["Весь год, 41 млн поездок", "Запрос за декабрь, 4 потока"]):
    high = max(data[n,t][2] for _,n,t in rows)
    for i, (label, name, t) in enumerate(rows):
        value, low, top = data[name,t]
        ax.barh(i, value, height=.49, color="#008478" if name in ("cached", "prune_dec") else "#50769b")
        ax.errorbar(value, i, xerr=[[value-low], [top-value]], color="#1a344c", capsize=4, lw=1.5)
        ax.text(top + high*.035, i, f"{value:.2f}".replace(".", ","), va="center", fontsize=11)
    ax.set_yticks(range(len(rows)), [r[0] for r in rows])
    ax.set_xlim(0, high*1.29)
    ax.set_ylim(len(rows)-.42, -.58)
    ax.set_title(title, fontsize=13, pad=15)
    ax.set_xlabel("Секунды")
    ax.spines[:].set_visible(False)
    ax.tick_params(length=0)
    ax.grid(axis="x", alpha=.2)
    ax.set_axisbelow(True)
fig.supxlabel("Числа показывают медиану трёх запусков. Линии соединяют минимум и максимум. Прогрев и заполнение кеша не учитываются.", fontsize=10)
fig.savefig(out / "timings.png", dpi=150)

import json
from pathlib import Path
import matplotlib
matplotlib.use("Agg")
import matplotlib.pyplot as plt

out = Path("artifacts/year/ml")
choice = json.loads((out / "selection.json").read_text())
test = json.loads((out / "test.json").read_text())
names = {"weekly": "Неделей ранее", "linear": "Регрессия",
         "forest": "Случайный лес", "gbt": "Бустинг"}
winner = choice["winner"]
assert test["model"] == winner
validation = choice["results"]
nov = {"weekly": validation[winner]["weekly"]["mae"]}
nov.update({name: row["scores"]["mae"] for name, row in validation.items()})
dec = {"weekly": test["weekly"]["mae"], winner: test["scores"]["mae"]}
fig, axes = plt.subplots(1, 2, figsize=(10, 3.8), layout="constrained")
fig.suptitle("Средняя абсолютная ошибка в поездках на зону за час", fontsize=16)
for ax, data, title in zip(axes, [nov, dec], ["Ноябрь  ·  выбор модели", "Декабрь  ·  проверка"]):
    colors = ["#00786e" if n == winner else "#a5afb8" if n == "weekly" else "#50769b" for n in data]
    bars = ax.barh([names[n] for n in data], data.values(), color=colors, height=.54)
    ax.bar_label(bars, labels=[f"{v:.2f}".replace(".", ",") for v in data.values()], padding=4)
    ax.set_xlim(0, max(*nov.values(), *dec.values()) * 1.22)
    ax.set_ylim(3.55, -.55)
    ax.set_title(title, loc="left", pad=10)
    ax.spines[:].set_visible(False)
    ax.tick_params(length=0)
    ax.set_axisbelow(True)
    ax.grid(axis="x", alpha=.2)
fig.savefig(out / "mae.png", dpi=150)

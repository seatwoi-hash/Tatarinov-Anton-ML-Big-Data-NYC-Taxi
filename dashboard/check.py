"""Проверяет фильтры дашборда и сравнивает его показатели с данными из файлов прогнозов."""
from datetime import date
import json
from pathlib import Path
import pandas as pd
from streamlit.testing.v1 import AppTest

root = Path(__file__).resolve().parents[1]
ml = root / "artifacts/year/ml"
pred = pd.read_parquet(ml / "test_gbt.parquet")
app = AppTest.from_file(str(root / "dashboard/app.py"), default_timeout=45).run()


def metrics():
    assert not app.exception, app.exception
    return [v.value.strip().replace(" ", "").replace(",", ".") for v in app.metric]


assert float(metrics()[1]) == pred[pred.hour=="2024-12-18 18:00:00"].y.sum()
app.date_input[0].set_value(date(2024,12,25))
app.selectbox[0].set_value(9)
app.selectbox[1].set_value("Ошибка GBT |Δ|")
app.selectbox[2].set_value("Манхэттен")
app.selectbox[3].set_value(161)
app.run()
subset = pred[(pred.hour=="2024-12-25 09:00:00") & ~pred.zone.isin([132,138])]
assert len(subset)==28
assert float(metrics()[1]) == subset.y.sum()
assert float(metrics()[3]) == round((subset.prediction-subset.y).abs().mean(),2)
app.radio[0].set_value("Профиль спроса").run()
assert int(metrics()[0])==8782
app.selectbox[0].set_value(132)
app.selectbox[1].set_value(12)
app.run()
assert int(metrics()[0])==744
assert float(metrics()[1])==round(pred[pred.zone==132].y.mean(),1)
app.radio[0].set_value("Анализ ошибок").run()
scores=json.loads((ml/"test.json").read_text())
assert float(metrics()[0])==round(scores["weekly"]["mae"],2)
assert float(metrics()[1])==round(scores["scores"]["mae"],2)
assert float(metrics()[3])==round(scores["scores"]["rmse"],2)
assert float(metrics()[4].strip("%"))==round(scores["scores"]["wape_pct"],2)
app.selectbox[0].set_value(161)
app.date_input[0].set_value((date(2024,12,5),date(2024,12,7)))
app.selectbox[1].set_value("Пик с 7 до 10 и с 16 до 20")
app.run()
stamp=pd.to_datetime(pred.hour)
sample=pred[(pred.zone==161)&stamp.dt.day.between(5,7)&stamp.dt.hour.isin([7,8,9,16,17,18,19])]
assert float(metrics()[1])==round((sample.prediction-sample.y).abs().mean(),2)
app.radio[0].set_value("Эксперименты Spark").run()
for label,expected in [("Форматы и сжатие",4.66),("Кеш",1.71),("Партиции",1.55),("Потоки",5.00)]:
    app.selectbox[0].set_value(label).run()
    assert float(metrics()[1].strip("с"))==expected
print("Проверены фильтры, показатели и все четыре раздела экспериментов Spark.")

"""Дашборд показывает результаты анализа поездок NYC Taxi и работает без интернета."""
import json
from datetime import date
from pathlib import Path
import numpy as np
import pandas as pd
import plotly.graph_objects as go
from plotly.colors import sample_colorscale
import streamlit as st

st.set_page_config(page_title="NYC Taxi · Спрос", page_icon="🚕", layout="wide")
HERE = Path(__file__).resolve().parent
YEAR = HERE.parent / "artifacts/year"
BENCH = YEAR.parent / "benchmark"
INK, TEAL, GOLD, RED = "#16344B", "#00796C", "#D18A12", "#B74935"
SCALE = ["#D8F4E9", "#84D6B6", "#30AF91", "#00796C", "#064440"]
DAYS = ["Пн", "Вт", "Ср", "Чт", "Пт", "Сб", "Вс"]
st.markdown("""<style>
header[data-testid="stHeader"]{background:transparent;height:0}
.block-container{max-width:1450px;padding:2rem 3.2rem 2rem}
[data-testid="stVerticalBlockBorderWrapper"]{background:white;border-color:#dbe4e9;border-radius:16px}
[data-testid="stMetric"]{padding:13px 18px;background:white;border-radius:13px;border:1px solid #dfe7ea}
[data-testid="stMetricValue"]{font-weight:650;font-size:1.75rem}
h1{font-size:2rem!important;letter-spacing:-.7px;padding:0!important}
h3{font-size:1.14rem!important;padding:0!important}
.brand{font-size:13px;color:#496374;letter-spacing:1.3px;font-weight:650;margin-bottom:8px}
.badge{color:#152f42;background:#ffc642;border-radius:6px;padding:5px 9px;margin-right:10px}
@media(max-width:750px){.block-container{padding:2rem .9rem}h1{font-size:1.6rem!important}}
</style>""", unsafe_allow_html=True)


@st.cache_data
def load():
    zones = pd.read_csv(YEAR / "zones.csv").set_index("zone")
    hourly = pd.read_parquet(HERE / "assets/hourly.parquet")
    pred = pd.read_parquet(YEAR / "ml/test_gbt.parquet")
    pred["hour"] = pd.to_datetime(pred.hour)
    pred["error"] = pred.prediction - pred.y
    pred["ae"] = pred.error.abs()
    pred["base"] = (pred.weekly - pred.y).abs()
    pred["hod"] = pred.hour.dt.hour
    pred["name"] = pred.zone.map(zones.name)
    assert len(pred) == 22320 and not pred.duplicated(["zone", "hour"]).any()
    assert pred.name.notna().all()
    return zones, hourly, pred


def num(x, n=0):
    return f"{x:,.{n}f}".replace(",", " ").replace(".", ",")


def metrics(items):
    for col, (title, value) in zip(st.columns(len(items)), items):
        col.metric(title, value)


def plot(fig, h=340, **kwargs):
    fig.update_layout(height=h, template="plotly_white", margin=dict(l=12, r=16, b=14, t=16),
                      font=dict(family="Arial", color=INK, size=13), separators=", ",
                      legend=dict(orientation="h", y=1.03, x=0, yanchor="bottom"),
                      hoverlabel=dict(bgcolor="white", font_color=INK), **kwargs)
    fig.update_xaxes(gridcolor="#E9EFF2", zeroline=False)
    fig.update_yaxes(gridcolor="#E9EFF2", zeroline=False)
    st.plotly_chart(fig, use_container_width=True, theme=None,
                    config={"displaylogo": False, "modeBarButtonsToRemove": ["select2d", "lasso2d"]})


def select_zone(key, all_zones=True):
    ids = sorted(zones.index, key=lambda i: zones.loc[i, "name"])
    if all_zones:
        ids = [0] + ids
    return st.selectbox("Зона посадки", ids, key=key,
                        format_func=lambda z: zones.loc[z, "name"] if z else "Все 30 зон")


def day_input(key):
    return st.date_input("Дата в декабре", date(2024, 12, 18), min_value=date(2024, 12, 1),
                         max_value=date(2024, 12, 31), format="DD.MM.YYYY", key=key)


def line(frame, focus=None):
    hourly = frame.groupby("hour")[["y", "prediction", "weekly"]].sum()
    fig = go.Figure()
    for col, name, color, dash in [("y","Факт",INK,"solid"), ("prediction","GBT",TEAL,"solid"),
                                    ("weekly","Неделей ранее",GOLD,"dot")]:
        fig.add_scatter(x=hourly.index, y=hourly[col], name=name, mode="lines",
                        line=dict(color=color, width=2.6, dash=dash), hovertemplate="%{y:,.1f}<extra></extra>")
    if focus is not None:
        fig.add_vline(x=focus.timestamp()*1000, line_color="#94A4AE", line_dash="dash")
    fig.update_xaxes(tickformat="%H:%M" if len(hourly) <= 24 else "%d.%m", hoverformat="%d.%m · %H:%M")
    fig.update_yaxes(rangemode="tozero", title="Посадки")
    plot(fig, 320, hovermode="x unified")


@st.cache_data
def boundaries():
    return {int(i): item for i, item in json.loads((HERE / "assets/zones.json").read_text()).items()}


def polygon(item):
    xs, ys = [], []
    for part in item["parts"]:
        xs.extend([p[0] for p in part] + [None])
        ys.extend([p[1] for p in part] + [None])
    return xs, ys


def map_plot(snapshot, field, zoom):
    geo = boundaries()
    fig = go.Figure()
    for_chart = snapshot.set_index("zone")
    other = {"parts": [part for i,g in geo.items() if i not in for_chart.index for part in g["parts"]]}
    xs, ys = polygon(other)
    fig.add_scatter(x=xs,y=ys,mode="lines",fill="toself",line=dict(color="#FFFFFF",width=.8),
                    fillcolor="#D5DFE5",hoverinfo="skip")
    hi = max(1., snapshot[field].max())
    for i, row in for_chart.iterrows():
        if zoom and i in (132,138):
            continue
        x, y = polygon(geo[i])
        color = sample_colorscale(SCALE, [row[field]/hi])[0]
        tip = (f"<b>{row['name']}</b> · {i}<br>Факт {num(row.y)}<br>GBT {num(row.prediction,1)}"
               f"<br>Неделей ранее {num(row.weekly)}<br>Ошибка GBT {num(row.ae,1)}")
        fig.add_scatter(x=x, y=y, mode="lines", fill="toself", fillcolor=color,
                        line=dict(color="white", width=1.15), hoveron="fills", name=tip, hoverinfo="name")
    labels = [(965000,217000,"Нью-Джерси"),(1026000,201000,"Куинс"),(997000,178000,"Бруклин"),
              (990000,237000,"Манхэттен"),(1020000,229000,"LGA"),(1043000,162000,"JFK")]
    if zoom:
        labels = [(982000,225000,"Гудзон"),(1002000,210000,"Куинс"),(989000,198500,"Бруклин")]
    fig.add_scatter(x=[a for a,b,c in labels], y=[b for a,b,c in labels], text=[c for a,b,c in labels],
                    mode="text",textfont=dict(color="#456078",size=12),hoverinfo="skip")
    fig.update_xaxes(visible=False, range=[974000,1006000] if zoom else [957000,1061000])
    fig.update_yaxes(visible=False, range=[197000,234000] if zoom else [158000,241000], scaleanchor="x")
    plot(fig, 440, showlegend=False, plot_bgcolor="#EBF4FA", dragmode="pan",
         hoverlabel_namelength=-1)
    st.markdown(f"""<div style="display:flex;align-items:center;gap:12px;font-size:13px">
    0 <div style="width:35%;height:10px;border-radius:6px;background:linear-gradient(90deg,{','.join(SCALE)})"></div>
    {num(hi,1)} &nbsp; <span style="color:#768896">■ Вне выборки</span></div>""", unsafe_allow_html=True)


def overview():
    c1,c2,c3,c4 = st.columns([1.2,1.1,1.6,1.25])
    with c1:
        day = day_input("map_day")
    with c2:
        hour = st.selectbox("Начало часа", range(24), index=18, format_func=lambda h:f"{h:02d}:00")
    choices = {"Прогноз GBT":"prediction","Факт":"y","Неделей ранее":"weekly","Ошибка GBT |Δ|":"ae"}
    with c3:
        label = st.selectbox("Показатель карты", choices)
    with c4:
        zoom = st.selectbox("Масштаб", ["Все зоны","Манхэттен"]) == "Манхэттен"
    field = choices[label]
    stamp = pd.Timestamp(day) + pd.Timedelta(hours=hour)
    snap = pred[pred.hour == stamp]
    if zoom:
        snap = snap[snap.zone.isin(zones.index[zones.borough=="Manhattan"])]
    metrics([("Прогноз GBT", num(snap.prediction.sum(),1)), ("Факт", num(snap.y.sum())),
             ("Неделей ранее", num(snap.weekly.sum())), ("MAE на зону", num(snap.ae.mean(),2))])
    left, right = st.columns([1.45,1])
    with left, st.container(border=True):
        st.subheader(f"{label} · {day:%d.%m} в {hour:02d}:00")
        map_plot(snap,field,zoom)
    with right, st.container(border=True):
        st.subheader(f"Топ-10 из {len(snap)} зон")
        top = snap.nlargest(10,field).iloc[::-1]
        fig = go.Figure(go.Bar(x=top[field], y=top.name, orientation="h", marker_color=TEAL,
                                text=[num(v,1) for v in top[field]], textposition="outside", cliponaxis=False,
                                hovertemplate="%{y} · %{x:.1f}<extra></extra>"))
        fig.update_xaxes(visible=False, range=[0,max(1,top[field].max())*1.35])
        fig.update_yaxes(automargin=True, tickfont_size=12)
        plot(fig,440)
        st.caption("Порядок зон зависит от показателя карты.")
    with st.container(border=True):
        st.subheader("Спрос в течение выбранного дня")
        selected = select_zone("map_zone")
        daily = pred[(pred.hour.dt.date == day)]
        if selected:
            daily = daily[daily.zone==selected]
        line(daily, stamp)
        st.caption("График использует свой фильтр зоны. Вертикальная линия отмечает выбранный час.")
    st.download_button("Скачать данные карты", snap.to_csv(index=False).encode("utf-8-sig"),
                       file_name=f"taxi-{day}-{hour:02d}.csv", mime="text/csv")


def profile():
    a,b = st.columns(2)
    with a:
        zone = select_zone("profile_zone")
    months = "Весь год Январь Февраль Март Апрель Май Июнь Июль Август Сентябрь Октябрь Ноябрь Декабрь".replace("Весь год","2024").split()
    with b:
        m = st.selectbox("Период", range(13), format_func=lambda i:months[i] if i else "Весь 2024 год")
    frame = gold[~gold.dst]
    if zone:
        frame = frame[frame.zone==zone]
    if m:
        frame = frame[frame.hour.dt.month==m]
    s = frame.groupby("hour").y.sum()
    heat = s.groupby([s.index.dayofweek, s.index.hour]).mean().unstack()
    d,h = heat.stack().idxmax()
    metrics([("Часов в профиле",num(len(s))), ("Посадок в среднем за час",num(s.mean(),1)),
             ("Максимум среднего спроса", f"{DAYS[d]} · {h:02d}:00"), ("Посадок в этот час",num(heat.loc[d,h],1))])
    with st.container(border=True):
        st.subheader("Среднее число посадок по дням недели и часам")
        fig = go.Figure(go.Heatmap(z=heat.values.tolist(), x=list(range(24)), y=DAYS, xgap=2,ygap=2,
                                   colorscale=SCALE, colorbar=dict(thickness=12),
                                   hovertemplate="%{y} · %{x}:00<br>%{z:,.1f} посадок<extra></extra>"))
        fig.update_xaxes(dtick=1)
        fig.update_yaxes(autorange="reversed")
        plot(fig,310)
    with st.container(border=True):
        st.subheader("Будни и выходные")
        fig = go.Figure()
        for mask, label, color in [(s.index.dayofweek<5,"Будни",TEAL),(s.index.dayofweek>=5,"Выходные",GOLD)]:
            v=s[mask].groupby(s[mask].index.hour).mean()
            fig.add_scatter(x=v.index, y=v, name=label, line=dict(color=color,width=3))
        fig.update_xaxes(dtick=1,ticksuffix=" ч")
        fig.update_yaxes(rangemode="tozero")
        plot(fig,300,hovermode="x unified")
    st.caption("Для всех зон сначала суммируются посадки за час. Исключены 10 марта в 02:00 и 3 ноября в 01:00 из-за перевода часов.")


def errors():
    a,b,c = st.columns([1.5,1.3,1])
    with a:
        zone = select_zone("errors_zone")
    with b:
        interval = st.date_input("Интервал в декабре", (date(2024,12,1), date(2024,12,31)),
                                 min_value=date(2024,12,1), max_value=date(2024,12,31), format="DD.MM.YYYY")
    with c:
        period = st.selectbox("Часы", ["Все часы","Пик с 7 до 10 и с 16 до 20","Остальные"])
    if len(interval)!=2:
        st.info("Выберите конец интервала.")
        return
    all_rows = pred[pred.hour.dt.date.between(*interval)]
    if period!="Все часы":
        peak = all_rows.hod.isin([7,8,9,16,17,18,19])
        all_rows = all_rows[peak if period.startswith("Пик") else ~peak]
    frame = all_rows[all_rows.zone==zone] if zone else all_rows
    gain = (1-frame.ae.mean()/frame.base.mean())*100 if frame.base.sum() else None
    metrics([("MAE · неделей ранее",num(frame.base.mean(),2)), ("MAE · GBT", num(frame.ae.mean(),2)),
             ("Снижение MAE",num(gain,2)+" %" if gain is not None else "Нет данных"),
             ("RMSE · GBT",num(np.sqrt((frame.error**2).mean()),2)),
             ("WAPE · GBT",num(100*frame.ae.sum()/frame.y.sum(),2)+" %" if frame.y.sum() else "Нет данных")])
    st.caption(f"{num(len(frame))} наблюдений. Метрики считаются по парам «зона × час». Пиковые часы заданы по времени начала интервала.")
    with st.container(border=True):
        st.subheader("Прогноз и факт")
        # Если выбрана часть часов, складываем поездки за эти часы по дням.
        if period == "Все часы":
            line(frame)
        else:
            daily = frame.assign(hour=frame.hour.dt.normalize())
            st.caption("Сумма за выбранные часы каждого дня.")
            grouped = daily.groupby("hour")[["y","prediction","weekly"]].sum()
            fig = go.Figure()
            for col, title, color in [("y","Факт",INK),("prediction","GBT",TEAL),("weekly","Неделей ранее",GOLD)]:
                fig.add_bar(x=grouped.index.strftime("%d.%m"),y=grouped[col],name=title,marker_color=color)
            plot(fig,310,barmode="group")
    left,right=st.columns(2)
    with left, st.container(border=True):
        st.subheader("Средняя ошибка по часам")
        by_hour=frame.groupby("hod")[["ae","base"]].mean()
        fig=go.Figure()
        for col,name,color in [("ae","GBT",TEAL),("base","Неделей ранее",GOLD)]:
            fig.add_bar(x=by_hour.index.astype(str),y=by_hour[col],name=name,marker_color=color)
        fig.update_xaxes(type="category")
        plot(fig,330)
    with right, st.container(border=True):
        st.subheader("10 зон с наибольшей MAE бустинга")
        rank=all_rows.groupby("name").ae.mean().nlargest(10).sort_values()
        fig=go.Figure(go.Bar(x=rank,y=rank.index,orientation="h",marker_color=RED))
        plot(fig,330)
        st.caption("Среди всех 30 зон за выбранный период.")
    worst=frame.nlargest(10,"ae")[["hour","name","y","weekly","prediction","error"]].copy()
    worst.columns=["Время","Зона","Факт","Неделей ранее","GBT","GBT − факт"]
    st.subheader("Самые крупные отклонения")
    st.dataframe(worst.round(2), hide_index=True, use_container_width=True)
    st.download_button("Скачать прогнозы и ошибки", frame.to_csv(index=False).encode("utf-8-sig"),
                       file_name="errors.csv", mime="text/csv")


def benchmarks():
    table = pd.read_csv(BENCH/"summary.csv").set_index(["variant","threads"])
    sizes = pd.read_csv(BENCH/"sizes.csv").set_index("variant")
    fill = json.loads((BENCH/"cache.json").read_text())["fill_seconds"]
    groups = {"Форматы и сжатие":[("orc_none",4),("parquet_zstd",4),("orc_zstd",4)],
              "Партиции":[("scan_dec",4),("prune_dec",4)],"Кеш":[("orc_zstd",4),("cached",4)],
              "Потоки":[("orc_zstd",n) for n in (1,2,4)]}
    labels = {"orc_none":"ORC без сжатия","parquet_zstd":"Parquet · ZSTD","orc_zstd":"ORC · ZSTD",
              "scan_dec":"Все месяцы","prune_dec":"Отбор декабря","cached":"Из кеша"}
    mode = st.selectbox("Эксперимент",list(groups))
    keys=groups[mode]
    subset=table.loc[keys]
    names=[f"{t} пот." if mode=="Потоки" else labels[k] for k,t in keys]
    med=subset.median_s
    metrics([("Поездок в результате",num(subset.trips.iloc[0])), ("Лучшая медиана",num(med.min(),2)+" с"),
             ("Быстрее всего",names[int(med.argmin())])])
    with st.container(border=True):
        st.subheader("Время запроса, секунды")
        fig=go.Figure(go.Bar(x=med,y=names,orientation="h",marker_color=TEAL,
                    error_x=dict(type="data",symmetric=False,array=subset.max_s-med,arrayminus=med-subset.min_s),
                    hovertemplate="%{y} · %{x:.3f} с<extra></extra>"))
        fig.update_yaxes(autorange="reversed")
        plot(fig,230)
        st.caption("Медиана трёх запусков после прогрева. Линии показывают минимум и максимум.")
        result=pd.DataFrame({"Вариант":names,"Мин., с":subset.min_s.values,"Медиана, с":med.values,
                             "Макс., с":subset.max_s.values})
        if mode=="Форматы и сжатие":
            result["Размер, МБ"]=[sizes.loc[k,"bytes"]/1e6 for k,t in keys]
            st.write("По одному файлу на месяц. ORC с ZSTD компактнее, а диапазоны времени чтения пересекаются.")
        else:
            st.write(f"Последний вариант работает в {num(med.iloc[0]/med.iloc[-1],2)} раза быстрее первого.")
        if mode=="Кеш":
            st.caption(f"Заполнение кеша заняло ещё {num(fill,2)} с.")
        if mode=="Партиции":
            st.caption("Оба запроса возвращают только декабрь. Отбор по ключу месяца позволяет прочитать один файл из 12.")
        st.dataframe(result.round(3),hide_index=True,use_container_width=True)
    with st.expander("Графы выполнения в Spark UI"):
        st.caption("Отдельная демонстрация без адаптивной оптимизации. Время на скриншотах не включено в сводку.")
        for col, key, title in zip(st.columns(2),["orc_zstd","prune_dec"],["Год","Декабрь"]):
            col.image(str(BENCH/f"{key}_dag.png"),caption=title,use_container_width=True)
    st.download_button("Скачать 32 замера", (BENCH/"runs.csv").read_bytes(), "spark-runs.csv","text/csv")


zones,gold,pred = load()
st.markdown('<div class="brand"><span class="badge">NYC TAXI</span> YELLOW TAXI · 2024</div>',unsafe_allow_html=True)
st.title("Спрос на такси в Нью-Йорке")
st.caption("30 зон TLC  ·  Время Нью-Йорка  ·  Прогноз на час вперёд по архивным данным")
pages={"Карта и прогноз":overview,"Профиль спроса":profile,"Анализ ошибок":errors,"Эксперименты Spark":benchmarks}
section = st.radio("Раздел", list(pages), horizontal=True, label_visibility="collapsed")
pages[section]()
st.divider()
st.caption("Данные о поездках жёлтого такси публикует NYC TLC. Спрос оцениваем по числу поездок. Бустинг выбрали по результатам ноября и проверили на декабре без дообучения.")

"""
Tableau de bord du parc éolien (Streamlit + Plotly), lecture seule sur MongoDB.

  streamlit run dashboard/app.py

La base lue est celle de la variable MONGO_DB (wind_park par défaut ; wind_sim pour le jeu simulé).
Les indicateurs sont calculés par les mêmes pipelines d'agrégation que `src/queries.py`.
"""
import os
import sys
import time
import datetime as dt

import pandas as pd
import plotly.express as px
import streamlit as st

sys.path.insert(0, os.path.join(os.path.dirname(__file__), "..", "src"))
import queries as Q                      # noqa: E402
from config import MONGO_DB, SAMPLE_SECONDS, TURBINES  # noqa: E402

st.set_page_config(page_title="Parc éolien : supervision", layout="wide")

# ------------------------------------------------------------------ identité visuelle
VIOLET, WHITE, SOFT = "#8B5CF6", "#FFFFFF", "#C4B5FD"
COLORS = {"T101": VIOLET, "T102": WHITE, "T103": SOFT}
DASH = {"T101": "solid", "T102": "solid", "T103": "dot"}
GRID, MUTED, CARD, BORDER = "#22222B", "#9A9AA6", "#14141A", "#26262E"

st.markdown(f"""
<style>
@import url('https://fonts.googleapis.com/css2?family=Lora:wght@400;500;600;700&display=swap');
/* Police Lora partout, sauf icônes et code */
.stApp, .stApp *:not([data-testid="stIconMaterial"]):not([class*="material"]):not(code):not(pre) {{
    font-family: 'Lora', Georgia, serif;
}}
.stApp {{ background: #0B0B0F; }}
[data-testid="stHeader"] {{ background: transparent; }}
.stAppDeployButton, [data-testid="stToolbar"], #MainMenu, footer {{ display: none !important; }}
.block-container {{ padding: 2rem 1.5rem 3rem 1.5rem; max-width: 100%; }}
[data-testid="stSidebar"] {{ background: #101016; border-right: 1px solid {BORDER}; }}
h1 {{ font-weight: 700; letter-spacing: -0.01em; font-size: 1.9rem !important; }}
.pill {{ display:inline-block; padding:4px 12px; border-radius:999px; background:rgba(139,92,246,.15);
        color:{SOFT}; font-size:.78rem; font-weight:600; letter-spacing:.04em; text-transform:uppercase; }}
.sec {{ font-size:1.15rem; font-weight:600; margin:2rem 0 .8rem 0; padding-left:12px; border-left:3px solid {VIOLET}; }}
.tname {{ font-weight:700; font-size:1rem; color:#fff; padding-bottom:4px; border-bottom:2px solid var(--c); display:inline-block; }}

/* Cartes */
[data-testid="stVerticalBlockBorderWrapper"] {{ background:{CARD}; border:1px solid {BORDER}; border-radius:14px; }}

/* Chiffres clés : jamais tronqués, taille adaptée à la largeur de la fenêtre */
[data-testid="stMetric"] {{ background:transparent; border:0; padding:0; }}
[data-testid="stMetricLabel"] p {{ color:{MUTED}; font-size:.85rem; font-weight:500; white-space:normal !important; line-height:1.25; }}
[data-testid="stMetricValue"] {{ font-weight:700; font-size:clamp(1.2rem, 2.2vw, 1.8rem); color:#fff; }}
[data-testid="stMetricValue"] > div, [data-testid="stMetricLabel"] > div {{
    overflow:visible !important; text-overflow:clip !important; white-space:normal !important; }}
@media (max-width: 1250px) {{ [data-testid="stMetricValue"] {{ font-size:1.25rem; }} }}

/* Éoliennes sélectionnées : pas de cadre, simple soulignement violet */
[data-baseweb="tag"] {{ background:transparent !important; background-color:transparent !important; border:0 !important;
    border-bottom:2px solid {VIOLET} !important; border-radius:0 !important; padding-left:2px !important; }}
[data-baseweb="tag"] span {{ color:#fff !important; }}
[data-baseweb="tag"] svg {{ fill:{SOFT} !important; }}

[data-testid="stCaptionContainer"] {{ color:{MUTED}; }}
[data-testid="stDataFrame"] {{ border-radius:10px; }}
</style>
""", unsafe_allow_html=True)


def style(fig, y_title=None):
    """Applique le thème sombre rose / blanc à une figure Plotly."""
    fig.update_layout(
        template="plotly_dark", paper_bgcolor="rgba(0,0,0,0)", plot_bgcolor="rgba(0,0,0,0)",
        font=dict(family="Lora, Georgia, serif", color="#C9C9D3", size=12),
        title=dict(font=dict(size=14, color="#FFFFFF"), x=0.0, xanchor="left"),
        margin=dict(l=10, r=10, t=50, b=10),
        legend=dict(orientation="h", y=-0.18, x=0, xanchor="left", title_text=""),
    )
    fig.update_xaxes(gridcolor=GRID, zeroline=False, linecolor=GRID)
    fig.update_yaxes(gridcolor=GRID, zeroline=False, linecolor=GRID)
    return fig


def section(title):
    st.markdown(f'<div class="sec">{title}</div>', unsafe_allow_html=True)


@st.cache_data(ttl=5, show_spinner=False)
def load(start, end, integrated):
    """Charge tous les jeux de données du tableau de bord (mis en cache 5 s)."""
    f = dict(start=start, end=end)
    q4 = Q.q4(integrated=integrated, **f)
    flags, totals, dead = Q.anomalies()
    return {
        "last": Q.last(1), "q1": pd.DataFrame(Q.q1("minute", **f)), "q2": pd.DataFrame(Q.q2("minute", **f)),
        "q3": pd.DataFrame(Q.q3(integrated=integrated, **f)),
        "q4": pd.DataFrame(q4["par_eolienne"]), "parc": q4["parc"],
        "flags": pd.DataFrame(flags), "totals": pd.DataFrame(totals), "dead": pd.DataFrame(dead),
    }


def line(df, y, title, unit):
    if df.empty:
        st.info("Aucune donnée sur la période.")
        return
    fig = px.line(df, x="minute", y=y, color="turbine_id", line_dash="turbine_id",
                  color_discrete_map=COLORS, line_dash_map=DASH,
                  labels={y: unit, "minute": "", "turbine_id": "Éolienne"}, title=title)
    fig.update_traces(line_width=1.6)
    st.plotly_chart(style(fig), use_container_width=True)


# ------------------------------------------------------------------ barre latérale
with st.sidebar:
    st.markdown("### Filtres")
    turbines = st.multiselect("Éoliennes", TURBINES, default=TURBINES)
    period = st.date_input("Période", value=(), help="Vide = toute la période disponible")
    energy_mode = st.radio("Calcul de l'énergie (indicateurs 3 et 4)",
                           ["Champ source « Energy Export (kWh) »", "Intégrale de la puissance"],
                           help=f"Intégrale : E = Σ P·Δt/3600 avec Δt = {SAMPLE_SECONDS:g} s (variable SAMPLE_SECONDS).")
    auto = st.checkbox("Actualisation automatique (10 s)", value=False)
    st.caption(f"Base MongoDB : `{MONGO_DB}`")

start = end = None
if isinstance(period, (list, tuple)) and len(period) >= 1:
    start = dt.datetime.combine(period[0], dt.time.min).isoformat()
    if len(period) == 2:
        end = dt.datetime.combine(period[1] + dt.timedelta(days=1), dt.time.min).isoformat()
integrated = energy_mode.startswith("Intégrale")

st.markdown('<span class="pill">MQTT · Kafka · Spark · MongoDB</span>', unsafe_allow_html=True)
st.title("Parc éolien : supervision temps quasi réel")

try:
    data = load(start, end, integrated)
except Exception as exc:  # base injoignable, vide, etc.
    st.error(f"Lecture de MongoDB impossible : {exc}")
    st.stop()


def only(df, col="turbine_id"):
    return df[df[col].isin(turbines)] if not df.empty else df


# ------------------------------------------------------------------ dernières mesures
section("Dernières mesures")
cols = st.columns(max(len(turbines), 1))
for col, t in zip(cols, turbines):
    doc = next(iter(data["last"].get(t, [])), None)
    with col, st.container(border=True):
        st.markdown(f'<div class="tname" style="--c:{COLORS[t]}">{t}</div>', unsafe_allow_html=True)
        if doc is None:
            st.write("Aucune mesure")
            continue
        wind, power = doc.get("wind_ms"), doc.get("power_kw")
        st.metric("Vent (m/s)", "n/d" if wind is None else f"{wind:.2f}")
        st.metric("Puissance (kW)", "n/d" if power is None else f"{power:.1f}")
        st.caption(f"{doc['ts']:%Y-%m-%d %H:%M:%S}")

# ------------------------------------------------------------------ indicateurs
section("Indicateurs de production")
q1, q2, q4 = only(data["q1"]), only(data["q2"]), only(data["q4"])
k1, k2, k3 = st.columns(3)
with k1, st.container(border=True):
    st.metric("Énergie totale du parc (kWh)", f"{q4.total_kwh.sum():,.0f}".replace(",", " ") if not q4.empty else "n/d")
with k2, st.container(border=True):
    st.metric("Efficacité (kW par m/s)", f"{q2.avg_efficiency_kw_per_ms.mean():.1f}" if not q2.empty else "n/d")
with k3, st.container(border=True):
    st.metric("Vent moyen (m/s)", f"{q1.avg_wind_ms.mean():.2f}" if not q1.empty else "n/d")

c1, c2 = st.columns(2)
with c1, st.container(border=True):
    line(q1, "avg_wind_ms", "1. Vitesse moyenne du vent par minute", "m/s")
with c2, st.container(border=True):
    line(q2, "avg_efficiency_kw_per_ms", "2. Efficacité par minute (P / vent)", "kW par m/s")
if not q2.empty:
    st.caption("Efficacité calculée uniquement si vent > 0 et puissance ≥ 0 ; sinon la mesure est exclue (jamais comptée comme 0).")

c3, c4 = st.columns(2)
with c3, st.container(border=True):
    q3 = only(data["q3"])
    if q3.empty:
        st.info("Aucune donnée sur la période.")
    else:
        fig = px.bar(q3, x="day", y="energy_kwh", color="turbine_id", barmode="group",
                     color_discrete_map=COLORS, title="3. Énergie quotidienne par éolienne",
                     labels={"energy_kwh": "kWh", "day": "", "turbine_id": "Éolienne"})
        st.plotly_chart(style(fig), use_container_width=True)
with c4, st.container(border=True):
    if q4.empty:
        st.info("Aucune donnée sur la période.")
    else:
        fig = px.bar(q4, x="turbine_id", y="total_kwh", color="turbine_id", color_discrete_map=COLORS,
                     title="4. Énergie totale exportée", text_auto=".3s",
                     labels={"total_kwh": "kWh", "turbine_id": ""})
        fig.update_traces(textposition="outside", cliponaxis=False, textfont_color="#F5F5F7")
        fig.update_layout(showlegend=False)
        st.plotly_chart(style(fig), use_container_width=True)
if not integrated:
    st.caption("Énergie = somme du champ « Energy Export (kWh) » (incrémental par message). Ce champ vaut P × 0,25 h "
               "quelle que soit la cadence d'émission : voir la variante « Intégrale de la puissance ».")

# ------------------------------------------------------------------ qualité des données
section("Qualité des données")
q_a, q_b = st.columns(2)
with q_a, st.container(border=True):
    flags = only(data["flags"])
    if flags.empty:
        st.info("Aucune anomalie enregistrée.")
    else:
        fig = px.bar(flags, y="flag", x="n", color="turbine_id", barmode="group", orientation="h",
                     color_discrete_map=COLORS, title="Anomalies détectées par type",
                     labels={"n": "", "flag": "", "turbine_id": "Éolienne"})
        fig = style(fig)
        fig.update_yaxes(autorange="reversed")
        fig.update_layout(height=480)
        st.plotly_chart(fig, use_container_width=True)
with q_b, st.container(border=True):
    totals = data["totals"].rename(columns={"_id": "turbine_id"}) if not data["totals"].empty else data["totals"]
    st.markdown("**Messages stockés par éolienne**")
    st.dataframe(only(totals), hide_index=True, use_container_width=True)
    st.markdown("**Messages rejetés (dead letter)**")
    dead = data["dead"].rename(columns={"_id": "motif", "n": "messages"}) if not data["dead"].empty else data["dead"]
    st.dataframe(dead if not dead.empty else pd.DataFrame({"motif": [], "messages": []}),
                 hide_index=True, use_container_width=True)

if auto:
    time.sleep(10)
    st.rerun()

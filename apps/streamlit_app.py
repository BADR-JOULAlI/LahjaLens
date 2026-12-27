"""Dashboard Streamlit/Plotly de restitution LahjaLens."""

from __future__ import annotations

import io
import os
from typing import Any, Sequence

import pandas as pd
import plotly.express as px
import psycopg2
import streamlit as st


st.set_page_config(
    page_title="LahjaLens Analytics",
    page_icon="L",
    layout="wide",
    initial_sidebar_state="expanded",
)

st.markdown(
    """
    <style>
    :root {
        --canvas: #F7F7F8;
        --surface: #FFFFFF;
        --ink: #18212B;
        --muted: #5C6875;
        --line: #D9E0E8;
        --accent: #002FA7;
        --negative: #C94C56;
        --neutral: #D29A32;
        --positive: #2D8069;
        --primary-color: #002FA7;
        --text-color: #18212B;
        --background-color: #F7F7F8;
        --secondary-background-color: #FFFFFF;
    }

    html, body, .stApp, [data-testid="stAppViewContainer"] {
        background: var(--canvas);
        color: var(--ink);
        font-family: "Helvetica Neue", Helvetica, Arial, sans-serif;
    }
    [data-testid="stHeader"] { background: rgba(247, 247, 248, 0.94); }
    [data-testid="stToolbar"], .stDeployButton, footer { display: none !important; }
    .block-container {
        max-width: 1380px;
        padding: 2.1rem 2.8rem 3.5rem;
    }

    [data-testid="stSidebar"] {
        background: var(--surface);
        border-right: 1px solid var(--line);
    }
    [data-testid="stSidebar"] > div:first-child { padding: 1.5rem 1rem 2rem; }
    .sidebar-brand {
        display: flex;
        align-items: center;
        gap: 0.8rem;
        padding: 0.2rem 0.4rem 1.35rem;
        margin-bottom: 1rem;
        border-bottom: 1px solid var(--line);
    }
    .brand-mark {
        display: grid;
        place-items: center;
        width: 2.65rem;
        height: 2.65rem;
        background: var(--accent);
        color: white;
        font-size: 1.35rem;
        font-weight: 700;
        letter-spacing: -0.06em;
    }
    .brand-copy strong {
        display: block;
        color: var(--ink);
        font-size: 1.08rem;
        line-height: 1.2;
        letter-spacing: -0.025em;
    }
    .brand-copy span {
        display: block;
        margin-top: 0.2rem;
        color: var(--muted);
        font-size: 0.78rem;
    }
    [data-testid="stSidebar"] [role="radiogroup"] { gap: 0.2rem; }
    [data-testid="stSidebar"] [role="radiogroup"] label {
        padding: 0.55rem 0.65rem;
        border: 1px solid transparent;
        color: #364351;
    }
    [data-testid="stSidebar"] [role="radiogroup"] label:has(input:checked) {
        border-color: #DCE5F8;
        background: #EDF2FC;
        color: var(--accent);
        font-weight: 650;
    }
    [data-testid="stSidebar"] [data-testid="stWidgetLabel"] p,
    [data-testid="stSidebar"] [data-testid="stWidgetLabel"] label {
        color: var(--muted) !important;
    }
    [data-testid="stSidebar"] h3 {
        margin-top: 1.5rem;
        color: var(--ink);
        font-size: 0.92rem;
    }

    .page-heading {
        display: flex;
        align-items: stretch;
        gap: 1.1rem;
        margin: 0.15rem 0 1.7rem;
        padding: 0.25rem 0 0.3rem;
    }
    .page-heading::before {
        content: "";
        display: block;
        width: 4px;
        flex: 0 0 4px;
        background: var(--accent);
    }
    .page-heading h1 {
        margin: 0;
        color: var(--ink);
        font-family: "Helvetica Neue", Helvetica, Arial, sans-serif;
        font-size: clamp(1.9rem, 3vw, 2.65rem);
        font-weight: 700;
        letter-spacing: -0.045em;
        line-height: 1.05;
    }
    .page-heading p {
        margin: 0.55rem 0 0;
        color: var(--muted);
        font-size: 0.98rem;
        line-height: 1.45;
    }
    .data-note {
        margin: -0.75rem 0 1.35rem 1.25rem;
        color: var(--muted);
        font-size: 0.82rem;
    }
    h2, h3 {
        color: var(--ink);
        font-family: "Helvetica Neue", Helvetica, Arial, sans-serif;
        letter-spacing: -0.025em;
    }
    h2 { font-size: 1.28rem; }
    h3 { font-size: 1.06rem; }

    .metric-grid {
        display: grid;
        grid-template-columns: repeat(3, minmax(0, 1fr));
        gap: 0.8rem;
        margin: 1.2rem 0 1.8rem;
    }
    .metric-card {
        min-width: 0;
        min-height: 6.8rem;
        padding: 0.95rem 1.05rem;
        border: 1px solid var(--line);
        border-top: 3px solid var(--accent);
        background: var(--surface);
    }
    .metric-card span {
        display: block;
        color: var(--muted);
        font-size: 0.81rem;
        font-weight: 550;
        line-height: 1.35;
        overflow-wrap: anywhere;
    }
    .metric-card strong {
        display: block;
        margin-top: 0.55rem;
        color: var(--ink);
        font-size: 1.75rem;
        font-variant-numeric: tabular-nums;
        letter-spacing: -0.04em;
        line-height: 1.05;
    }
    [data-testid="stPlotlyChart"], [data-testid="stDataFrame"] {
        border: 1px solid var(--line);
        background: var(--surface);
    }
    [data-testid="stPlotlyChart"] { padding: 0.35rem 0.55rem; }
    [data-testid="stDataFrame"] { padding: 0.25rem; }
    [data-testid="stTextInput"] input {
        border-color: var(--line) !important;
        background: var(--surface) !important;
        color: var(--ink) !important;
    }
    [data-testid="stCaptionContainer"] p { color: var(--muted); }
    [data-testid="stAlert"] {
        border: 1px solid #DCE5F8 !important;
        background: #EDF2FC !important;
        color: var(--ink) !important;
    }
    .table-scroll {
        max-height: 31rem;
        overflow: auto;
        border: 1px solid var(--line);
        background: var(--surface);
    }
    table.data-table {
        width: 100%;
        border-collapse: collapse;
        color: var(--ink);
        font-size: 0.84rem;
        line-height: 1.45;
    }
    .data-table th, .data-table td {
        padding: 0.65rem 0.75rem;
        border-bottom: 1px solid var(--line);
        text-align: left;
        vertical-align: top;
    }
    .data-table th {
        position: sticky;
        top: 0;
        z-index: 1;
        background: #F0F3F7;
        color: var(--ink);
        font-weight: 650;
        white-space: nowrap;
    }
    .data-table td { overflow-wrap: anywhere; }
    .data-table tbody tr:nth-child(even) { background: #FAFBFC; }

    @media (max-width: 900px) {
        .block-container { padding: 1.5rem 1.15rem 2.5rem; }
        .page-heading { margin-bottom: 1.25rem; }
        .metric-grid { grid-template-columns: repeat(2, minmax(0, 1fr)); gap: 0.65rem; }
        .metric-card { min-height: 6.1rem; padding: 0.8rem; }
        .metric-card strong { font-size: 1.5rem; }
    }
    @media (max-width: 520px) {
        .metric-grid { grid-template-columns: 1fr; }
        .metric-card { min-height: 0; }
    }
    </style>
    """,
    unsafe_allow_html=True,
)


@st.cache_resource(show_spinner=False)
def _connection_config() -> dict[str, Any]:
    return {
        "host": os.getenv("POSTGRES_HOST", "localhost"),
        "port": int(os.getenv("POSTGRES_PORT", "5434")),
        "dbname": os.getenv("POSTGRES_DB", "lahjalens_db"),
        "user": os.getenv("POSTGRES_USER", "lahja_user"),
        "password": os.getenv("POSTGRES_PASSWORD", "change_me"),
    }


def query_df(sql: str, params: Sequence[Any] | None = None) -> pd.DataFrame:
    connection = psycopg2.connect(**_connection_config())
    try:
        return pd.read_sql_query(sql, connection, params=params)
    finally:
        connection.close()


def safe_query(sql: str, params: Sequence[Any] | None = None) -> pd.DataFrame:
    try:
        return query_df(sql, params)
    except Exception as error:  # pragma: no cover - rendered by Streamlit
        st.error(
            "PostgreSQL est indisponible ou le schéma LahjaLens n'est pas initialisé. "
            f"Détail : {type(error).__name__}: {error}"
        )
        st.stop()


def _filters() -> tuple[str, list[Any]]:
    categories = safe_query(
        "SELECT DISTINCT article_topic FROM lahjalens.v_latest_predictions "
        "WHERE article_topic IS NOT NULL ORDER BY article_topic"
    )["article_topic"].tolist()
    sources = safe_query(
        "SELECT DISTINCT source FROM lahjalens.v_latest_predictions ORDER BY source"
    )["source"].tolist()
    models = safe_query(
        "SELECT DISTINCT model_version FROM lahjalens.v_latest_predictions ORDER BY model_version"
    )["model_version"].tolist()

    st.sidebar.subheader("Filtres analytiques")
    category = st.sidebar.multiselect("Catégorie article", categories)
    source = st.sidebar.multiselect("Source", sources)
    sentiment = st.sidebar.multiselect(
        "Sentiment prédit", ["negative", "neutral", "positive"]
    )
    model = st.sidebar.multiselect("Version modèle", models)
    clauses: list[str] = []
    params: list[Any] = []
    for field, values in (
        ("article_topic", category),
        ("source", source),
        ("predicted_sentiment", sentiment),
        ("model_version", model),
    ):
        if values:
            clauses.append(f"{field} = ANY(%s)")
            params.append(values)
    return (" WHERE " + " AND ".join(clauses)) if clauses else "", params


def _filtered_query(base_sql: str, suffix: str, params: Sequence[Any]) -> pd.DataFrame:
    return safe_query(base_sql + suffix, params)


def render_brand() -> None:
    """Show the product identity above the sidebar navigation."""
    st.sidebar.markdown(
        """
        <div class="sidebar-brand">
            <div class="brand-mark">L</div>
            <div class="brand-copy">
                <strong>LahjaLens</strong>
                <span>Analyse des commentaires</span>
            </div>
        </div>
        """,
        unsafe_allow_html=True,
    )


def render_header(title: str, description: str) -> None:
    """Render a consistent page heading and explain the status of predictions."""
    st.markdown(
        f"""
        <div class="page-heading">
            <div>
                <h1>{title}</h1>
                <p>{description}</p>
            </div>
        </div>
        <p class="data-note">Les sentiments affichés sont des prédictions E2, pas des annotations humaines.</p>
        """,
        unsafe_allow_html=True,
    )


def styled_chart(figure: Any, height: int = 380) -> None:
    """Apply the dashboard's chart typography, grid and spacing consistently."""
    figure.update_layout(
        template="plotly_white",
        height=height,
        font={"family": "Helvetica Neue, Helvetica, Arial, sans-serif", "size": 13, "color": "#26323F"},
        paper_bgcolor="rgba(255,255,255,0)",
        plot_bgcolor="rgba(255,255,255,0)",
        margin={"l": 24, "r": 24, "t": 24, "b": 28},
        legend={"orientation": "h", "yanchor": "bottom", "y": 1.02, "x": 0, "title": {"text": ""}},
        hoverlabel={"bgcolor": "#18212B", "font": {"color": "#FFFFFF"}},
    )
    figure.update_xaxes(gridcolor="#E7EBF0", zeroline=False, title=None)
    figure.update_yaxes(gridcolor="#E7EBF0", zeroline=False, title=None)
    st.plotly_chart(
        figure,
        use_container_width=True,
        theme=None,
        config={"displayModeBar": False, "responsive": True},
    )


def render_metric_grid(cards: Sequence[tuple[str, int]]) -> None:
    """Render responsive KPI tiles with readable labels on narrow screens."""
    tiles = "".join(
        f'<div class="metric-card"><span>{label}</span><strong>{value:,}</strong></div>'
        for label, value in cards
    )
    st.markdown(f'<div class="metric-grid">{tiles}</div>', unsafe_allow_html=True)


def render_table(data: pd.DataFrame, *, hide_index: bool = True) -> None:
    """Render a compact, scrollable HTML table using the dashboard's light palette."""
    table_html = data.to_html(
        index=not hide_index,
        border=0,
        classes="data-table",
        escape=True,
    )
    st.markdown(f'<div class="table-scroll">{table_html}</div>', unsafe_allow_html=True)


def page_overview() -> None:
    render_header("Vue d’ensemble", "Répartition des prédictions de sentiment et volumes par rubrique.")
    overview = safe_query("SELECT * FROM lahjalens.v_overview").iloc[0]
    cards = (
        ("Commentaires analysés", int(overview.comments_analyzed)),
        ("Prédictions positives", int(overview.positive_predictions)),
        ("Prédictions négatives", int(overview.negative_predictions)),
        ("Prédictions neutres", int(overview.neutral_predictions)),
        ("Rubriques", int(overview.categories_covered)),
        ("Versions du modèle", int(overview.model_versions)),
    )
    render_metric_grid(cards)

    distribution = safe_query("SELECT * FROM lahjalens.v_sentiment_distribution")
    st.subheader("Répartition globale")
    if distribution.empty:
        st.info("Aucune prédiction disponible.")
    else:
        pie = px.pie(
            distribution,
            names="sentiment",
            values="rows",
            hole=0.58,
            color="sentiment",
            color_discrete_map={
                "negative": "#C94C56", "neutral": "#D29A32", "positive": "#2D8069"
            },
            labels={"sentiment": "Sentiment prédit", "rows": "Commentaires"},
        )
        pie.update_traces(textposition="inside", textinfo="percent", insidetextfont={"color": "white"})
        styled_chart(pie, height=330)

    topic = safe_query(
        "SELECT article_topic, COUNT(*) AS rows "
        "FROM lahjalens.v_latest_predictions GROUP BY article_topic ORDER BY rows DESC"
    )
    st.subheader("Volumes par rubrique")
    bars = px.bar(
        topic.sort_values("rows", ascending=True),
        x="rows",
        y="article_topic",
        orientation="h",
        labels={"article_topic": "Rubrique de l’article", "rows": "Commentaires"},
        color_discrete_sequence=["#002FA7"],
    )
    bars.update_yaxes(autorange="reversed", showgrid=False)
    styled_chart(bars, height=360)

    st.info(
        "Les rubriques sont celles des articles Hespress; elles ne représentent pas des thèmes extraits des commentaires."
    )


def page_sentiment() -> None:
    render_header("Sentiments par rubrique", "Comparer les prédictions E2 selon la rubrique et la source.")
    suffix, params = _filters()
    base = (
        "SELECT article_topic, source, predicted_sentiment AS sentiment, COUNT(*) AS rows "
        "FROM lahjalens.v_latest_predictions"
    )
    if suffix:
        suffix += " GROUP BY article_topic, source, predicted_sentiment ORDER BY article_topic, sentiment"
    else:
        suffix = " GROUP BY article_topic, source, predicted_sentiment ORDER BY article_topic, sentiment"
    data = _filtered_query(base, suffix, params)
    if data.empty:
        st.info("Aucune donnée pour ces filtres.")
        return
    st.subheader("Commentaires par sentiment prédit")
    bars = px.bar(
        data,
        y="article_topic",
        x="rows",
        color="sentiment",
        orientation="h",
        barmode="stack",
        labels={
            "article_topic": "Rubrique de l’article",
            "rows": "Commentaires",
            "sentiment": "Sentiment prédit",
            "source": "Source",
        },
        color_discrete_map={
            "negative": "#C94C56", "neutral": "#D29A32", "positive": "#2D8069"
        },
    )
    bars.update_yaxes(autorange="reversed", showgrid=False)
    styled_chart(bars, height=400)

    st.subheader("Détail par rubrique")
    pivot = data.pivot_table(index="article_topic", columns="sentiment", values="rows", fill_value=0)
    render_table(pivot, hide_index=False)


def page_explorer() -> None:
    render_header("Explorer les commentaires", "Rechercher un commentaire et consulter ses prédictions et métadonnées.")
    suffix, params = _filters()
    search = st.text_input("Recherche dans le commentaire", placeholder="texte libre")
    page_size = st.selectbox("Lignes par page", [25, 50, 100], index=0)
    page = st.number_input("Page", min_value=1, value=1, step=1)
    show_text = st.checkbox("Afficher le texte des commentaires", value=False)
    st.caption("Tableau actualisé toutes les 5 secondes.")

    clauses = ["1=1"]
    query_params = list(params)
    if suffix:
        clauses.append(suffix.removeprefix(" WHERE "))
    if search.strip():
        clauses.append("comment_text ILIKE %s")
        query_params.append(f"%{search.strip()}%")

    where_sql = " WHERE " + " AND ".join(clauses)
    offset = (int(page) - 1) * int(page_size)
    query_params.extend([int(page_size), offset])

    @st.fragment(run_every="5s")
    def refresh_predictions() -> None:
        data = safe_query(
            "SELECT event_id, article_id, article_topic, source, comment_text, "
            "predicted_sentiment AS sentiment, prob_negative, prob_neutral, prob_positive, "
            "model_version, predicted_at "
            "FROM lahjalens.v_latest_predictions" + where_sql +
            " ORDER BY predicted_at DESC, event_id LIMIT %s OFFSET %s",
            query_params,
        )
        if not show_text and "comment_text" in data:
            data = data.drop(columns=["comment_text"])
        render_table(data)
        st.download_button(
            "Exporter la page CSV",
            data.to_csv(index=False).encode("utf-8-sig"),
            file_name="lahjalens_filtered_predictions.csv",
            mime="text/csv",
        )

    refresh_predictions()


def page_monitoring() -> None:
    render_header("Suivi du modèle", "Runs d’inférence, versions utilisées et volumes chargés.")
    st.subheader("Runs d'inférence")
    runs = safe_query("SELECT * FROM lahjalens.v_model_runs")
    render_table(runs)
    st.caption(
        "Les performances AfriSenti/MAC doivent être consultées dans les rapports d'évaluation vérifiés. "
        "Elles ne sont pas présentées comme des scores Hespress."
    )


def page_quality() -> None:
    render_header("Qualité des données", "Contrôles sur les commentaires, les articles et les scores enregistrés.")
    st.subheader("Contrôles de qualité des données chargées")
    quality = safe_query("SELECT * FROM lahjalens.v_data_quality ORDER BY check_name")
    render_table(quality)
    runs = safe_query(
        "SELECT run_id, status, completed_at, row_count FROM lahjalens.inference_runs "
        "ORDER BY started_at DESC LIMIT 10"
    )
    st.subheader("Dernières exécutions")
    render_table(runs)


def main() -> None:
    render_brand()
    page = st.sidebar.radio(
        "Navigation",
        ["Vue d’ensemble", "Sentiments", "Explorer", "Suivi du modèle", "Qualité des données"],
    )
    if page == "Vue d’ensemble":
        page_overview()
    elif page == "Sentiments":
        page_sentiment()
    elif page == "Explorer":
        page_explorer()
    elif page == "Suivi du modèle":
        page_monitoring()
    else:
        page_quality()


if __name__ == "__main__":
    main()

"""
=============================================================================
SERVING LAYER - Streamlit Dashboard
=============================================================================
Unified dashboard merging batch (2017) and speed (2018) views from ClickHouse.
Supports comparison, drill-downs by airport/carrier, and SQL explorer.
=============================================================================
"""

import streamlit as st
import pandas as pd
import plotly.express as px
import plotly.graph_objects as go
from clickhouse_driver import Client
import os

# ─── ClickHouse connection ───────────────────────────────────
CH_HOST = os.getenv("CLICKHOUSE_HOST", "clickhouse")
CH_PORT = int(os.getenv("CLICKHOUSE_PORT_NATIVE", "9000"))


@st.cache_resource
def get_client():
    return Client(host=CH_HOST, port=CH_PORT, database="flights")


def query_df(sql):
    """Execute a ClickHouse query and return a Pandas DataFrame."""
    client = get_client()
    result = client.execute(sql, with_column_types=True)
    rows, columns = result
    col_names = [c[0] for c in columns]
    return pd.DataFrame(rows, columns=col_names)


# ─── Page config ─────────────────────────────────────────────
st.set_page_config(
    page_title="Flight Analytics - Lambda Architecture",
    page_icon="✈️",
    layout="wide",
)

st.title("✈️ Flight Analytics Dashboard")
st.markdown("**Architecture Lambda** — Batch (2017) vs Speed (2018)")

# ─── Sidebar ─────────────────────────────────────────────────
st.sidebar.header("Navigation")
page = st.sidebar.radio("Section", [
    "📊 Vue d'ensemble",
    "🏢 Analyse par Aéroport",
    "🛩️ Analyse par Compagnie",
    "🔀 Couloirs Aériens",
    "🔍 SQL Explorer",
])

# =============================================================
# PAGE 1: Overview
# =============================================================
if page == "📊 Vue d'ensemble":
    st.header("Vue d'ensemble — Comparaison 2017 vs 2018")

    try:
        df = query_df("SELECT * FROM merged_monthly_kpis ORDER BY YEAR, MONTH")

        if df.empty:
            st.warning("Aucune donnée disponible. Exécutez d'abord le pipeline batch/streaming.")
        else:
            df["period"] = df["YEAR"].astype(str) + "-" + df["MONTH"].astype(str).str.zfill(2)

            # KPI cards
            col1, col2, col3, col4 = st.columns(4)
            total = df["total_flights"].sum()
            avg_delay = df["avg_arr_delay"].mean()
            avg_cancel = df["cancellation_rate"].mean()
            avg_delay_rate = df["delay_rate"].mean()

            col1.metric("Total Vols", f"{total:,.0f}")
            col2.metric("Retard Moyen (min)", f"{avg_delay:.1f}")
            col3.metric("Taux d'Annulation", f"{avg_cancel:.2f}%")
            col4.metric("Taux de Retard", f"{avg_delay_rate:.2f}%")

            # Monthly trends
            st.subheader("Tendances Mensuelles")
            tab1, tab2, tab3 = st.tabs(["Retards", "Annulations", "Volume"])

            with tab1:
                fig = px.line(df, x="period", y="avg_arr_delay", color="layer",
                              title="Retard Moyen à l'Arrivée par Mois",
                              labels={"avg_arr_delay": "Retard (min)", "period": "Période"})
                st.plotly_chart(fig, use_container_width=True)

            with tab2:
                fig = px.bar(df, x="period", y="cancellation_rate", color="layer",
                             barmode="group",
                             title="Taux d'Annulation par Mois (%)",
                             labels={"cancellation_rate": "Taux (%)", "period": "Période"})
                st.plotly_chart(fig, use_container_width=True)

            with tab3:
                fig = px.bar(df, x="period", y="total_flights", color="layer",
                             barmode="group",
                             title="Volume de Vols par Mois",
                             labels={"total_flights": "Nombre de vols", "period": "Période"})
                st.plotly_chart(fig, use_container_width=True)

    except Exception as e:
        st.error(f"Erreur de connexion à ClickHouse: {e}")
        st.info("Vérifiez que le pipeline a bien alimenté ClickHouse.")

# =============================================================
# PAGE 2: Airport Analysis
# =============================================================
elif page == "🏢 Analyse par Aéroport":
    st.header("Analyse par Aéroport d'Origine")

    try:
        df = query_df("SELECT * FROM merged_airport_kpis ORDER BY YEAR, MONTH, ORIGIN")

        if df.empty:
            st.warning("Aucune donnée aéroport disponible.")
        else:
            airports = sorted(df["ORIGIN"].unique())
            selected = st.multiselect("Sélectionnez les aéroports", airports,
                                      default=airports[:5] if len(airports) >= 5 else airports)

            if selected:
                filtered = df[df["ORIGIN"].isin(selected)]
                filtered["period"] = filtered["YEAR"].astype(str) + "-" + filtered["MONTH"].astype(str).str.zfill(2)

                # Comparison chart
                fig = px.bar(
                    filtered, x="ORIGIN", y="avg_arr_delay", color="layer",
                    barmode="group", facet_col="YEAR",
                    title="Retard Moyen par Aéroport — 2017 vs 2018",
                    labels={"avg_arr_delay": "Retard (min)", "ORIGIN": "Aéroport"}
                )
                st.plotly_chart(fig, use_container_width=True)

                # Top airports by delay
                st.subheader("Top 10 Aéroports — Plus de Retards")
                top_delay = (
                    df.groupby("ORIGIN")
                    .agg({"avg_arr_delay": "mean", "total_flights": "sum"})
                    .sort_values("avg_arr_delay", ascending=False)
                    .head(10)
                    .reset_index()
                )
                fig2 = px.bar(top_delay, x="ORIGIN", y="avg_arr_delay",
                              color="avg_arr_delay", color_continuous_scale="Reds",
                              title="Top 10 Aéroports par Retard Moyen")
                st.plotly_chart(fig2, use_container_width=True)

    except Exception as e:
        st.error(f"Erreur: {e}")

# =============================================================
# PAGE 3: Carrier Analysis
# =============================================================
elif page == "🛩️ Analyse par Compagnie":
    st.header("Analyse par Compagnie Aérienne")

    try:
        df = query_df("SELECT * FROM merged_carrier_kpis ORDER BY YEAR, MONTH, OP_CARRIER")

        if df.empty:
            st.warning("Aucune donnée compagnie disponible.")
        else:
            carriers = sorted(df["OP_CARRIER"].unique())
            selected = st.multiselect("Sélectionnez les compagnies", carriers,
                                      default=carriers[:5] if len(carriers) >= 5 else carriers)

            if selected:
                filtered = df[df["OP_CARRIER"].isin(selected)]

                fig = px.bar(
                    filtered, x="OP_CARRIER", y="avg_arr_delay", color="layer",
                    barmode="group", facet_col="YEAR",
                    title="Retard Moyen par Compagnie — 2017 vs 2018",
                    labels={"avg_arr_delay": "Retard (min)", "OP_CARRIER": "Compagnie"}
                )
                st.plotly_chart(fig, use_container_width=True)

                # Cancellation by carrier
                fig2 = px.bar(
                    filtered, x="OP_CARRIER", y="cancellation_rate", color="layer",
                    barmode="group", facet_col="YEAR",
                    title="Taux d'Annulation par Compagnie",
                    labels={"cancellation_rate": "Taux (%)", "OP_CARRIER": "Compagnie"}
                )
                st.plotly_chart(fig2, use_container_width=True)

    except Exception as e:
        st.error(f"Erreur: {e}")

# =============================================================
# PAGE 4: Route / Air Corridor Analysis
# =============================================================
elif page == "🔀 Couloirs Aériens":
    st.header("Efficacité des Couloirs Aériens (Batch 2017)")

    try:
        df = query_df("""
            SELECT ORIGIN, DEST, 
                   sum(total_flights) as total_flights,
                   avg(avg_arr_delay) as avg_arr_delay,
                   avg(efficiency_pct) as efficiency_pct,
                   avg(avg_distance) as avg_distance
            FROM batch_route_kpis
            GROUP BY ORIGIN, DEST
            ORDER BY total_flights DESC
            LIMIT 50
        """)

        if df.empty:
            st.warning("Aucune donnée de routes disponible.")
        else:
            df["route"] = df["ORIGIN"] + " → " + df["DEST"]

            col1, col2 = st.columns(2)

            with col1:
                fig = px.bar(df.head(20), x="route", y="avg_arr_delay",
                             color="efficiency_pct", color_continuous_scale="RdYlGn",
                             title="Top 20 Routes — Retard vs Efficacité")
                fig.update_xaxes(tickangle=45)
                st.plotly_chart(fig, use_container_width=True)

            with col2:
                fig = px.scatter(df, x="avg_distance", y="avg_arr_delay",
                                 size="total_flights", color="efficiency_pct",
                                 hover_data=["route"],
                                 color_continuous_scale="RdYlGn",
                                 title="Distance vs Retard (taille = volume)")
                st.plotly_chart(fig, use_container_width=True)

    except Exception as e:
        st.error(f"Erreur: {e}")

# =============================================================
# PAGE 5: SQL Explorer
# =============================================================
elif page == "🔍 SQL Explorer":
    st.header("SQL Explorer — Interrogez les données")
    st.markdown("""
    Exemples de requêtes :
    ```sql
    -- Comparer le retard moyen JFK en 2017 vs 2018
    SELECT YEAR, ORIGIN, avg(avg_arr_delay) as retard_moyen
    FROM merged_airport_kpis
    WHERE ORIGIN = 'JFK'
    GROUP BY YEAR, ORIGIN;
    
    -- Top 5 compagnies les plus ponctuelles en 2017
    SELECT OP_CARRIER, avg(delay_rate) as taux_retard
    FROM batch_carrier_kpis
    GROUP BY OP_CARRIER
    ORDER BY taux_retard ASC
    LIMIT 5;
    ```
    """)

    user_query = st.text_area("Entrez votre requête SQL :", height=150,
                              value="SELECT * FROM merged_monthly_kpis ORDER BY YEAR, MONTH LIMIT 50")

    if st.button("Exécuter 🚀"):
        try:
            result = query_df(user_query)
            st.dataframe(result, use_container_width=True)
            st.success(f"{len(result)} lignes retournées")
        except Exception as e:
            st.error(f"Erreur SQL: {e}")

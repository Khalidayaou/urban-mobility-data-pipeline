import os
import pandas as pd
import plotly.express as px
import psycopg2
import streamlit as st

st.set_page_config(
    page_title="NYC Urban Mobility Analytics",
    page_icon="🚲",
    layout="wide",
)

@st.cache_data(ttl=600)
def load_data():
    conn = psycopg2.connect(
        host=os.getenv("POSTGRES_HOST", "localhost"),
        port=5432,
        dbname="mobility_db",
        user="admin",
        password="password",
    )
    kpis_df = pd.read_sql("SELECT * FROM analytics_analytics.mart_mobility_kpis;", conn)
    stations_df = pd.read_sql("SELECT * FROM analytics_analytics.mart_top_stations LIMIT 25;", conn)
    conn.close()
    return kpis_df, stations_df

st.title("🚲 NYC Urban Mobility — CitiBike Analytics Dashboard")
st.markdown("Pipeline Data Engineering End-to-End : **Kestra → Data Lake → dltHub → PostgreSQL → dbt → Streamlit**")

try:
    kpis, top_stations = load_data()
except Exception as e:
    st.error(f"Erreur de connexion à PostgreSQL : {e}")
    st.stop()

# Filtres latéraux
st.sidebar.header("Filtres analytiques")
user_types = st.sidebar.multiselect(
    "Type d'usager",
    options=kpis["user_type"].unique(),
    default=list(kpis["user_type"].unique()),
)
bike_types = st.sidebar.multiselect(
    "Type de vélo",
    options=kpis["rideable_type"].unique(),
    default=list(kpis["rideable_type"].unique()),
)

filtered = kpis[(kpis["user_type"].isin(user_types)) & (kpis["rideable_type"].isin(bike_types))]

# KPIs principaux
total_trips = int(filtered["total_trips"].sum())
avg_duration = round((filtered["total_duration_minutes"].sum() / max(total_trips, 1)), 2)
total_hours = int(filtered["total_duration_minutes"].sum() / 60)

col1, col2, col3 = st.columns(3)
col1.metric("Total des trajets", f"{total_trips:,}".replace(",", " "))
col2.metric("Durée moyenne d'un trajet", f"{avg_duration} min")
col3.metric("Temps cumulé sur le réseau", f"{total_hours:,} h".replace(",", " "))

st.divider()

# Graphiques ligne 1 : Tendances quotidiennes et heures de pointe
c1, c2 = st.columns(2)

with c1:
    daily = filtered.groupby(["trip_date", "user_type"], as_index=False)["total_trips"].sum()
    fig_daily = px.line(
        daily,
        x="trip_date",
        y="total_trips",
        color="user_type",
        title="Évolution quotidienne des trajets (Member vs Casual)",
        labels={"trip_date": "Date", "total_trips": "Nombre de trajets", "user_type": "Usager"},
    )
    st.plotly_chart(fig_daily, use_container_width=True)

with c2:
    hourly = filtered.groupby(["hour_of_day", "rideable_type"], as_index=False)["total_trips"].sum()
    fig_hourly = px.bar(
        hourly,
        x="hour_of_day",
        y="total_trips",
        color="rideable_type",
        title="Heures de pointe par type de vélo",
        labels={"hour_of_day": "Heure de la journée (0-23h)", "total_trips": "Trajets", "rideable_type": "Vélo"},
    )
    st.plotly_chart(fig_hourly, use_container_width=True)

st.divider()

# Graphiques ligne 2 : Top stations et carte géographique
c3, c4 = st.columns(2)

with c3:
    fig_stations = px.bar(
        top_stations.head(10).sort_values("total_departures"),
        x="total_departures",
        y="station_name",
        orientation="h",
        title="Top 10 des stations de départ les plus fréquentées",
        labels={"total_departures": "Départs", "station_name": "Station"},
    )
    st.plotly_chart(fig_stations, use_container_width=True)

with c4:
    st.subheader("Carte des 25 principales stations (NYC)")
    map_df = top_stations.dropna(subset=["latitude", "longitude"]).rename(
        columns={"latitude": "lat", "longitude": "lon"}
    )
    st.map(map_df, size="total_departures")
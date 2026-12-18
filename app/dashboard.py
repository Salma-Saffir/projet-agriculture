from datetime import datetime
import io
import os
import boto3
import pandas as pd
import streamlit as st
from botocore.exceptions import ClientError, EndpointConnectionError

st.set_page_config(
    page_title="ISSE-12 | Agriculture de Précision",
    page_icon="🌱",
    layout="wide",
)

st.title("🌱 Dashboard Agriculture de Précision — Couche Gold")
st.caption("Pipeline Lakehouse : MQTT → Kafka → Spark / Hudi / MLlib → MinIO Gold → Dashboard")

MINIO_ENDPOINT = os.getenv("MINIO_ENDPOINT", "http://127.0.0.1:9000")
MINIO_ACCESS_KEY = os.getenv("MINIO_ACCESS_KEY", "minioadmin")
MINIO_SECRET_KEY = os.getenv("MINIO_SECRET_KEY", "minioadmin")
GOLD_BUCKET = "gold"
GOLD_PREFIX = "parcelles_gold_dashboard/"
SEUIL_IRRIGATION = 49.0


@st.cache_data(ttl=15)
def load_gold_data() -> tuple[pd.DataFrame, str]:
    """Lit l'export Parquet Gold (généré depuis la table Hudi) depuis MinIO."""
    s3 = boto3.client(
        "s3",
        endpoint_url=MINIO_ENDPOINT,
        aws_access_key_id=MINIO_ACCESS_KEY,
        aws_secret_access_key=MINIO_SECRET_KEY,
    )
    paginator = s3.get_paginator("list_objects_v2")
    try:
        parquet_keys = [
            obj["Key"]
            for page in paginator.paginate(Bucket=GOLD_BUCKET, Prefix=GOLD_PREFIX)
            for obj in page.get("Contents", [])
            if obj["Key"].endswith(".parquet")
        ]
    except (EndpointConnectionError, ClientError):
        return pd.DataFrame(), datetime.now().strftime("%H:%M:%S")

    if not parquet_keys:
        return pd.DataFrame(), datetime.now().strftime("%H:%M:%S")

    frames = []
    for key in parquet_keys:
        response = s3.get_object(Bucket=GOLD_BUCKET, Key=key)
        frames.append(pd.read_parquet(io.BytesIO(response["Body"].read())))

    df = pd.concat(frames, ignore_index=True)
    if "date" in df.columns:
        df["date"] = pd.to_datetime(df["date"])
    return df, datetime.now().strftime("%H:%M:%S")


col_btn, col_time = st.columns([1.5, 5])
with col_btn:
    if st.button("🔄 Actualiser les données"):
        st.cache_data.clear()
        st.toast("Données rechargées depuis MinIO Gold !", icon="✅")

df_gold, last_updated = load_gold_data()

with col_time:
    st.caption(f"🕒 Dernière lecture depuis MinIO : **{last_updated}** (cache TTL : 15s)")

if df_gold.empty:
    st.warning(
        "Export Gold introuvable : vérifiez que MinIO est démarré, "
        "puis lancez le DAG Airflow pour générer `s3a://gold/parcelles_gold_dashboard/`."
    )
    st.stop()

st.sidebar.header("🔎 Filtres d'analyse")
all_parcels = sorted(df_gold["parcel_id"].unique().tolist())
selected_parcels = st.sidebar.multiselect("Parcelles", options=all_parcels, default=all_parcels)
all_crops = sorted(df_gold["recommended_crop"].unique().tolist())
selected_crops = st.sidebar.multiselect("Cultures recommandées", options=all_crops, default=all_crops)

df_filtered = df_gold[
    df_gold["parcel_id"].isin(selected_parcels)
    & df_gold["recommended_crop"].isin(selected_crops)
].sort_values(["parcel_id", "date"])

if df_filtered.empty:
    st.info("Aucune parcelle ne correspond aux filtres sélectionnés.")
    st.stop()

st.subheader("📌 Indicateurs Globaux")
st.caption("Moyennes calculées sur les lignes Gold affichées après filtrage.")
k1, k2, k3, k4 = st.columns(4)
k1.metric("Parcelles affichées", df_filtered["parcel_id"].nunique())
k2.metric("Humidité du sol moy. (%)", f"{df_filtered['soil_moisture_pct'].mean():.2f} %")
k3.metric("Température moy. (°C)", f"{df_filtered['temperature'].mean():.2f} °C")
k4.metric("pH moyen du sol", f"{df_filtered['ph'].mean():.2f}")
st.divider()

st.subheader("🌾 Recommandation actuelle par parcelle (dernière mesure)")
st.caption(
    "Culture recommandée par le modèle MLlib à la date la plus récente de chaque parcelle. "
    f"Irrigation conseillée si l'humidité du sol est inférieure à {SEUIL_IRRIGATION:.0f} %."
)
df_latest = (
    df_filtered.sort_values("date")
    .groupby("parcel_id", as_index=False)
    .tail(1)
    .sort_values("parcel_id")
)
cols = st.columns(min(4, max(1, len(df_latest))))
for idx, (_, row) in enumerate(df_latest.iterrows()):
    etat_eau = "⚠️ Irrigation conseillée" if row["soil_moisture_pct"] < SEUIL_IRRIGATION else "✅ Humidité optimale"
    with cols[idx % len(cols)]:
        st.info(
            f"**Parcelle {row['parcel_id']}** — `{str(row['date'])[:10]}`\n\n"
            f"🌱 Culture MLlib : **{row['recommended_crop']}**\n\n"
            f"💧 Sol : `{row['soil_moisture_pct']}%` ({etat_eau})\n\n"
            f"🧪 pH : `{row['ph']}` | 🌡️ `{row['temperature']}°C`"
        )
st.divider()

st.subheader("🗺️ Carte des parcelles")
st.caption("Grille des parcelles : vert = humidité optimale, rouge = irrigation conseillée.")
map_cols = st.columns(2)
for idx, (_, row) in enumerate(df_latest.iterrows()):
    alerte = row["soil_moisture_pct"] < SEUIL_IRRIGATION
    couleur = "#7f1d1d" if alerte else "#14532d"
    etat = "⚠️ Irrigation conseillée" if alerte else "✅ Humidité optimale"
    with map_cols[idx % 2]:
        st.markdown(
            f"""
            <div style="background:{couleur};border-radius:12px;padding:24px;margin-bottom:12px;text-align:center;color:white">
              <h2 style="margin:0">{row['parcel_id']}</h2>
              <p style="margin:6px 0">🌱 {row['recommended_crop']}</p>
              <p style="margin:6px 0">💧 Sol : {row['soil_moisture_pct']}%</p>
              <p style="margin:0">{etat}</p>
            </div>
            """,
            unsafe_allow_html=True,
        )
st.divider()

st.subheader("📈 Analyse comparative des parcelles")
st.caption("Valeurs moyennes par parcelle sur les dates affichées.")
chart_df = df_filtered.groupby("parcel_id", as_index=True)[
    ["N", "P", "K", "soil_moisture_pct", "humidity", "temperature"]
].mean()
c1, c2 = st.columns(2)
with c1:
    st.markdown("**Nutriments du sol (Azote N, Phosphore P, Potassium K)**")
    st.bar_chart(chart_df[["N", "P", "K"]], width="stretch")
with c2:
    st.markdown("**Humidité du sol (%), Humidité air (%) & Température (°C)**")
    st.bar_chart(chart_df[["soil_moisture_pct", "humidity", "temperature"]], width="stretch")
st.divider()

st.subheader("📉 Tendances dans le temps")
st.caption("Évolution de l'humidité du sol par parcelle entre les dates disponibles dans Gold.")
trend_df = df_filtered.pivot_table(index="date", columns="parcel_id", values="soil_moisture_pct")
st.line_chart(trend_df, width="stretch")
st.divider()

st.subheader("📊 Données agrégées par parcelle (Couche Gold)")
st.caption("Une ligne par parcelle et par date, clé Gold : parcel_id + date.")
st.dataframe(df_filtered, width="stretch")
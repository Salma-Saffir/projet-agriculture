import io
import boto3
import pandas as pd
import streamlit as st

# Configuration de la page Streamlit
st.set_page_config(
    page_title="ISSE-12 | Agriculture de Précision",
    page_icon="🌱",
    layout="wide",
)

st.title("🌱 Dashboard Agriculture de Précision — Couche Gold")
st.caption("Pipeline Lakehouse : MQTT → Kafka → Spark / Hudi / MLlib → MinIO Gold")

# Paramètres de connexion à MinIO (API compatible S3)
MINIO_ENDPOINT = "http://localhost:9000"
MINIO_ACCESS_KEY = "minioadmin"
MINIO_SECRET_KEY = "minioadmin"
GOLD_BUCKET = "gold"
GOLD_PREFIX = "parcelles_gold/"


@st.cache_data(ttl=15)
def load_gold_data() -> pd.DataFrame:
    """Lit les fichiers Parquet de la couche Gold depuis MinIO."""
    s3 = boto3.client(
        "s3",
        endpoint_url=MINIO_ENDPOINT,
        aws_access_key_id=MINIO_ACCESS_KEY,
        aws_secret_access_key=MINIO_SECRET_KEY,
    )

    paginator = s3.get_paginator("list_objects_v2")
    parquet_keys = [
        obj["Key"]
        for page in paginator.paginate(Bucket=GOLD_BUCKET, Prefix=GOLD_PREFIX)
        for obj in page.get("Contents", [])
        if obj["Key"].endswith(".parquet")
    ]

    if not parquet_keys:
        return pd.DataFrame()

    frames = []
    for key in parquet_keys:
        response = s3.get_object(Bucket=GOLD_BUCKET, Key=key)
        frames.append(pd.read_parquet(io.BytesIO(response["Body"].read())))

    df = pd.concat(frames, ignore_index=True)
    if "date" in df.columns:
        df["date"] = pd.to_datetime(df["date"])
    return df


if st.button("🔄 Actualiser les données"):
    st.cache_data.clear()

df_gold = load_gold_data()

if df_gold.empty:
    st.warning("Aucune donnée trouvée dans la couche Gold (`s3a://gold/parcelles_gold/`).")
    st.stop()

st.subheader("📊 Données agrégées par parcelle (Couche Gold)")
st.dataframe(df_gold.sort_values(["date", "parcel_id"]), use_container_width=True)
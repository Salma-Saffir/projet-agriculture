import os
import re

from pyspark.sql import SparkSession
from pyspark.sql.functions import col, concat_ws, count, countDistinct, max as spark_max, min as spark_min, sum as spark_sum, to_date, when


def existing_minio_config():
    """Reuse the MinIO settings already present in the project's own script.

    This avoids copying credential values into this inspection script.
    """
    path = "/opt/spark/work-dir/app/process_silver_gold.py"
    with open(path, "r", encoding="utf-8") as f:
        text = f.read()

    def find(key):
        match = re.search(rf'"{re.escape(key)}"\s*,\s*"([^"]+)"', text)
        if not match:
            raise RuntimeError(f"Configuration introuvable dans process_silver_gold.py : {key}")
        return match.group(1)

    return {
        "spark.hadoop.fs.s3a.endpoint": find("spark.hadoop.fs.s3a.endpoint"),
        "spark.hadoop.fs.s3a.access.key": os.environ.get(
            "MINIO_ACCESS_KEY", find("spark.hadoop.fs.s3a.access.key")
        ),
        "spark.hadoop.fs.s3a.secret.key": os.environ.get(
            "MINIO_SECRET_KEY", find("spark.hadoop.fs.s3a.secret.key")
        ),
    }


builder = (
    SparkSession.builder.appName("ISSE12-Inspect-Task3-Gold-ReadOnly")
    .config("spark.serializer", "org.apache.spark.serializer.KryoSerializer")
    .config("spark.sql.extensions", "org.apache.spark.sql.hudi.HoodieSparkSessionExtension")
    .config("spark.sql.catalog.spark_catalog", "org.apache.spark.sql.hudi.catalog.HoodieCatalog")
    .config("spark.hadoop.fs.s3a.path.style.access", "true")
    .config("spark.hadoop.fs.s3a.impl", "org.apache.hadoop.fs.s3a.S3AFileSystem")
)
for key, value in existing_minio_config().items():
    builder = builder.config(key, value)

spark = builder.getOrCreate()
spark.sparkContext.setLogLevel("WARN")

print("\n================ TASK 3 : PREDICTIONS DAILY ================")
df_pred_raw = spark.read.parquet("s3a://task3-output/predictions/daily/")
print("Schema Task 3 :")
df_pred_raw.printSchema()
print("Nombre de lignes Task 3 :", df_pred_raw.count())
print("Apercu Task 3 :")
df_pred_raw.show(10, truncate=False)

# Normalise only the date type for key comparison. No data is written.
df_pred = df_pred_raw.withColumn("date", to_date(col("date"))).withColumn(
    "gold_key", concat_ws("_", col("parcel_id"), col("date").cast("string"))
)

print("Valeurs nulles par colonne Task 3 :")
df_pred_raw.select(
    [spark_sum(when(col(c).isNull(), 1).otherwise(0)).alias(c) for c in df_pred_raw.columns]
).show(truncate=False)

pred_keys = df_pred.groupBy("parcel_id", "date").agg(count("*").alias("n"))
print("Cles parcel_id+date distinctes Task 3 :", pred_keys.count())
print("Cles en double Task 3 :", pred_keys.filter(col("n") > 1).count())
pred_keys.filter(col("n") > 1).show(20, truncate=False)
print("Parcelles Task 3 :")
df_pred.groupBy("parcel_id").agg(
    count("*").alias("lignes"),
    spark_min("date").alias("date_min"),
    spark_max("date").alias("date_max"),
).orderBy("parcel_id").show(truncate=False)
print("Recommended crop Task 3 :")
df_pred.groupBy("recommended_crop").count().orderBy(col("count").desc()).show(truncate=False)

print("\n================ GOLD HUDI ACTUEL ================")
df_gold = spark.read.format("hudi").load("s3a://gold/parcelles_gold_hudi")
print("Schema Gold :")
df_gold.printSchema()
print("Nombre de lignes Gold :", df_gold.count())
print("Apercu Gold :")
df_gold.orderBy("parcel_id", "date").show(10, truncate=False)

# Ignore Hudi metadata columns when comparing business columns.
gold_business_cols = [c for c in df_gold.columns if not c.startswith("_hoodie_")]
print("Colonnes metier Gold :", gold_business_cols)
print("Valeurs nulles par colonne metier Gold :")
df_gold.select(
    [spark_sum(when(col(c).isNull(), 1).otherwise(0)).alias(c) for c in gold_business_cols]
).show(truncate=False)

gold_keys = df_gold.groupBy("parcel_id", "date").agg(count("*").alias("n"))
print("Cles parcel_id+date distinctes Gold :", gold_keys.count())
print("Cles en double Gold :", gold_keys.filter(col("n") > 1).count())
gold_keys.filter(col("n") > 1).show(20, truncate=False)
print("Parcelles Gold :")
df_gold.groupBy("parcel_id").agg(
    count("*").alias("lignes"),
    countDistinct("gold_key").alias("gold_key_distinctes"),
    spark_min("date").alias("date_min"),
    spark_max("date").alias("date_max"),
).orderBy("parcel_id").show(truncate=False)
print("Recommended crop Gold :")
df_gold.groupBy("recommended_crop").count().orderBy(col("count").desc()).show(truncate=False)

print("\n================ COMPARAISON DES SCHEMAS ================")
pred_types = dict(df_pred.dtypes)
gold_types = dict(df_gold.dtypes)
for c in gold_business_cols:
    print(f"{c}: Gold={gold_types.get(c)} | Task3={pred_types.get(c, 'ABSENTE')}")
print(
    "Colonnes Task 3 hors Gold :",
    [c for c in df_pred_raw.columns if c not in gold_business_cols],
)

print("\n================ COMPARAISON DES CLES ================")
pred_key_set = df_pred.select("parcel_id", "date").dropDuplicates()
gold_key_set = df_gold.select("parcel_id", "date").dropDuplicates()
common = pred_key_set.join(gold_key_set, ["parcel_id", "date"], "inner")
new_keys = pred_key_set.join(gold_key_set, ["parcel_id", "date"], "left_anti")
print("Cles Task 3 deja presentes dans Gold :", common.count())
print("Nouvelles cles Task 3 absentes de Gold :", new_keys.count())
print("Exemples de nouvelles cles :")
new_keys.orderBy("parcel_id", "date").show(20, truncate=False)

print("\nINSPECTION TERMINEE : aucune ecriture n'a ete effectuee.")
spark.stop()

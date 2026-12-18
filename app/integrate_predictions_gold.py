"""Integrate only the new Task 3 predictions (2026-12-14) into Hudi Gold.

Safety rules implemented here:
- Member 3 (Spark/MLlib) output is read only; it is never modified.
- Only predictions dated 2026-12-14 are selected.
- The extra Task 3 column `timestamp` is dropped before writing.
- Existing Gold rows dated 2026-12-06 must remain exactly unchanged.
- Hudi operation is `upsert` with mode `append`; `overwrite` is never used.
- The script aborts before writing if any safety check fails.
- Re-running after a successful integration performs verification only.
"""

import os
import re

from pyspark.sql import SparkSession
from pyspark.sql.functions import col, concat_ws, count, to_date, when, sum as spark_sum


TARGET_DATE = "2026-12-14"
EXPECTED_PARCELS = {"P1", "P2", "P3", "P4"}
GOLD_COLUMNS = [
    "date",
    "N",
    "P",
    "K",
    "temperature",
    "humidity",
    "ph",
    "rainfall",
    "soil_moisture_pct",
    "recommended_crop",
    "gold_key",
    "parcel_id",
]
BUSINESS_COLUMNS = [c for c in GOLD_COLUMNS if c != "gold_key"]


def existing_minio_config():
    """Reuse MinIO settings from the project's existing script.

    This avoids copying credential values into this file.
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


def rows_by_key(df):
    return {
        (row["parcel_id"], str(row["date"])): {c: row[c] for c in BUSINESS_COLUMNS}
        for row in df.select(*BUSINESS_COLUMNS).collect()
    }


builder = (
    SparkSession.builder.appName("ISSE12-Integrate-Task3-2026-12-14-Gold")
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

try:
    print("\n================ SELECTION TASK 3 DU 2026-12-14 ================")
    df_pred_raw = spark.read.parquet("s3a://task3-output/predictions/daily/")
    df_pred = (
        df_pred_raw.withColumn("date", to_date(col("date")))
        .filter(col("date").cast("string") == TARGET_DATE)
        .withColumn("gold_key", concat_ws("_", col("parcel_id"), col("date").cast("string")))
        .select(*GOLD_COLUMNS)  # `timestamp` is intentionally dropped here
    )

    pred_count = df_pred.count()
    parcels = {row["parcel_id"] for row in df_pred.select("parcel_id").collect()}
    duplicate_keys = (
        df_pred.groupBy("parcel_id", "date").agg(count("*").alias("n")).filter(col("n") > 1).count()
    )
    null_total = (
        df_pred.select(
            [spark_sum(when(col(c).isNull(), 1).otherwise(0)).alias(c) for c in GOLD_COLUMNS]
        )
        .collect()[0]
        .asDict()
    )

    print("Lignes Task 3 selectionnees :", pred_count)
    print("Parcelles selectionnees :", sorted(parcels))
    print("Cles en double :", duplicate_keys)
    print("Valeurs nulles :", null_total)
    df_pred.orderBy("parcel_id").show(truncate=False)

    if pred_count != 4 or parcels != EXPECTED_PARCELS:
        raise RuntimeError("Selection invalide : exactement P1, P2, P3 et P4 sont attendues.")
    if duplicate_keys != 0:
        raise RuntimeError("Selection invalide : cles parcel_id+date en double.")
    if any(value != 0 for value in null_total.values()):
        raise RuntimeError("Selection invalide : valeurs nulles detectees.")

    print("\n================ GOLD AVANT INTEGRATION ================")
    df_gold_before = spark.read.format("hudi").load("s3a://gold/parcelles_gold_hudi")
    gold_before_count = df_gold_before.count()
    before_rows = rows_by_key(df_gold_before)
    print("Lignes Gold avant :", gold_before_count)
    df_gold_before.select(*GOLD_COLUMNS).orderBy("date", "parcel_id").show(truncate=False)

    pred_rows = rows_by_key(df_pred)
    overlap = set(pred_rows) & set(before_rows)

    if overlap:
        # Safe idempotence: a second run verifies and writes nothing.
        if overlap == set(pred_rows) and all(before_rows[k] == pred_rows[k] for k in overlap):
            print("Les 4 lignes du 2026-12-14 sont deja integrees a l'identique.")
            print("Aucune ecriture supplementaire ne sera effectuee.")
        else:
            raise RuntimeError(
                f"Integration refusee : chevauchement partiel ou valeurs differentes pour {sorted(overlap)}"
            )
    else:
        if gold_before_count != 4:
            raise RuntimeError(
                f"Etat Gold inattendu avant integration : {gold_before_count} lignes au lieu de 4."
            )

        hudi_gold_options = {
            "hoodie.table.name": "parcelles_gold_hudi",
            "hoodie.datasource.write.recordkey.field": "gold_key",
            "hoodie.datasource.write.partitionpath.field": "parcel_id",
            "hoodie.datasource.write.precombine.field": "date",
            "hoodie.datasource.write.operation": "upsert",
            "hoodie.datasource.write.table.type": "COPY_ON_WRITE",
        }

        print("\n================ UPSERT HUDI (APPEND, JAMAIS OVERWRITE) ================")
        (
            df_pred.write.format("hudi")
            .options(**hudi_gold_options)
            .mode("append")
            .save("s3a://gold/parcelles_gold_hudi")
        )
        print("UPSERT termine.")

    print("\n================ VERIFICATION GOLD APRES INTEGRATION ================")
    df_gold_after = spark.read.format("hudi").load("s3a://gold/parcelles_gold_hudi")
    after_rows = rows_by_key(df_gold_after)
    after_count = df_gold_after.count()
    unique_keys = df_gold_after.select("parcel_id", "date").dropDuplicates().count()
    duplicate_after = (
        df_gold_after.groupBy("parcel_id", "date")
        .agg(count("*").alias("n"))
        .filter(col("n") > 1)
        .count()
    )

    print("Lignes Gold apres :", after_count)
    print("Cles uniques parcel_id+date :", unique_keys)
    print("Cles en double apres :", duplicate_after)
    df_gold_after.select(*GOLD_COLUMNS).orderBy("date", "parcel_id").show(truncate=False)

    if after_count != 8 or unique_keys != 8 or duplicate_after != 0:
        raise RuntimeError("Verification echouee : Gold doit contenir 8 lignes et 8 cles uniques.")

    # Every row that existed before must still exist with exactly the same values.
    for key, old_values in before_rows.items():
        if after_rows.get(key) != old_values:
            raise RuntimeError(f"Ancienne ligne Gold modifiee ou absente : {key}")
    print("Anciennes lignes Gold verifiees : valeurs inchangees.")

    # Every selected Task 3 row must now be present with exactly the same values.
    for key, pred_values in pred_rows.items():
        if after_rows.get(key) != pred_values:
            raise RuntimeError(f"Nouvelle ligne Task 3 absente ou differente dans Gold : {key}")
    print("Nouvelles lignes du 2026-12-14 verifiees dans Gold.")
    print("\nINTEGRATION REUSSIE : Gold contient 8 lignes, sans overwrite.")
finally:
    spark.stop()

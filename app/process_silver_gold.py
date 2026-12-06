from pyspark.sql import SparkSession
from pyspark.sql.functions import col, to_date, avg, round as spark_round, concat_ws, when
from pyspark.ml import Pipeline
from pyspark.ml.feature import VectorAssembler, StringIndexer, IndexToString
from pyspark.ml.classification import RandomForestClassifier

spark = SparkSession.builder \
    .appName("ISSE12-Bronze-Silver-Gold-ML") \
    .config("spark.serializer", "org.apache.spark.serializer.KryoSerializer") \
    .config("spark.sql.extensions", "org.apache.spark.sql.hudi.HoodieSparkSessionExtension") \
    .config("spark.sql.catalog.spark_catalog", "org.apache.spark.sql.hudi.catalog.HoodieCatalog") \
    .config("spark.hadoop.fs.s3a.endpoint", "http://minio:9000") \
    .config("spark.hadoop.fs.s3a.access.key", "minioadmin") \
    .config("spark.hadoop.fs.s3a.secret.key", "minioadmin") \
    .config("spark.hadoop.fs.s3a.path.style.access", "true") \
    .config("spark.hadoop.fs.s3a.impl", "org.apache.hadoop.fs.s3a.S3AFileSystem") \
    .getOrCreate()

spark.sparkContext.setLogLevel("WARN")

# 1. BRONZE -> SILVER (HUDI)
df_bronze = spark.read.json("s3a://bronze/sol/*.json")

df_silver = df_bronze \
    .dropna(subset=["parcel_id", "timestamp", "N", "P", "K", "ph", "temperature_c", "air_humidity_pct", "rainfall_mm"]) \
    .filter((col("ph").between(3.0, 10.0)) & (col("air_humidity_pct").between(0, 100))) \
    .withColumn("record_key", concat_ws("_", col("parcel_id"), col("timestamp"))) \
    .dropDuplicates(["record_key"])

hudi_silver_options = {
    "hoodie.table.name": "sol_silver",
    "hoodie.datasource.write.recordkey.field": "record_key",
    "hoodie.datasource.write.partitionpath.field": "parcel_id",
    "hoodie.datasource.write.precombine.field": "timestamp",
    "hoodie.datasource.write.operation": "upsert",
    "hoodie.datasource.write.table.type": "COPY_ON_WRITE"
}

df_silver.write.format("hudi") \
    .options(**hudi_silver_options) \
    .mode("overwrite") \
    .save("s3a://silver/sol_silver")

print("Silver Hudi rempli avec succes !")

# 2. ENTRAINEMENT MLLIB SUR LES DONNEES DE SIMULATION (Silver)
df_train_base = spark.read.format("hudi").load("s3a://silver/sol_silver") \
    .withColumnRenamed("temperature_c", "temperature") \
    .withColumnRenamed("air_humidity_pct", "humidity") \
    .withColumnRenamed("rainfall_mm", "rainfall") \
    .withColumn(
        "label",
        when((col("rainfall") > 150) & (col("humidity") > 75), "Riz")
        .when((col("N") > 85) & (col("temperature") >= 22), "Coton")
        .when((col("K") > 90) & (col("ph") < 6.5), "Agrumes")
        .when((col("temperature") < 20) & (col("humidity") < 60), "Ble")
        .otherwise("Mais")
    )

feature_cols = ["N", "P", "K", "temperature", "humidity", "ph", "rainfall"]
indexer = StringIndexer(inputCol="label", outputCol="labelIndex", handleInvalid="keep").fit(df_train_base)
assembler = VectorAssembler(inputCols=feature_cols, outputCol="features", handleInvalid="skip")
rf = RandomForestClassifier(labelCol="labelIndex", featuresCol="features", numTrees=30, maxDepth=6, seed=42)
converter = IndexToString(inputCol="prediction", outputCol="recommended_crop", labels=indexer.labels)

pipeline = Pipeline(stages=[indexer, assembler, rf, converter])
model = pipeline.fit(df_train_base)
model.write().overwrite().save("s3a://models/crop_rf_model")

print("Modele MLlib entraine sur simulation et sauvegarde dans s3a://models/crop_rf_model !")

# 3. SILVER -> GOLD : Agregation par parcelle/date + Prediction
df_gold_agg = spark.read.format("hudi").load("s3a://silver/sol_silver") \
    .withColumn("date", to_date(col("timestamp"))) \
    .groupBy("parcel_id", "date") \
    .agg(
        spark_round(avg("N"), 2).alias("N"),
        spark_round(avg("P"), 2).alias("P"),
        spark_round(avg("K"), 2).alias("K"),
        spark_round(avg("temperature_c"), 2).alias("temperature"),
        spark_round(avg("air_humidity_pct"), 2).alias("humidity"),
        spark_round(avg("ph"), 2).alias("ph"),
        spark_round(avg("rainfall_mm"), 2).alias("rainfall"),
        spark_round(avg("soil_moisture_pct"), 2).alias("soil_moisture_pct")
    )

df_gold_pred = model.transform(df_gold_agg) \
    .select("parcel_id", "date", "N", "P", "K", "temperature", "humidity", "ph", "rainfall", "soil_moisture_pct", "recommended_crop") \
    .withColumn("gold_key", concat_ws("_", col("parcel_id"), col("date").cast("string")))

hudi_gold_options = {
    "hoodie.table.name": "parcelles_gold_hudi",
    "hoodie.datasource.write.recordkey.field": "gold_key",
    "hoodie.datasource.write.partitionpath.field": "parcel_id",
    "hoodie.datasource.write.precombine.field": "date",
    "hoodie.datasource.write.operation": "upsert",
    "hoodie.datasource.write.table.type": "COPY_ON_WRITE"
}

df_gold_pred.write.format("hudi") \
    .options(**hudi_gold_options) \
    .mode("overwrite") \
    .save("s3a://gold/parcelles_gold_hudi")

df_gold_pred.write.mode("overwrite").parquet("s3a://gold/parcelles_gold/")

print("Gold Hudi + Parquet remplis avec succes !")
df_gold_pred.show(truncate=False)

spark.stop()

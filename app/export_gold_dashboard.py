from pyspark.sql import SparkSession

spark = SparkSession.builder \
    .appName("ISSE12-Export-Gold-Dashboard") \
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

GOLD_COLUMNS = [
    "parcel_id", "date", "N", "P", "K", "temperature", "humidity",
    "ph", "rainfall", "soil_moisture_pct", "recommended_crop", "gold_key",
]

df_gold = spark.read.format("hudi").load("s3a://gold/parcelles_gold_hudi") \
    .select(*GOLD_COLUMNS) \
    .orderBy("date", "parcel_id")

print("Lignes Gold exportees :", df_gold.count())
df_gold.show(truncate=False)

df_gold.write.mode("overwrite").parquet("s3a://gold/parcelles_gold_dashboard/")
print("Export dashboard termine : s3a://gold/parcelles_gold_dashboard/")

spark.stop()
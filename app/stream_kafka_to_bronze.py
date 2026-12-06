from pyspark.sql import SparkSession
from pyspark.sql.functions import from_json, col
from pyspark.sql.types import StructType, StructField, StringType, DoubleType

spark = SparkSession.builder \
    .appName("ISSE12-Kafka-To-Bronze") \
    .config("spark.hadoop.fs.s3a.endpoint", "http://minio:9000") \
    .config("spark.hadoop.fs.s3a.access.key", "minioadmin") \
    .config("spark.hadoop.fs.s3a.secret.key", "minioadmin") \
    .config("spark.hadoop.fs.s3a.path.style.access", "true") \
    .config("spark.hadoop.fs.s3a.impl", "org.apache.hadoop.fs.s3a.S3AFileSystem") \
    .getOrCreate()

spark.sparkContext.setLogLevel("WARN")

schema = StructType([
    StructField("parcel_id", StringType(), True),
    StructField("timestamp", StringType(), True),
    StructField("N", DoubleType(), True),
    StructField("P", DoubleType(), True),
    StructField("K", DoubleType(), True),
    StructField("ph", DoubleType(), True),
    StructField("temperature_c", DoubleType(), True),
    StructField("air_humidity_pct", DoubleType(), True),
    StructField("rainfall_mm", DoubleType(), True),
    StructField("soil_moisture_pct", DoubleType(), True),
])

df_kafka = spark.readStream \
    .format("kafka") \
    .option("kafka.bootstrap.servers", "kafka:9092") \
    .option("subscribe", "sol") \
    .option("startingOffsets", "earliest") \
    .load()

df_parsed = df_kafka.select(
    from_json(col("value").cast("string"), schema).alias("data")
).select("data.*")

query = df_parsed.writeStream \
    .format("json") \
    .outputMode("append") \
    .option("path", "s3a://bronze/sol/") \
    .option("checkpointLocation", "s3a://bronze/_checkpoints/sol/") \
    .trigger(processingTime="10 seconds") \
    .start()

query.awaitTermination()    
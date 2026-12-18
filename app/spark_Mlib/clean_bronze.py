
from pyspark.sql import SparkSession
from pyspark.sql.functions import (
    col,
    trim,
    length,
    to_timestamp,
    concat_ws
)
from pyspark.sql.types import (
    StructType,
    StructField,
    StringType,
    DoubleType,
    LongType
)


BRONZE_PATH = "s3a://bronze/sol/*.json"
OUTPUT_PATH = "s3a://task3-output"


def create_spark_session():
    return (
        SparkSession.builder
        .appName("ISSE12-Task3-Cleaning")
        .config("spark.hadoop.fs.s3a.endpoint", "http://minio:9000")
        .config("spark.hadoop.fs.s3a.access.key", "minioadmin")
        .config("spark.hadoop.fs.s3a.secret.key", "minioadmin")
        .config("spark.hadoop.fs.s3a.path.style.access", "true")
        .config("spark.hadoop.fs.s3a.connection.ssl.enabled", "false")
        .config(
            "spark.hadoop.fs.s3a.impl",
            "org.apache.hadoop.fs.s3a.S3AFileSystem"
        )
        .config("spark.sql.shuffle.partitions", "4")
        .getOrCreate()
    )


def main():

    spark = create_spark_session()
    spark.sparkContext.setLogLevel("WARN")

    # 1. Define the measurements schema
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
        StructField("_corrupt_record", StringType(), True)
    ])

    # 2. Read Bronze JSON files from MinIO
    print("\n===== READING BRONZE DATA =====")

    raw_df = (
        spark.read
        .schema(schema)
        .option("mode", "PERMISSIVE")
        .json(BRONZE_PATH)
        .cache()
    )

    raw_count = raw_df.count()
    print("Raw records:", raw_count)

    # 3. Validate timestamps and measurement values
    checked_df = raw_df.withColumn(
        "_parsed_timestamp",
        to_timestamp(col("timestamp"))
    )

    required_columns = [
        "N", "P", "K", "ph",
        "temperature_c", "air_humidity_pct",
        "rainfall_mm", "soil_moisture_pct"
    ]

    valid_condition = (
        col("_corrupt_record").isNull()
        & col("parcel_id").isNotNull()
        & (length(trim(col("parcel_id"))) > 0)
        & col("_parsed_timestamp").isNotNull()
    )

    for column_name in required_columns:
        valid_condition = (
            valid_condition & col(column_name).isNotNull()
        )

    valid_condition = (
        valid_condition
        & (col("N") >= 0)
        & (col("P") >= 0)
        & (col("K") >= 0)
        & col("ph").between(3, 10)
        & col("air_humidity_pct").between(0, 100)
        & (col("rainfall_mm") >= 0)
        & col("soil_moisture_pct").between(0, 100)
    )

    valid_df = (
        checked_df
        .filter(valid_condition)
        .drop("_parsed_timestamp", "_corrupt_record")
        .withColumn(
            "record_key",
            concat_ws("_", col("parcel_id"), col("timestamp"))
        )
        .cache()
    )

    rejected_df = (
        checked_df
        .filter(~valid_condition)
        .drop("_parsed_timestamp")
    )

    # 4. Remove duplicated measurements
    valid_count = valid_df.count()
    rejected_count = rejected_df.count()

    clean_df = (
        valid_df
        .dropDuplicates(["parcel_id", "timestamp"])
        .cache()
    )

    clean_count = clean_df.count()
    duplicates_count = valid_count - clean_count

    # 5. Display cleaning statistics
    print("\n===== CLEANING RESULTS =====")
    print("Raw records:", raw_count)
    print("Valid records:", valid_count)
    print("Rejected records:", rejected_count)
    print("Duplicates removed:", duplicates_count)
    print("Clean records:", clean_count)

    # 6. Save cleaned and rejected data
    clean_df.write.mode("overwrite").parquet(
        OUTPUT_PATH + "/cleaned/"
    )

    rejected_df.write.mode("overwrite").parquet(
        OUTPUT_PATH + "/rejected/"
    )

    # 7. Save quality metrics
    metrics_schema = StructType([
        StructField("raw_records", LongType(), False),
        StructField("valid_records", LongType(), False),
        StructField("rejected_records", LongType(), False),
        StructField("duplicates_removed", LongType(), False),
        StructField("clean_records", LongType(), False)
    ])

    metrics_df = spark.createDataFrame(
        [(
            raw_count,
            valid_count,
            rejected_count,
            duplicates_count,
            clean_count
        )],
        schema=metrics_schema
    )

    metrics_df.coalesce(1).write.mode("overwrite").json(
        OUTPUT_PATH + "/metrics/"
    )

    print("\n===== CLEANING COMPLETED =====")
    print("Cleaned data:", OUTPUT_PATH + "/cleaned/")
    print("Rejected data:", OUTPUT_PATH + "/rejected/")
    print("Metrics:", OUTPUT_PATH + "/metrics/")

    clean_df.unpersist()
    valid_df.unpersist()
    raw_df.unpersist()

    spark.stop()


if __name__ == "__main__":
    main()

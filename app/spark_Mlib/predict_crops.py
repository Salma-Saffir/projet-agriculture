
from pyspark.sql import SparkSession
from pyspark.sql.functions import (
    col, to_timestamp, to_date, row_number, count
)
from pyspark.sql.window import Window
from pyspark.ml import PipelineModel


CLEANED_PATH = "s3a://task3-output/cleaned/"
MODEL_PATH = "s3a://task3-output/models/crop_rf_model"
OUTPUT_PATH = "s3a://task3-output/predictions/daily/"
SUMMARY_PATH = "s3a://task3-output/predictions/summary/"


def create_spark_session():
    return (
        SparkSession.builder
        .appName("ISSE12-Task3-Crop-Prediction")
        .config("spark.hadoop.fs.s3a.endpoint", "http://minio:9000")
        .config("spark.hadoop.fs.s3a.access.key", "minioadmin")
        .config("spark.hadoop.fs.s3a.secret.key", "minioadmin")
        .config("spark.hadoop.fs.s3a.path.style.access", "true")
        .config("spark.hadoop.fs.s3a.connection.ssl.enabled", "false")
        .config("spark.hadoop.fs.s3a.impl",
                "org.apache.hadoop.fs.s3a.S3AFileSystem")
        .config("spark.sql.session.timeZone", "UTC")
        .config("spark.sql.shuffle.partitions", "4")
        .getOrCreate()
    )


def main():

    spark = create_spark_session()
    spark.sparkContext.setLogLevel("WARN")

    try:
        print("\n===== CROP PREDICTION STARTED =====")

        # 1. Read cleaned measurements
        cleaned = spark.read.parquet(CLEANED_PATH)

        required_columns = [
            "parcel_id", "timestamp", "N", "P", "K", "ph",
            "temperature_c", "air_humidity_pct",
            "rainfall_mm", "soil_moisture_pct"
        ]

        missing = [
            name for name in required_columns
            if name not in cleaned.columns
        ]

        if missing:
            raise ValueError(
                f"Missing required columns: {missing}"
            )

        print("Cleaned records:", cleaned.count())

        # 2. Parse timestamps and create daily groups
        measurements = (
            cleaned
            .withColumn(
                "event_timestamp",
                to_timestamp(col("timestamp"))
            )
            .filter(col("parcel_id").isNotNull())
            .filter(col("event_timestamp").isNotNull())
            .withColumn("date", to_date(col("event_timestamp")))
        )

        # 3. Keep the latest measurement per parcel per day
        window = (
            Window
            .partitionBy("parcel_id", "date")
            .orderBy(col("event_timestamp").desc())
        )

        daily = (
            measurements
            .withColumn("row_num", row_number().over(window))
            .filter(col("row_num") == 1)
            .drop("row_num")
        )

        # 4. Map sensor columns to model feature names
        model_input = daily.select(
            "parcel_id",
            "date",
            col("event_timestamp").alias("timestamp"),
            col("N").cast("double").alias("N"),
            col("P").cast("double").alias("P"),
            col("K").cast("double").alias("K"),
            col("ph").cast("double").alias("ph"),
            col("temperature_c").cast("double").alias("temperature"),
            col("air_humidity_pct").cast("double").alias("humidity"),
            col("rainfall_mm").cast("double").alias("rainfall"),
            col("soil_moisture_pct")
        )

        # 5. Load our trained Random Forest pipeline
        print("\nLoading trained MLlib model...")

        model = PipelineModel.load(MODEL_PATH)

        # 6. Predict the recommended crop
        predictions = model.transform(model_input)

        daily_predictions = predictions.select(
            "parcel_id",
            "date",
            "timestamp",
            "N", "P", "K", "ph",
            "temperature",
            "humidity",
            "rainfall",
            "soil_moisture_pct",
            "recommended_crop"
        ).cache()

        prediction_count = daily_predictions.count()

        # 7. Display prediction results
        print("\n===== DAILY CROP RECOMMENDATIONS =====")
        print("Number of predictions:", prediction_count)

        daily_predictions.orderBy(
            "date", "parcel_id"
        ).show(20, truncate=False)

        # 8. Create a summary for the dashboard
        summary = (
            daily_predictions
            .groupBy("date", "recommended_crop")
            .agg(count("*").alias("parcels_count"))
        )

        # 9. Save daily predictions in our own bucket
        daily_predictions.write.mode("overwrite").parquet(
            OUTPUT_PATH
        )

        summary.write.mode("overwrite").parquet(
            SUMMARY_PATH
        )

        print("\n===== PREDICTIONS SAVED =====")
        print("Daily predictions:", OUTPUT_PATH)
        print("Crop summary:", SUMMARY_PATH)

        daily_predictions.unpersist()

    finally:
        spark.stop()


if __name__ == "__main__":
    main()

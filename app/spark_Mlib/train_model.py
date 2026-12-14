
from pyspark.sql import SparkSession
from pyspark.sql.types import (
    StructType, StructField, DoubleType, StringType
)
from pyspark.ml import Pipeline
from pyspark.ml.feature import (
    VectorAssembler, StringIndexer, IndexToString
)
from pyspark.ml.classification import RandomForestClassifier
from pyspark.ml.evaluation import MulticlassClassificationEvaluator


DATASET_PATH = "/opt/spark/work-dir/data/Crop_recommendation.csv"

MODEL_PATH = "s3a://task3-output/models/crop_rf_model"

METRICS_PATH = "s3a://task3-output/metrics/model_evaluation/"


def create_spark_session():
    return (
        SparkSession.builder
        .appName("ISSE12-Task3-RandomForest")
        .config("spark.hadoop.fs.s3a.endpoint", "http://minio:9000")
        .config("spark.hadoop.fs.s3a.access.key", "minioadmin")
        .config("spark.hadoop.fs.s3a.secret.key", "minioadmin")
        .config("spark.hadoop.fs.s3a.path.style.access", "true")
        .config("spark.hadoop.fs.s3a.connection.ssl.enabled", "false")
        .config("spark.sql.shuffle.partitions", "4")
        .getOrCreate()
    )


def main():

    spark = create_spark_session()
    spark.sparkContext.setLogLevel("WARN")

    try:
        print("\n===== CROP RECOMMENDATION TRAINING =====")

        # 1. Define the dataset schema
        schema = StructType([
            StructField("N", DoubleType(), False),
            StructField("P", DoubleType(), False),
            StructField("K", DoubleType(), False),
            StructField("temperature", DoubleType(), False),
            StructField("humidity", DoubleType(), False),
            StructField("ph", DoubleType(), False),
            StructField("rainfall", DoubleType(), False),
            StructField("label", StringType(), False)
        ])

        # 2. Read the CSV dataset
        data = (
            spark.read
            .option("header", "true")
            .schema(schema)
            .csv(DATASET_PATH)
        )

        raw_count = data.count()

        # 3. Remove incomplete rows
        data = data.dropna(
            subset=[
                "N", "P", "K", "temperature",
                "humidity", "ph", "rainfall", "label"
            ]
        ).cache()

        clean_count = data.count()

        print("Total dataset records:", raw_count)
        print("Valid dataset records:", clean_count)
        print("Rejected incomplete records:", raw_count - clean_count)

        if clean_count == 0:
            raise ValueError("Dataset is empty after cleaning.")

        # 4. Split dataset into training and testing
        train_data, test_data = data.randomSplit(
            [0.8, 0.2],
            seed=42
        )

        train_count = train_data.count()
        test_count = test_data.count()

        print("Training records:", train_count)
        print("Testing records:", test_count)

        if train_count == 0 or test_count == 0:
            raise ValueError("Training or testing dataset is empty.")

        # 5. Convert crop names into numeric labels
        label_indexer = StringIndexer(
            inputCol="label",
            outputCol="label_index",
            handleInvalid="error"
        )

        label_model = label_indexer.fit(train_data)

        train_indexed = label_model.transform(train_data)
        test_indexed = label_model.transform(test_data)

        # 6. Assemble numerical features
        feature_columns = [
            "N", "P", "K", "temperature",
            "humidity", "ph", "rainfall"
        ]

        assembler = VectorAssembler(
            inputCols=feature_columns,
            outputCol="features"
        )

        # 7. Create Random Forest classifier
        rf = RandomForestClassifier(
            labelCol="label_index",
            featuresCol="features",
            predictionCol="prediction",
            numTrees=50,
            maxDepth=10,
            seed=42
        )

        # Convert predicted numeric labels back into crop names.
        crop_decoder = IndexToString(
            inputCol="prediction",
            outputCol="recommended_crop",
            labels=label_model.labels
        )

        # 8. Train the MLlib pipeline
        pipeline = Pipeline(stages=[
            assembler,
            rf,
            crop_decoder
        ])

        model = pipeline.fit(train_indexed)

        print("\n===== MODEL TRAINING COMPLETED =====")

        # 9. Evaluate model on unseen test data
        predictions = model.transform(test_indexed)

        metrics = {}

        for metric in [
            "accuracy",
            "weightedPrecision",
            "weightedRecall",
            "f1"
        ]:
            evaluator = MulticlassClassificationEvaluator(
                labelCol="label_index",
                predictionCol="prediction",
                metricName=metric
            )

            metrics[metric] = evaluator.evaluate(predictions)

        print("\n===== MODEL EVALUATION =====")
        print("Accuracy:", round(metrics["accuracy"], 4))
        print("Weighted Precision:", round(metrics["weightedPrecision"], 4))
        print("Weighted Recall:", round(metrics["weightedRecall"], 4))
        print("F1 Score:", round(metrics["f1"], 4))

        print("\n===== SAMPLE PREDICTIONS =====")

        predictions.select(
            "label",
            "recommended_crop",
            "prediction"
        ).show(10, truncate=False)

        # 10. Save the trained model in our own bucket
        model.write().overwrite().save(MODEL_PATH)

        # 11. Save evaluation metrics
        metrics["training_records"] = train_count
        metrics["testing_records"] = test_count
        metrics["total_records"] = clean_count

        metrics_df = spark.createDataFrame([metrics])

        metrics_df.coalesce(1).write.mode("overwrite").json(
            METRICS_PATH
        )

        print("\n===== MODEL SAVED SUCCESSFULLY =====")
        print("Model path:", MODEL_PATH)
        print("Metrics path:", METRICS_PATH)

    finally:
        spark.stop()


if __name__ == "__main__":
    main()


from pyspark.sql import SparkSession


def main():
    spark = (
        SparkSession.builder
        .appName("ISSE12-Connectors-Check")
        .getOrCreate()
    )

    spark.sparkContext.setLogLevel("WARN")

    checks = {
        "Kafka Connector":
            "org.apache.spark.sql.kafka010.KafkaSourceProvider",
        "MinIO S3A Connector":
            "org.apache.hadoop.fs.s3a.S3AFileSystem",
    }

    # Use Spark's class loader to find dynamically added JARs.
    loader = (
        spark._jvm.java.lang.Thread
        .currentThread()
        .getContextClassLoader()
    )

    for name, class_name in checks.items():
        loader.loadClass(class_name)
        print(f"[OK] {name}")

    print("All connectors loaded successfully!")

    spark.stop()


if __name__ == "__main__":
    main()

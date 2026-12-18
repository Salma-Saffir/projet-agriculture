
from pyspark.sql import SparkSession
from pyspark.sql.functions import col


def main():

    # Start Spark session
    spark = (
        SparkSession.builder
        .appName("ISSE12-Kafka-Streaming-Test")
        .getOrCreate()
    )

    spark.sparkContext.setLogLevel("WARN")

    # Read messages from Kafka
    kafka_df = (
        spark.readStream
        .format("kafka")
        .option("kafka.bootstrap.servers", "kafka:9092")
        .option("subscribe", "sol")
        .option("startingOffsets", "earliest")
        .option("maxOffsetsPerTrigger", 8)
        .load()
    )

    # Extract message information
    messages = kafka_df.select(
        col("topic"),
        col("partition"),
        col("offset"),
        col("value").cast("string").alias("message")
    )

    # Display messages in console
    query = (
        messages.writeStream
        .format("console")
        .outputMode("append")
        .option("truncate", "false")
        .trigger(once=True)
        .start()
    )

    query.awaitTermination()

    spark.stop()


if __name__ == "__main__":
    main()

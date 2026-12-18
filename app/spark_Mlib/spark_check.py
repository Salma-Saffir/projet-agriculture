
from pyspark.sql import SparkSession


def main():

    # Create Spark session
    spark = SparkSession.builder \
        .appName("ISSE12-Task3-Spark-Check") \
        .getOrCreate()

    spark.sparkContext.setLogLevel("WARN")

    # Create some test data
    data = [
        ("P1", 45.0, 6.5),
        ("P2", 80.0, 7.2),
        ("P3", 30.0, 5.8),
        ("P4", 65.0, 6.9)
    ]

    columns = ["parcel_id", "N", "ph"]

    # Create Spark DataFrame
    df = spark.createDataFrame(data, columns)

    print("\n===== TASK 3: SPARK TEST =====")

    # Display the data
    df.show()

    # Count the records
    print("Number of parcels:", df.count())

    print("===== SPARK TEST COMPLETED =====")

    spark.stop()


if __name__ == "__main__":
    main()

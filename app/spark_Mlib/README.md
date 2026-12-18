
# Task 3 - Spark / MLlib

## 1. Objective

This module processes agricultural measurements using Apache Spark.
It cleans Bronze data, removes duplicates, trains a Random Forest
model and generates crop recommendations for each parcel.

## 2. Environment

- Apache Spark: 3.5.1
- Python: PySpark
- Hadoop: 3.3.4
- MLlib: Random Forest
- Storage: MinIO / S3A
- Dataset: Crop Recommendation CSV

## 3. Project Files

| File | Description |
|---|---|
| spark_check.py | Verify Spark cluster |
| connectors_check.py | Verify Kafka and S3A connectors |
| spark_kafka_stream.py | Test Kafka Structured Streaming |
| clean_bronze.py | Clean measurements and remove duplicates |
| train_model.py | Train and evaluate Random Forest |
| predict_crops.py | Generate daily crop recommendations |

## 4. Data Processing

Input:
s3a://bronze/sol/

Cleaning output:
s3a://task3-output/cleaned/

Rejected records:
s3a://task3-output/rejected/

Quality metrics:
s3a://task3-output/metrics/

Deduplication key:
parcel_id + timestamp

## 5. Machine Learning

Dataset:
data/Crop_recommendation.csv

Features:
- N
- P
- K
- temperature
- humidity
- ph
- rainfall

Algorithm:
Random Forest Classifier

Configuration:
- 50 trees
- Maximum depth: 10
- Training split: 80%
- Testing split: 20%

## 6. Model Evaluation

Results from the executed experiment:

- Dataset records: 2200
- Training records: 1810
- Testing records: 390
- Accuracy: 99.23%
- Weighted Precision: 99.26%
- Weighted Recall: 99.23%
- F1-score: 99.23%

## 7. Model Storage

s3a://task3-output/models/crop_rf_model

## 8. Crop Predictions

Daily predictions:
s3a://task3-output/predictions/daily/

Summary:
s3a://task3-output/predictions/summary/

Daily output fields:
parcel_id, date, timestamp, N, P, K, ph,
temperature, humidity, rainfall,
soil_moisture_pct, recommended_crop

Daily aggregation:
Latest measurement for each parcel and date.

## 9. Integration

The prediction output is stored separately from the Hudi tables.

Member 2 can integrate daily recommendations into Hudi Gold
using parcel_id + date as the upsert key.

Member 4 can use the Gold results for the Streamlit dashboard.

## 10. Notes

The Spark Kafka streaming script is currently used as a
connector and reading test. The persistent Kafka-to-Bronze
pipeline must be validated with the shared project configuration.

The MLlib evaluation results correspond to the executed
80/20 train-test experiment.


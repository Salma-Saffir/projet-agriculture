from datetime import datetime, timedelta
import logging
import boto3
from botocore.client import Config
import docker
from airflow import DAG
from airflow.operators.python import PythonOperator

MINIO_ENDPOINT = "http://minio:9000"
MINIO_ACCESS_KEY = "minioadmin"
MINIO_SECRET_KEY = "minioadmin"
BRONZE_BUCKET = "bronze"
GOLD_BUCKET = "gold"
GOLD_PREFIX = "parcelles_gold_dashboard/"


def get_s3_client():
    return boto3.client(
        "s3",
        endpoint_url=MINIO_ENDPOINT,
        aws_access_key_id=MINIO_ACCESS_KEY,
        aws_secret_access_key=MINIO_SECRET_KEY,
        config=Config(signature_version="s3v4"),
        region_name="us-east-1",
    )


def audit_bronze_and_log_invalids(**context):
    s3 = get_s3_client()
    paginator = s3.get_paginator("list_objects_v2")

    valid_files = []
    invalid_files = []

    for page in paginator.paginate(Bucket=BRONZE_BUCKET):
        for obj in page.get("Contents", []):
            key = obj["Key"]
            size = obj["Size"]
            if key.endswith("/"):
                continue
            if size == 0:
                invalid_files.append(key)
            else:
                valid_files.append(key)

    logging.info(f"[AUDIT BRONZE] Fichiers valides : {len(valid_files)}")
    if invalid_files:
        logging.warning(
            f"[AUDIT BRONZE] Fichiers vides/invalides ignorés ({len(invalid_files)}) : {invalid_files[:10]}"
        )

    if not valid_files:
        raise ValueError("Aucun fichier valide trouvé dans le bucket Bronze.")


def run_spark_export_gold(**context):
    """Lit la table Hudi Gold et exporte une copie Parquet pour le dashboard.

    Ne modifie jamais la table Gold : lecture Hudi + écriture de l'export
    dashboard uniquement (aucun overwrite de Gold).
    """
    client = docker.from_env()
    spark_container = client.containers.get("spark-master")

    spark_cmd = (
        "mkdir -p /tmp/.ivy2/cache /tmp/.ivy2/jars 2>/dev/null || true && "
        "/opt/spark/bin/spark-submit "
        "--master spark://spark-master:7077 "
        "--conf spark.jars.ivy=/tmp/.ivy2 "
        "--conf spark.cores.max=1 "
        "--conf spark.executor.cores=1 "
        "--conf spark.executor.memory=1g "
        "--conf spark.driver.memory=1g "
        "--conf spark.sql.shuffle.partitions=4 "
        "--conf spark.default.parallelism=4 "
        "--packages org.apache.hudi:hudi-spark3.5-bundle_2.12:0.15.0,org.apache.hadoop:hadoop-aws:3.3.4 "
        "/opt/spark/work-dir/app/export_gold_dashboard.py"
    )

    logging.info("Lancement de l'export Gold Hudi -> Parquet dashboard sur spark-master...")
    exec_id = client.api.exec_create(
        spark_container.id,
        cmd=["bash", "-c", spark_cmd],
    )["Id"]

    for chunk in client.api.exec_start(exec_id, stream=True):
        for line in chunk.decode("utf-8", errors="replace").splitlines():
            if line.strip():
                logging.info(f"[SPARK] {line}")

    exit_code = client.api.exec_inspect(exec_id)["ExitCode"]
    if exit_code != 0:
        raise RuntimeError(f"Le job Spark a échoué avec le code de sortie {exit_code}")


def verify_gold_export(**context):
    s3 = get_s3_client()
    paginator = s3.get_paginator("list_objects_v2")

    parquet_files = []
    total_bytes = 0

    for page in paginator.paginate(Bucket=GOLD_BUCKET, Prefix=GOLD_PREFIX):
        for obj in page.get("Contents", []):
            key = obj["Key"]
            if key.endswith(".parquet"):
                parquet_files.append(key)
                total_bytes += obj["Size"]

    if not parquet_files:
        raise ValueError(
            f"Export Gold échoué : aucun fichier .parquet dans s3a://{GOLD_BUCKET}/{GOLD_PREFIX}"
        )

    logging.info(
        f"[VERIFY GOLD] Succès : {len(parquet_files)} fichier(s) Parquet vérifié(s) "
        f"({total_bytes / 1024:.2f} Ko) dans {GOLD_BUCKET}/{GOLD_PREFIX}"
    )


default_args = {
    "owner": "ayoub-touzani",
    "depends_on_past": False,
    "retries": 1,
    "retry_delay": timedelta(minutes=1),
}

with DAG(
    dag_id="agri_daily_lakehouse_pipeline",
    default_args=default_args,
    description="Pipeline quotidien : audit Bronze -> export Gold Hudi -> verification dashboard",
    schedule="@daily",
    start_date=datetime(2026, 12, 1),
    catchup=False,
    max_active_runs=1,
    tags=["agriculture", "lakehouse", "spark", "hudi", "dashboard"],
) as dag:

    task_audit_bronze = PythonOperator(
        task_id="audit_bronze_and_log_invalids",
        python_callable=audit_bronze_and_log_invalids,
    )

    task_spark_export_gold = PythonOperator(
        task_id="run_spark_export_gold",
        execution_timeout=timedelta(minutes=10),
        python_callable=run_spark_export_gold,
    )

    task_verify_gold = PythonOperator(
        task_id="verify_gold_export",
        python_callable=verify_gold_export,
    )

    task_audit_bronze >> task_spark_export_gold >> task_verify_gold
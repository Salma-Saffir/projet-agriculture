from datetime import datetime, timedelta
import logging
import docker
from airflow import DAG
from airflow.operators.python import PythonOperator


def run_spark_retrain_model(**context):
    """Réentraîne le modèle MLlib Random Forest (Task 3) sur Spark."""
    client = docker.from_env()
    spark_container = client.containers.get("spark-master")
    spark_cmd = (
        "/opt/spark/bin/spark-submit "
        "--master spark://spark-master:7077 "
        "--conf spark.jars.ivy=/tmp/.ivy2 "
        "--conf spark.cores.max=1 "
        "--conf spark.executor.cores=1 "
        "--conf spark.executor.memory=1g "
        "--conf spark.driver.memory=1g "
        "--packages org.apache.hadoop:hadoop-aws:3.3.4 "
        "/opt/spark/work-dir/app/spark_Mlib/train_model.py"
    )
    logging.info("Réentraînement MLlib sur spark-master...")
    exec_id = client.api.exec_create(
        spark_container.id, cmd=["bash", "-c", spark_cmd]
    )["Id"]
    for chunk in client.api.exec_start(exec_id, stream=True):
        for line in chunk.decode("utf-8", errors="replace").splitlines():
            if line.strip():
                logging.info(f"[SPARK] {line}")
    exit_code = client.api.exec_inspect(exec_id)["ExitCode"]
    if exit_code != 0:
        raise RuntimeError(f"Réentraînement échoué, code {exit_code}")


with DAG(
    dag_id="agri_weekly_model_retraining",
    default_args={
        "owner": "ayoub-touzani",
        "retries": 1,
        "retry_delay": timedelta(minutes=1),
    },
    description="Réentraînement hebdomadaire du modèle MLlib Random Forest",
    schedule="@weekly",
    start_date=datetime(2026, 12, 1),
    catchup=False,
    max_active_runs=1,
    tags=["agriculture", "mllib", "retraining"],
) as dag:
    PythonOperator(
        task_id="run_spark_retrain_model",
        execution_timeout=timedelta(minutes=15),
        python_callable=run_spark_retrain_model,
    )
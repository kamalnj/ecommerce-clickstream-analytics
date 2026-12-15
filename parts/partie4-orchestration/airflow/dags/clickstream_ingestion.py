import sys
from datetime import timedelta

import pendulum

from airflow import DAG
from airflow.operators.python import PythonOperator
from airflow.models.param import Param

sys.path.insert(0, "/opt/airflow/scripts")

import pipeline_utils as pipeline


def execute_ingestion(**context):
    limit = context["params"]["limit"]
    return pipeline.run_ingestion(limit)


with DAG(
    dag_id="clickstream_ingestion",
    description="Secure Kafka ingestion into HDFS Bronze",
    start_date=pendulum.datetime(2026, 12, 1, tz="UTC"),
    schedule=None,
    catchup=False,
    max_active_runs=1,
    max_active_tasks=1,
    is_paused_upon_creation=True,
    default_args={
        "owner": "airflow",
        "depends_on_past": False,
        "retries": 0,
        "on_failure_callback": pipeline.notify_failure
    },
    params={
        "limit": Param(
            20000,
            type="integer",
            minimum=1,
            maximum=200000
        )
    },
    tags=["big-data", "kafka", "ingestion", "hdfs"]
) as dag:

    ingest_kafka_batch = PythonOperator(
        task_id="ingest_kafka_batch",
        python_callable=execute_ingestion,
        execution_timeout=timedelta(minutes=45),
        retries=0
    )

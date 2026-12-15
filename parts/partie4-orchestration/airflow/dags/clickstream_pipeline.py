import sys
from datetime import timedelta

import pendulum

from airflow import DAG
from airflow.operators.python import PythonOperator
from airflow.models.param import Param

sys.path.insert(0, "/opt/airflow/scripts")

import pipeline_utils as pipeline


default_args = {
    "owner": "airflow",
    "depends_on_past": False,
    # Les traitements Spark refusent une sortie partielle : un nouvel
    # essai automatique echouerait aussi. Seuls les controles et
    # l'export (transactionnel, rejouable) ont des retries.
    "retries": 0,
    "retry_delay": timedelta(minutes=2),
    "on_failure_callback": pipeline.notify_failure,
}


with DAG(
    dag_id="clickstream_pipeline",
    description="E-commerce Clickstream Analytics Pipeline",
    default_args=default_args,
    start_date=pendulum.datetime(2026, 12, 1, tz="UTC"),
    schedule="0 0 * * *",
    catchup=False,
    max_active_runs=1,
    max_active_tasks=1,
    params={
        "process_date": Param(
            None,
            type=["null", "string"],
            format="date"
        )
    },
    tags=["big-data", "kafka", "spark", "hudi", "ml"],
) as dag:

    process_date = "{{ params.process_date or (data_interval_end.in_timezone('UTC').subtract(days=1) | ds) }}"

    check_environment = PythonOperator(
        task_id="check_environment",
        python_callable=pipeline.check_environment,
        execution_timeout=timedelta(minutes=2),
        retries=2,
    )

    check_infrastructure = PythonOperator(
        task_id="check_infrastructure",
        python_callable=pipeline.check_infrastructure,
        execution_timeout=timedelta(minutes=3),
        retries=2,
    )

    def processing_task(task_id, function, timeout=35, retries=0):
        return PythonOperator(
            task_id=task_id,
            python_callable=function,
            op_kwargs={"process_date": process_date},
            execution_timeout=timedelta(minutes=timeout),
            retries=retries,
        )

    check_bronze_availability = processing_task(
        "check_bronze_availability",
        pipeline.check_bronze_availability,
        5,
        retries=2
    )

    validate_bronze = processing_task(
        "validate_bronze",
        pipeline.validate_bronze,
        5, retries=2
    )

    verify_bronze_fingerprint = processing_task(
        "verify_bronze_fingerprint",
        pipeline.verify_bronze_fingerprint,
        5
    )

    spark_silver = processing_task(
        "spark_silver",
        pipeline.run_silver
    )

    spark_rejects = processing_task(
        "spark_rejects",
        pipeline.run_rejects
    )

    validate_silver_rejects = processing_task(
        "validate_silver_rejects",
        pipeline.validate_silver_rejects,
        5, retries=2
    )

    gold_core = processing_task(
        "gold_core",
        pipeline.run_gold_core
    )

    gold_analytics = processing_task(
        "gold_analytics",
        pipeline.run_gold_analytics
    )

    ml_training = processing_task(
        "ml_training",
        pipeline.run_ml_training
    )

    verify_final_bronze_fingerprint = processing_task(
        "verify_final_bronze_fingerprint",
        pipeline.verify_final_bronze_fingerprint,
        5
    )

    validate_outputs = processing_task(
        "validate_outputs",
        pipeline.validate_outputs,
        5, retries=2
    )

    export_gold_to_postgres = processing_task(
        "export_gold_to_postgres",
        pipeline.run_gold_export,
        35,
        # Export transactionnel (staging + DELETE/INSERT par date) :
        # le rejouer ne cree pas de doublons.
        retries=1
    )

    (
        check_environment
        >> check_infrastructure
        >> check_bronze_availability
        >> validate_bronze
        >> verify_bronze_fingerprint
        >> spark_silver
        >> spark_rejects
        >> validate_silver_rejects
        >> gold_core
        >> gold_analytics
        >> ml_training
        >> verify_final_bronze_fingerprint
        >> validate_outputs
        >> export_gold_to_postgres
    )

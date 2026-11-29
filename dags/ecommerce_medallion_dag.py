"""Daily Airflow DAG: bronze -> silver -> gold.

Set PIPELINE_HOME to the repo path and PIPELINE_DATA_DIR to the lake
location on the Airflow worker.
"""
import os
from datetime import datetime, timedelta

from airflow import DAG
from airflow.operators.bash import BashOperator

PIPELINE_HOME = os.environ.get("PIPELINE_HOME", "/opt/airflow/ecommerce-medallion-pipeline")
DATA_DIR = os.environ.get("PIPELINE_DATA_DIR", f"{PIPELINE_HOME}/data")


def step(name: str) -> BashOperator:
    return BashOperator(
        task_id=name,
        bash_command=f"cd {PIPELINE_HOME} && python -m pipeline.run --step {name} --data-dir {DATA_DIR}",
    )


with DAG(
    dag_id="ecommerce_medallion_pipeline",
    start_date=datetime(2026, 1, 1),
    schedule="0 5 * * *",
    catchup=False,
    max_active_runs=1,
    default_args={"retries": 2, "retry_delay": timedelta(minutes=5)},
    tags=["medallion", "pyspark"],
) as dag:
    step("bronze") >> step("silver") >> step("gold")

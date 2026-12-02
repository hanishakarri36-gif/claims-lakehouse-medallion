"""Example Airflow DAG (illustrative; not executed in CI).

Runs the medallion pipeline daily. In a Databricks deployment the same entry
point is packaged as a wheel and triggered as a Databricks Workflow task.
"""
from datetime import datetime, timedelta

from airflow import DAG
from airflow.operators.bash import BashOperator

default_args = {"retries": 2, "retry_delay": timedelta(minutes=10)}

with DAG(
    dag_id="claims_lakehouse_medallion",
    start_date=datetime(2026, 1, 1),
    schedule="0 6 * * *",
    catchup=False,
    default_args=default_args,
    tags=["lakehouse", "claims"],
) as dag:
    run_pipeline = BashOperator(
        task_id="run_medallion_pipeline",
        bash_command="cd /opt/claims-lakehouse && python -m lakehouse.pipeline --config config/pipeline.yaml",
        env={"PYTHONPATH": "src", "PII_SALT": "{{ var.value.pii_salt }}"},
    )

"""Airflow DAG: bronze -> silver (with DQ) -> DQ gate -> gold.

Set the Airflow Variable `medallion_project_dir` to the absolute path of this
repo on the Airflow worker (defaults to /opt/airflow/ecommerce-medallion-pipeline).
"""

from datetime import datetime, timedelta

from airflow import DAG
from airflow.models import Variable
from airflow.operators.bash import BashOperator

PROJECT_DIR = Variable.get("medallion_project_dir", default_var="/opt/airflow/ecommerce-medallion-pipeline")
RUN = f"cd {PROJECT_DIR} && python -m medallion.run --run-id {{{{ ts_nodash }}}}"

default_args = {
    "owner": "data-engineering",
    "retries": 2,
    "retry_delay": timedelta(minutes=5),
}

with DAG(
    dag_id="ecommerce_medallion_pipeline",
    description="E-commerce bronze/silver/gold pipeline with data-quality quarantine",
    default_args=default_args,
    start_date=datetime(2026, 1, 1),
    schedule="0 5 * * *",  # daily, before business hours
    catchup=False,
    max_active_runs=1,
    tags=["medallion", "pyspark", "data-quality"],
) as dag:
    bronze = BashOperator(task_id="bronze_ingest", bash_command=f"{RUN} --layer bronze")

    silver = BashOperator(task_id="silver_clean_and_validate", bash_command=f"{RUN} --layer silver")

    dq_gate = BashOperator(
        task_id="dq_gate",
        bash_command=f"{RUN} --layer dq_gate --max-error-rate 0.10",
        retries=0,  # a DQ breach needs a human, not a retry
    )

    gold = BashOperator(task_id="gold_star_schema", bash_command=f"{RUN} --layer gold")

    bronze >> silver >> dq_gate >> gold

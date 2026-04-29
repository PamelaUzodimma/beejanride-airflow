from airflow import DAG
from airflow.operators.bash import BashOperator
from datetime import datetime, timedelta
from airflow.utils.dates import days_ago

DBT_DIR = "/opt/airflow/dbt_project"

def notify_failure(context):
    print(f"FAILED: {context['task_instance'].task_id} in {context['dag'].dag_id}")

default_args = {
    "owner": "airflow",
    "retries": 2,
    "retry_delay": timedelta(minutes=5),
    "on_failure_callback": notify_failure,
}

with DAG(
    dag_id="beejanride_elt_pipeline",
    default_args=default_args,
    description="BeejanRide ELT: Airbyte -> dbt -> tests",
    schedule_interval="0 6 * * *",
    start_date=days_ago(1),
    catchup=True,
    tags=["beejanride", "dbt", "elt"],
) as dag:

    trigger_airbyte = BashOperator(
        task_id="trigger_airbyte_sync",
        bash_command="echo 'Airbyte sync triggered for {{ ds }}'",
    )

    dbt_seed = BashOperator(
        task_id="dbt_seed",
        bash_command=f"cd {DBT_DIR} && dbt seed --profiles-dir {DBT_DIR}",
    )

    dbt_run = BashOperator(
        task_id="dbt_run",
        bash_command=f"cd {DBT_DIR} && dbt run --profiles-dir {DBT_DIR}",
    )

    dbt_test = BashOperator(
        task_id="dbt_test",
        bash_command=f"cd {DBT_DIR} && dbt test --profiles-dir {DBT_DIR}",
    )

    dbt_snapshot = BashOperator(
        task_id="dbt_snapshot",
        bash_command=f"cd {DBT_DIR} && dbt snapshot --profiles-dir {DBT_DIR}",
    )

    intentional_failure = BashOperator(
        task_id="intentional_failure_demo",
        bash_command="exit 1",
    )

    trigger_airbyte >> dbt_seed >> dbt_run >> dbt_test >> dbt_snapshot
    # Run intentional_failure separately to get your failed run screenshot:
    # trigger_airbyte >> intentional_failure

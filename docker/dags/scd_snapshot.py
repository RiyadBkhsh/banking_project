from airflow import DAG
from airflow.operators.bash import BashOperator
from datetime import datetime, timedelta

# ---------------------------
# Default DAG configuration
# ---------------------------
default_args = {
    "owner": "airflow",
    "depends_on_past": False,
    "retries": 1,
    "retry_delay": timedelta(minutes=1),
}

# ---------------------------
# DAG Definition
# ---------------------------
with DAG(
    dag_id="SCD2_snapshots",
    default_args=default_args,
    description="Run dbt snapshots and marts for SCD2 model",
    schedule_interval="@daily",  # or "@hourly" depending on your needs
    start_date=datetime(2025, 9, 1),
    catchup=False,
    tags=["dbt", "snapshots"],
) as dag:

    # 1️⃣ Run dbt snapshots
    dbt_snapshot = BashOperator(
        task_id="dbt_snapshot",
        bash_command=(
            "set -euo pipefail; "
            # ensure dbt is in PATH
            "export PATH=$PATH:/home/airflow/.local/bin; "
            "cd /opt/airflow/banking_project; " 
            "dbt --version; "
            "dbt snapshot"
        ),
        env={"DBT_PROFILES_DIR": "/home/airflow/.dbt"},
    )

    # 2️⃣ Run dbt marts (depends on snapshots)
    dbt_run_marts = BashOperator(
        task_id="dbt_run_marts",
        bash_command=(
            "set -euo pipefail; "
            "export PATH=$PATH:/home/airflow/.local/bin; "
            "cd /opt/airflow/banking_project; " 
            "dbt run --select marts"
        ),
        env={"DBT_PROFILES_DIR": "/home/airflow/.dbt"},
    )

    # 3️⃣ Define task order: run marts after snapshots
    dbt_snapshot >> dbt_run_marts

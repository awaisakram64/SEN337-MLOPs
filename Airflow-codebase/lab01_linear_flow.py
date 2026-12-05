"""Lab 1: a linear flow. Each task starts after the one before it ends."""

import time
from datetime import datetime, timezone

from airflow.sdk import DAG
from airflow.providers.standard.operators.empty import EmptyOperator
from airflow.providers.standard.operators.python import PythonOperator


def stamp(msg):
    print(f"[{datetime.now(timezone.utc):%H:%M:%S} UTC] {msg}")


def work(name, seconds):
    stamp(f"{name} START")
    time.sleep(seconds)
    stamp(f"{name} END")


with DAG(
    dag_id="lab01_linear_flow",
    description="Five tasks in a row. Each one prints a timestamp.",
    start_date=datetime(2026, 11, 1),
    schedule=None,
    catchup=False,
    tags=["sen337", "week9", "lab01", "basics"],
) as dag:
    start = EmptyOperator(task_id="start")
    extract = PythonOperator(
        task_id="extract", python_callable=work, op_args=["extract", 3]
    )
    transform = PythonOperator(
        task_id="transform", python_callable=work, op_args=["transform", 3]
    )
    load = PythonOperator(
        task_id="load", python_callable=work, op_args=["load", 3]
    )
    end = EmptyOperator(task_id="end")

    start >> extract >> transform >> load >> end

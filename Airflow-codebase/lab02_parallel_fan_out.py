"""Lab 2: fan-out and fan-in. Three tasks run side by side."""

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
    dag_id="lab02_parallel_fan_out",
    description="One task fans out to three, then they fan in to one.",
    start_date=datetime(2026, 11, 1),
    schedule=None,
    catchup=False,
    tags=["sen337", "week9", "lab02", "parallel"],
) as dag:
    start = EmptyOperator(task_id="start")
    prepare = PythonOperator(
        task_id="prepare_data",
        python_callable=work,
        op_args=["prepare_data", 2],
    )
    train_a = PythonOperator(
        task_id="train_a", python_callable=work, op_args=["train_a", 8]
    )
    train_b = PythonOperator(
        task_id="train_b", python_callable=work, op_args=["train_b", 5]
    )
    train_c = PythonOperator(
        task_id="train_c", python_callable=work, op_args=["train_c", 2]
    )
    pick_best = PythonOperator(
        task_id="pick_best", python_callable=work, op_args=["pick_best", 2]
    )
    end = EmptyOperator(task_id="end")

    start >> prepare
    prepare >> [train_a, train_b, train_c] >> pick_best >> end

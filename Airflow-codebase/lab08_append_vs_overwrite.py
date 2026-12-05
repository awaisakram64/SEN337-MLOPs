"""Lab 8: the same daily load written two ways. Run it twice for the same day and compare."""

import os
from datetime import datetime

from airflow.sdk import DAG
from airflow.providers.standard.operators.python import PythonOperator

OUT = os.environ.get("W10_OUT", "/tmp/w10_out")


def fake_sales(ds):
    return [f"{ds},order_{i},{10 * i}" for i in range(1, 4)]


def load_append(ds, **_):
    os.makedirs(OUT, exist_ok=True)
    with open(f"{OUT}/sales_append.csv", "a") as f:
        for row in fake_sales(ds):
            f.write(row + "\n")
    print(f"appended 3 rows for {ds}")


def load_overwrite(ds, **_):
    os.makedirs(OUT, exist_ok=True)
    with open(f"{OUT}/sales_{ds}.csv", "w") as f:
        for row in fake_sales(ds):
            f.write(row + "\n")
    print(f"wrote sales_{ds}.csv (replaced if it existed)")


with DAG(
    dag_id="lab08_append_vs_overwrite",
    start_date=datetime(2026, 11, 15),
    schedule="@daily",
    catchup=False,
    tags=["sen337", "week10", "idempotency"],
) as dag:
    PythonOperator(task_id="load_append", python_callable=load_append)
    PythonOperator(task_id="load_overwrite", python_callable=load_overwrite)

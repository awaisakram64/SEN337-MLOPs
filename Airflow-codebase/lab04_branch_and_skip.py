"""Lab 4: choosing a path and skipping tasks.

Three ways a task ends up skipped:
  1. a branch did not choose it         (large_job)
  2. the task skips itself on purpose   (report)
  3. its upstream was skipped           (archive)
A trigger rule decides which tasks still run afterwards (join, finish).
"""

from datetime import datetime, timezone

from airflow.sdk import DAG, Param
from airflow.exceptions import AirflowSkipException
from airflow.providers.standard.operators.empty import EmptyOperator
from airflow.providers.standard.operators.python import (
    BranchPythonOperator,
    PythonOperator,
)


def stamp(msg):
    print(f"[{datetime.now(timezone.utc):%H:%M:%S} UTC] {msg}")


def check_size(params):
    rows = params["rows"]
    chosen = "small_job" if rows < 10000 else "large_job"
    stamp(f"rows={rows}, choosing {chosen}")
    return chosen  # the task_id to run. Every other direct child is skipped.


def job(name):
    stamp(f"{name} running")


def report(params):
    if not params["send_report"]:
        stamp("send_report is False, skipping this task")
        raise AirflowSkipException("report not requested")
    stamp("report sent")


with DAG(
    dag_id="lab04_branch_and_skip",
    description="Branching, skipping and the trigger rules after a skip.",
    start_date=datetime(2026, 11, 1),
    schedule=None,
    catchup=False,
    params={
        "rows": Param(5000, type="integer"),
        "send_report": Param(False, type="boolean"),
    },
    tags=["sen337", "week9", "lab04", "skip", "branch"],
) as dag:
    start = EmptyOperator(task_id="start")
    check = BranchPythonOperator(
        task_id="check_size", python_callable=check_size
    )
    small_job = PythonOperator(
        task_id="small_job", python_callable=job, op_args=["small_job"]
    )
    large_job = PythonOperator(
        task_id="large_job", python_callable=job, op_args=["large_job"]
    )
    join = EmptyOperator(
        task_id="join", trigger_rule="none_failed_min_one_success"
    )
    send = PythonOperator(task_id="report", python_callable=report)
    archive = PythonOperator(
        task_id="archive", python_callable=job, op_args=["archive"]
    )
    finish = EmptyOperator(task_id="finish", trigger_rule="all_done")

    start >> check >> [small_job, large_job] >> join
    join >> send >> archive >> finish

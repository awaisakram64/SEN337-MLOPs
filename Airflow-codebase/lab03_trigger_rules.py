"""Lab 3: one task fails. Which downstream tasks still run?

good_task succeeds and bad_task fails. Six tasks have the same two parents.
Only the trigger rule is different.
"""

from datetime import datetime, timezone

from airflow.sdk import DAG
from airflow.providers.standard.operators.empty import EmptyOperator
from airflow.providers.standard.operators.python import PythonOperator


def stamp(msg):
    print(f"[{datetime.now(timezone.utc):%H:%M:%S} UTC] {msg}")


RULES = [
    "all_success",
    "all_done",
    "one_failed",
    "one_success",
    "none_failed",
    "all_failed",
]


def good():
    stamp("good_task succeeded")


def bad():
    stamp("bad_task about to fail")
    raise ValueError("deliberate failure for the lab")


def downstream(rule):
    stamp(f"I ran. My trigger rule is {rule}")


with DAG(
    dag_id="lab03_trigger_rules",
    description="Same two parents, six trigger rules, different outcomes.",
    start_date=datetime(2026, 11, 1),
    schedule=None,
    catchup=False,
    tags=["sen337", "week9", "lab03", "trigger-rules", "failure"],
) as dag:
    start = EmptyOperator(task_id="start")
    good_task = PythonOperator(task_id="good_task", python_callable=good)
    bad_task = PythonOperator(task_id="bad_task", python_callable=bad)
    start >> [good_task, bad_task]

    for rule in RULES:
        task = PythonOperator(
            task_id=f"rule_{rule}",
            python_callable=downstream,
            op_args=[rule],
            trigger_rule=rule,  # all_success is the default
        )
        [good_task, bad_task] >> task

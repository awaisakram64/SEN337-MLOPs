"""Lab 5: the loan pipeline. Retries, XCom, a quality gate and a notice.

pull_data >> validate_data >> train_model >> evaluate_model
    >> accuracy_gate >> register_model >> notify
"""

from datetime import datetime, timedelta, timezone

from airflow.sdk import DAG, Param
from airflow.providers.standard.operators.python import (
    PythonOperator,
    ShortCircuitOperator,
)


def stamp(msg):
    print(f"[{datetime.now(timezone.utc):%H:%M:%S} UTC] {msg}")


def pull_data():
    stamp("pulled 1000 rows")
    return 1000  # the return value is stored as an XCom


def validate_data(ti):
    rows = ti.xcom_pull(task_ids="pull_data")
    stamp(f"validating {rows} rows")
    if rows < 100:
        raise ValueError("too few rows")


def train_model(ti):
    stamp(f"training, attempt {ti.try_number}")
    if ti.try_number < 3:  # fails twice, succeeds on the third attempt
        raise RuntimeError("flaky infrastructure")
    stamp("training finished")


def evaluate_model():
    accuracy = 0.91
    stamp(f"accuracy {accuracy}")
    return accuracy


def accuracy_gate(ti, params):
    accuracy = ti.xcom_pull(task_ids="evaluate_model")
    passed = accuracy >= params["min_accuracy"]
    stamp(f"gate: {accuracy} >= {params['min_accuracy']} is {passed}")
    return passed  # False skips the tasks after this one


def register_model():
    stamp("model registered")


def notify():
    stamp("notify: the pipeline is done, whatever happened")


with DAG(
    dag_id="lab05_loan_pipeline",
    description="Loan pipeline: a retry, an XCom, a gate and a final notice.",
    start_date=datetime(2026, 11, 1),
    schedule=None,
    catchup=False,
    params={"min_accuracy": Param(0.90, type="number")},
    tags=["sen337", "week9", "lab05", "loan", "pipeline"],
) as dag:
    pull = PythonOperator(task_id="pull_data", python_callable=pull_data)
    validate = PythonOperator(
        task_id="validate_data", python_callable=validate_data
    )
    train = PythonOperator(
        task_id="train_model",
        python_callable=train_model,
        retries=2,
        retry_delay=timedelta(seconds=5),
    )
    evaluate = PythonOperator(
        task_id="evaluate_model", python_callable=evaluate_model
    )
    gate = ShortCircuitOperator(
        task_id="accuracy_gate",
        python_callable=accuracy_gate,
        # False: skip only what depends on the gate
        ignore_downstream_trigger_rules=False,
    )
    register = PythonOperator(
        task_id="register_model", python_callable=register_model
    )
    done = PythonOperator(
        task_id="notify", python_callable=notify, trigger_rule="all_done"
    )

    pull >> validate >> train >> evaluate >> gate >> register >> done

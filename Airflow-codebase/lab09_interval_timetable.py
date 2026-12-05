"""Lab 6: catchup=True. On first unpause the scheduler creates one run for every missed interval."""

from datetime import datetime, timezone

from airflow.sdk import DAG
from airflow.timetables.interval import CronDataIntervalTimetable
from airflow.providers.standard.operators.python import PythonOperator


def report(ds, data_interval_start, data_interval_end, logical_date, **_):
    print(f"ds={ds}")
    print(f"data_interval_start={data_interval_start}")
    print(f"data_interval_end={data_interval_end}")
    print(f"logical_date={logical_date}")
    print(f"actually ran at {datetime.now(timezone.utc):%Y-%m-%d %H:%M:%S} UTC")


with DAG(
    dag_id="lab09_interval_timetable",
    start_date=datetime(2026, 11, 20),
    schedule=CronDataIntervalTimetable("0 0 * * *", timezone="UTC"),
    catchup=True,
    tags=["sen337", "week10", "catchup"],
) as dag:
    PythonOperator(task_id="report", python_callable=report)

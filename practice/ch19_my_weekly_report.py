# ruff: noqa
"""X19.1 starter: the weekly report, written the Airflow 2 way.

The first line only keeps the repository's own `tasks lint` quiet while this starter sits in
practice/. Delete it in your copy. Then:

TODO 1: run `tasks lint` on the file and fix every finding it reports.
TODO 2: move the Variable.get call from the top of the file into the function that needs it.
"""

from datetime import datetime

from airflow import DAG
from airflow.models import Variable
from airflow.operators.python import PythonOperator

from include.bakery.reports import write_weekly_report

week_start = Variable.get("report_week_start")  # TODO 2


def write_report():
    path, total = write_weekly_report(week_start)
    print(f"Week of {week_start}: {total:,.2f} written to {path.name}")


with DAG(
    dag_id="ch19_my_weekly_report",
    schedule_interval="0 6 * * 1",  # TODO 1 starts here
    start_date=datetime(2026, 9, 7),
    catchup=False,
    tags=["ch19"],
) as dag:
    PythonOperator(task_id="write_report", python_callable=write_report, retries=2)

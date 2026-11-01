"""X19.1 solution: the weekly report with Airflow 3 names and a cheap top.

Ruff reported schedule_interval (AIR301, the argument is now schedule), airflow.DAG (AIR311, now
airflow.sdk.DAG) and airflow.models.Variable (AIR311, now airflow.sdk.Variable), and
airflow.operators.python.PythonOperator (AIR312, now in the standard provider). Variable.get
sits inside write_report, so Airflow reads the Variable when the task runs and not every time it
reads the file; a Variable that does not exist yet no longer breaks the import.
"""

from datetime import datetime

from airflow.providers.standard.operators.python import PythonOperator
from airflow.sdk import DAG, Variable

from include.bakery.reports import write_weekly_report


def write_report():
    week_start = Variable.get("report_week_start")
    path, total = write_weekly_report(week_start)
    print(f"Week of {week_start}: {total:,.2f} written to {path.name}")


with DAG(
    dag_id="ch19_my_weekly_report",
    schedule="0 6 * * 1",
    start_date=datetime(2026, 9, 7),
    catchup=False,
    tags=["ch19"],
) as dag:
    PythonOperator(task_id="write_report", python_callable=write_report, retries=2)

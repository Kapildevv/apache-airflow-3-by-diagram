"""X16.1 solution: ch16_my_report_settings takes its shops and its folder from Variables.

The shop list is a JSON Variable read inside the task with deserialize_json=True, so it arrives
as a list. The folder is a plain string handed to the task through a template, which Airflow
fills in just before the task runs. Nothing asks for a Variable at the top of the file, where
the lookup would run every time Airflow parses it. Change either Variable and the next run
uses it with no edit here.
"""

from airflow.sdk import Variable, dag, task

from include.bakery.config import TIMEZONE, WAREHOUSE_CONN_ID
from include.bakery.reports import write_weekly_report_for


@dag(schedule=None, tags=["ch16"])
def ch16_my_report_settings():
    @task
    def write_report(folder: str, logical_date) -> None:
        shops = Variable.get("bakery_shops", deserialize_json=True)
        week_start = logical_date.in_timezone(TIMEZONE).start_of("week").to_date_string()
        path, total = write_weekly_report_for(week_start, shops, folder, WAREHOUSE_CONN_ID)
        print(f"Week of {week_start}: {total:,.2f} written to {path.name}")

    write_report(folder="{{ var.value.report_dir }}")


ch16_my_report_settings()

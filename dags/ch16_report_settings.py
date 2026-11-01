"""Chapter 16: ch16_report_settings writes the weekly report from Variables and its own connection.

The shop list (Variable bakery_shops) and the report folder (Variable report_dir) are changed in
the web page, not in this file. The folder reaches the task through a template and the shop list
through Variable.get inside the task, never at the top of the file. The warehouse is reached by
the connection id bakery_report, so no password lives in this repository. Figure 36.
"""

from airflow.sdk import Variable, dag, task

from include.bakery.config import TIMEZONE
from include.bakery.reports import write_weekly_report_for

REPORT_CONN_ID = "bakery_report"  # an id, not a secret: Airflow finds the host and password


@dag(schedule=None, tags=["ch16"])
def ch16_report_settings():
    @task
    def write_report(folder: str, logical_date) -> None:
        shops = Variable.get("bakery_shops", deserialize_json=True)  # a list: ["riverside", ...]
        week_start = logical_date.in_timezone(TIMEZONE).start_of("week").to_date_string()
        path, total = write_weekly_report_for(week_start, shops, folder, REPORT_CONN_ID)
        print(f"Week of {week_start}: {total:,.2f} written to {path.name}")

    write_report(folder="{{ var.value.report_dir }}")  # filled in just before the task runs


ch16_report_settings()

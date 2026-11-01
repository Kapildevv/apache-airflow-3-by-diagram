"""X16.1 starter: move the shop list and the report folder out of this file and into Variables.

Copy this file into dags/ and keep its name: the file name is the dag_id. As it stands the
report works, with the shops and the folder written into the code. Do the two TODOs, then:

  1. Make the two Variables, in the web page (Admin, Variables) or with the CLI:
       tasks airflow variables set report_dir /opt/airflow/data/reports
       tasks airflow variables set bakery_shops '["riverside","market_street","old_mill"]'
     (Windows PowerShell 5.1 strips the inner quotes of the second one: write each quote as \" .)
  2. Unpause ch16_my_report_settings and run it for the week of 14 September:
       tasks airflow dags trigger ch16_my_report_settings --logical-date 2026-09-14T00:00:00-04:00
  3. Set bakery_shops to two shops and run it again for 2026-09-15T00:00:00-04:00, which is the
     same week. The total changes and this file does not. Put all three shops back.
"""

from airflow.sdk import dag, task

from include.bakery.config import TIMEZONE, WAREHOUSE_CONN_ID
from include.bakery.reports import write_weekly_report_for

SHOPS = ["riverside", "market_street", "old_mill"]  # TODO 1: delete this line and read the Variable bakery_shops inside the task
REPORT_DIR = "/opt/airflow/data/reports"  # TODO 2: delete this line and pass the folder in as "{{ var.value.report_dir }}"


@dag(schedule=None, tags=["ch16"])
def ch16_my_report_settings():
    @task
    def write_report(logical_date) -> None:
        week_start = logical_date.in_timezone(TIMEZONE).start_of("week").to_date_string()
        path, total = write_weekly_report_for(week_start, SHOPS, REPORT_DIR, WAREHOUSE_CONN_ID)
        print(f"Week of {week_start}: {total:,.2f} written to {path.name}")

    write_report()


ch16_my_report_settings()

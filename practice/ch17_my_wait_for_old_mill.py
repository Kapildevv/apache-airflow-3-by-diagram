"""X17.1 starter: wait for Old Mill's late file two ways, then load the day.

Copy this file into dags/ and keep its name: the file name is the dag_id. Fill in the two
TODOs (the connection fs_default from chapter 17 must exist). Then:

  1. Make sure data/incoming/2026-09-23/ has no old_mill.csv (delete the copy if the chapter's
     run put one there), then unpause and start the DAG:
       tasks airflow dags unpause ch17_my_wait_for_old_mill
       tasks airflow dags trigger ch17_my_wait_for_old_mill --logical-date 2026-09-23T00:00:00-04:00
  2. Read the two waiting tasks' states with tasks airflow tasks states-for-dag-run
     ch17_my_wait_for_old_mill <run_id>.
  3. Copy data/late/2026-09-23/old_mill.csv into data/incoming/2026-09-23/ and read the states again.
  4. Count the week's rows (chapter 15's psql line): 21 rows, 14,004.55.
"""

from airflow.providers.common.sql.operators.sql import SQLExecuteQueryOperator
from airflow.providers.standard.operators.empty import EmptyOperator
from airflow.sdk import dag, task

from include.bakery.config import TIMEZONE, WAREHOUSE_CONN_ID
from include.bakery.tills import read_sales_lines, till_files
from include.bakery.warehouse import day_totals, insert_sales_lines, rebuild_sales_daily

SQL_DIR = "/opt/airflow/include/sql"  # include/sql as the containers see it
OLD_MILL_FILE = "incoming/{{ ds }}/old_mill.csv"  # under the path of fs_default


@dag(schedule=None, template_searchpath=[SQL_DIR], tags=["ch17"])
def ch17_my_wait_for_old_mill():
    create_tables = SQLExecuteQueryOperator(
        task_id="create_tables",
        conn_id=WAREHOUSE_CONN_ID,
        sql="create_tables.sql",
    )

    # TODO 1: replace this placeholder with a FileSensor named wait_reschedule that looks for
    #         OLD_MILL_FILE through fs_default, in reschedule mode, every 15 seconds, and gives up
    #         after 3600. (from airflow.providers.standard.sensors.filesystem import FileSensor)
    wait_reschedule = EmptyOperator(task_id="wait_reschedule")

    # TODO 2: replace this placeholder with a second FileSensor named wait_deferred for the same
    #         file, the same interval and timeout, that hands its wait to the triggerer.
    wait_deferred = EmptyOperator(task_id="wait_deferred")

    @task
    def load_day(logical_date) -> None:
        day = logical_date.in_timezone(TIMEZONE).to_date_string()
        files = till_files(day)
        lines = [line for file in files for line in read_sales_lines(file.stem, day)]
        inserted = insert_sales_lines(lines)
        rebuild_sales_daily(day)
        shops, revenue = day_totals(day)
        print(f"{day}: {len(files)} till files, {len(lines)} lines read, {inserted} new")
        print(f"{day}: {shops} shops, {revenue:,.2f}")

    create_tables >> [wait_reschedule, wait_deferred] >> load_day()


ch17_my_wait_for_old_mill()

"""X17.1 solution: ch17_my_wait_for_old_mill waits for Old Mill's file in two ways, then loads the day.

It is chapter 17's ch17_wait_for_old_mill under its own name. wait_reschedule checks, gives its
worker slot back and shows up_for_reschedule; wait_deferred has deferrable=True, so after one
check on the worker it shows deferred and the triggerer does the waiting. Both take their base
folder from the connection fs_default (path /opt/airflow/data), so the file is
incoming/<ds>/old_mill.csv under it. load_day is idempotent: with the file already loaded it
logs 0 new and the week keeps 21 rows.
"""

from airflow.providers.common.sql.operators.sql import SQLExecuteQueryOperator
from airflow.providers.standard.sensors.filesystem import FileSensor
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

    wait_reschedule = FileSensor(
        task_id="wait_reschedule",
        filepath=OLD_MILL_FILE,
        fs_conn_id="fs_default",
        mode="reschedule",
        poke_interval=15,
        timeout=3600,
    )

    wait_deferred = FileSensor(
        task_id="wait_deferred",
        filepath=OLD_MILL_FILE,
        fs_conn_id="fs_default",
        deferrable=True,
        poke_interval=15,
        timeout=3600,
    )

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

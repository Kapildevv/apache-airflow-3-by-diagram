"""X18.1 solution: ch18_my_load_with_retries retries the load and reads the decimal comma.

load_lines has retries=2 (three tries in all), a first wait of 10 seconds that doubles on each
retry (retry_exponential_backoff=2.0) and an execution_timeout of two minutes. On the first
backfill, 2026-09-30 fails all three tries with the same decimal.InvalidOperation, because
Riverside wrote one price as "2,80": a retry cannot change the data. Importing read_sales_lines
from include.bakery.prices (it reads the comma) and clearing load_lines of that run gives
success; Riverside's 2026-09-30 revenue is 443.25 and the week totals 13,824.50.
"""

from datetime import timedelta

import pendulum
from airflow.providers.common.sql.operators.sql import SQLExecuteQueryOperator
from airflow.sdk import CronDataIntervalTimetable, dag, task

from include.bakery.config import SHOPS, TIMEZONE, WAREHOUSE_CONN_ID
from include.bakery.prices import read_sales_lines
from include.bakery.warehouse import insert_sales_lines

SQL_DIR = "/opt/airflow/include/sql"  # include/sql as the containers see it


@dag(
    schedule=CronDataIntervalTimetable("0 0 * * *", timezone=TIMEZONE),
    start_date=pendulum.datetime(2026, 9, 7, tz=TIMEZONE),
    end_date=pendulum.datetime(2026, 10, 4, 23, tz=TIMEZONE),
    catchup=False,
    template_searchpath=[SQL_DIR],
    tags=["ch18"],
)
def ch18_my_load_with_retries():
    create_tables = SQLExecuteQueryOperator(
        task_id="create_tables",
        conn_id=WAREHOUSE_CONN_ID,
        sql="create_tables.sql",
    )

    @task(
        retries=2,
        retry_delay=timedelta(seconds=10),
        retry_exponential_backoff=2.0,
        execution_timeout=timedelta(minutes=2),
    )
    def load_lines(data_interval_start) -> int:
        day = data_interval_start.in_timezone(TIMEZONE).to_date_string()
        lines = [line for shop in SHOPS for line in read_sales_lines(shop, day)]
        inserted = insert_sales_lines(lines)
        print(f"Read {len(lines)} lines for {day}; {inserted} were new")
        return inserted

    build_daily = SQLExecuteQueryOperator(
        task_id="build_daily",
        conn_id=WAREHOUSE_CONN_ID,
        sql="load_sales_daily.sql",
    )

    create_tables >> load_lines() >> build_daily


ch18_my_load_with_retries()

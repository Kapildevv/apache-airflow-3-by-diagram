"""Chapter 12: ch12_load_sales_daily loads one day of till files into the warehouse per run.

Sam wants every day's till files in the warehouse, one day per run, safe to re-run.
The schedule is CronDataIntervalTimetable("0 0 * * *", timezone=TIMEZONE), so each run has
a data interval of one New York calendar day and starts after that day has ended. Three
tasks: create_tables runs chapter 7's create_tables.sql; load_lines reads the interval's
till files and inserts their lines (ON CONFLICT DO NOTHING); build_daily runs the templated
include/sql/load_sales_daily.sql, which deletes the interval's sales_daily rows and rebuilds
them from sales_lines (delete-then-insert). The DAG has no catchup; history is filled with a
backfill. Figures 28-30 and Plate 4.
"""

import pendulum
from airflow.providers.common.sql.operators.sql import SQLExecuteQueryOperator
from airflow.sdk import CronDataIntervalTimetable, dag, task

from include.bakery.config import SHOPS, TIMEZONE, WAREHOUSE_CONN_ID
from include.bakery.tills import read_sales_lines
from include.bakery.warehouse import insert_sales_lines

SQL_DIR = "/opt/airflow/include/sql"  # include/sql as the containers see it


@dag(
    schedule=CronDataIntervalTimetable("0 0 * * *", timezone=TIMEZONE),
    start_date=pendulum.datetime(2026, 9, 7, tz=TIMEZONE),
    end_date=pendulum.datetime(2026, 10, 4, 23, tz=TIMEZONE),  # the book's data stops on 4 October
    catchup=False,
    template_searchpath=[SQL_DIR],
    tags=["ch12"],
)
def ch12_load_sales_daily():
    create_tables = SQLExecuteQueryOperator(
        task_id="create_tables",
        conn_id=WAREHOUSE_CONN_ID,
        sql="create_tables.sql",
    )

    @task
    def load_lines(data_interval_start, data_interval_end) -> int:
        day = data_interval_start.in_timezone(TIMEZONE).to_date_string()
        print(f"data interval {data_interval_start} to {data_interval_end}")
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


ch12_load_sales_daily()

"""X12.2 solution: ch12_my_load_sales_daily loads one New York day of till files per run.

CronDataIntervalTimetable("0 0 * * *", timezone=TIMEZONE) gives each run an interval of one
New York calendar day (the run for 2026-09-14 has logical date and data_interval_start at
midnight on the 14th and starts after midnight on the 15th), so a backfill of 2026-09-14 to
2026-09-20 makes seven runs. load_lines inserts the day's lines (ON CONFLICT drops the three
lines Market Street's till sent twice on 2026-09-15); build_daily rebuilds the day's
sales_daily rows from the templated load_sales_daily.sql. The week gives 21 rows and
13,522.05, and a second backfill with --reprocess-behavior completed leaves both unchanged.
"""

import pendulum
from airflow.providers.common.sql.operators.sql import SQLExecuteQueryOperator
from airflow.sdk import CronDataIntervalTimetable, dag, task

from include.bakery.config import SHOPS, TIMEZONE, WAREHOUSE_CONN_ID
from include.bakery.tills import read_sales_lines
from include.bakery.warehouse import insert_sales_lines

SQL_DIR = "/opt/airflow/include/sql"


@dag(
    schedule=CronDataIntervalTimetable("0 0 * * *", timezone=TIMEZONE),
    start_date=pendulum.datetime(2026, 9, 7, tz=TIMEZONE),
    end_date=pendulum.datetime(2026, 10, 4, 23, tz=TIMEZONE),
    catchup=False,
    template_searchpath=[SQL_DIR],
    tags=["ch12"],
)
def ch12_my_load_sales_daily():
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


ch12_my_load_sales_daily()

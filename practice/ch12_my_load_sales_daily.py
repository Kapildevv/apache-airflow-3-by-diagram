"""X12.2 starter: write the interval loader ch12_my_load_sales_daily, then backfill a week.

Copy this file into dags/ and keep its name: the file name is the dag_id. The two SQL
tasks are written. Fill in the three TODOs so that each run loads the New York day its
data interval covers, then backfill 2026-09-14 to 2026-09-20 (the dry run must list
seven logical dates) and backfill it again with --reprocess-behavior completed.
Unpause the DAG first: a backfill's runs stay queued while it is paused.
"""

import pendulum
from airflow.providers.common.sql.operators.sql import SQLExecuteQueryOperator
from airflow.sdk import dag, task  # TODO 1 also needs CronDataIntervalTimetable

from include.bakery.config import SHOPS, TIMEZONE, WAREHOUSE_CONN_ID
from include.bakery.tills import read_sales_lines
from include.bakery.warehouse import insert_sales_lines

SQL_DIR = "/opt/airflow/include/sql"


@dag(
    # TODO 1: one run for each New York calendar day, made after the day ends.
    schedule=None,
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
        # TODO 2: the New York day this run's interval starts on, as 'YYYY-MM-DD'.
        day = "2026-09-08"
        print(f"data interval {data_interval_start} to {data_interval_end}")
        lines = [line for shop in SHOPS for line in read_sales_lines(shop, day)]
        inserted = insert_sales_lines(lines)
        print(f"Read {len(lines)} lines for {day}; {inserted} were new")
        return inserted

    # TODO 3: a SQLExecuteQueryOperator named build_daily that runs load_sales_daily.sql.

    create_tables >> load_lines()


ch12_my_load_sales_daily()

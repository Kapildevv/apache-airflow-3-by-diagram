"""X18.1 starter: add retries to the daily loader, backfill the week of 2026-09-28, fix the parser, clear 2026-09-30.

Copy this file into dags/ and keep its name: the file name is the dag_id. Then:

  1. Do TODO 1, unpause the DAG and backfill the week (the dates carry New York's offset):
       tasks airflow dags unpause ch18_my_load_with_retries
       tasks airflow backfill create --dag-id ch18_my_load_with_retries --from-date 2026-09-28T00:00:00-04:00 --to-date 2026-10-04T00:00:00-04:00 --max-active-runs 1
  2. Read the runs (tasks airflow dags list-runs ch18_my_load_with_retries) and the log of the
     failed run's load_lines: how many tries failed, and with what error?
  3. Do TODO 2, then clear load_lines of the failed run and everything after it (the web page's
     Clear button, or, for the run whose logical date is 2026-09-30 04:00 UTC):
       tasks airflow tasks clear ch18_my_load_with_retries -t load_lines -d -s 2026-09-30T04:00:00+00:00 -e 2026-09-30T04:00:00+00:00 -y
  4. Ask the warehouse for the week: Riverside's 2026-09-30 revenue is 443.25 and the week totals 13,824.50.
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

    # TODO 1: give load_lines two retries, a first wait of 10 seconds that doubles on each retry
    #         (retry_exponential_backoff=2.0) and an execution_timeout of two minutes.
    #         (from datetime import timedelta)
    @task
    def load_lines(data_interval_start) -> int:
        day = data_interval_start.in_timezone(TIMEZONE).to_date_string()
        # TODO 2 (after the backfill has failed): read the lines with include.bakery.prices instead,
        #        which accepts the decimal comma. Change the import above, not this line.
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

"""Chapter 18: ch18_load_with_retries is chapter 12's daily load, made to survive failures.

load_lines gets retries with an exponential backoff, an execution timeout and a failure callback.
take_lock is a setup task and release_lock its teardown: a lock file marks the day as being
loaded, and the teardown removes it even when the load fails. A decimal-comma price on
2026-09-30 fails the load however often it is tried; the fix is to import read_sales_lines from
include.bakery.prices instead of include.bakery.tills, then clear the failed task. Figures 39-40
and Plate 7.
"""

from datetime import timedelta

import pendulum
from airflow.providers.common.sql.operators.sql import SQLExecuteQueryOperator
from airflow.sdk import CronDataIntervalTimetable, dag, setup, task, teardown

from include.bakery.config import DATA_DIR, SHOPS, TIMEZONE, WAREHOUSE_CONN_ID
from include.bakery.tills import read_sales_lines  # the fix: include.bakery.prices
from include.bakery.warehouse import insert_sales_lines

SQL_DIR = "/opt/airflow/include/sql"  # include/sql as the containers see it
LOCK_DIR = DATA_DIR / "locks"  # one <day>.lock file while that day is being loaded


def tell_sam(context):
    """Runs once, after the last try has failed. Its output goes to the task's own log."""
    ti = context["ti"]
    print(f"LOAD FAILED: {ti.task_id} in {ti.run_id} after try {ti.try_number}: {context['exception']!r}")


@dag(
    schedule=CronDataIntervalTimetable("0 0 * * *", timezone=TIMEZONE),
    start_date=pendulum.datetime(2026, 9, 7, tz=TIMEZONE),
    end_date=pendulum.datetime(2026, 10, 4, 23, tz=TIMEZONE),
    catchup=False,
    template_searchpath=[SQL_DIR],
    tags=["ch18"],
)
def ch18_load_with_retries():
    @setup
    def take_lock(data_interval_start) -> None:
        lock = LOCK_DIR / f"{data_interval_start.in_timezone(TIMEZONE).to_date_string()}.lock"
        LOCK_DIR.mkdir(parents=True, exist_ok=True)
        lock.touch(exist_ok=False)  # FileExistsError if an earlier run left it behind
        print(f"Took {lock.name}")

    create_tables = SQLExecuteQueryOperator(
        task_id="create_tables",
        conn_id=WAREHOUSE_CONN_ID,
        sql="create_tables.sql",
    )

    @task(
        retries=2,
        retry_delay=timedelta(seconds=10),
        retry_exponential_backoff=2.0,
        max_retry_delay=timedelta(minutes=5),
        execution_timeout=timedelta(minutes=2),
        on_failure_callback=tell_sam,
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

    @teardown
    def release_lock(data_interval_start) -> None:
        lock = LOCK_DIR / f"{data_interval_start.in_timezone(TIMEZONE).to_date_string()}.lock"
        lock.unlink(missing_ok=True)
        print(f"Released {lock.name}")

    lock = take_lock()
    lock >> create_tables >> load_lines() >> build_daily >> release_lock().as_teardown(setups=lock)


ch18_load_with_retries()

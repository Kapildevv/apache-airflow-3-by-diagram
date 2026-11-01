"""Capstone, milestones 1, 2 and 5: capstone_load_daily loads one New York day of till files per run.

Maren wants every night's sales in the warehouse, safe to run twice. The schedule is an
interval timetable (chapter 12), so each run owns one New York calendar day and starts after
that day has ended. find_till_files lists the files that arrived for the day; load_till_file is
mapped over that list (chapter 10), one task instance for each file, so a missing file means
one instance fewer and not a failed run. Each instance reads its file with the decimal-comma
parser of include/bakery/prices.py (chapter 18) and inserts its lines with ON CONFLICT DO
NOTHING (include/bakery/capstone.py). total_the_day rebuilds the day's rows of sales_daily from
sales_lines (delete, then insert). Milestone 2 adds the Sunday publish: is_week_end is a branch that
leads to publish_week only on a Sunday's run, and publish_week declares the asset sales_daily as
its outlet with the week's first day as the event's extra, so six days of seven make no event
(chapter 14). Milestone 5 adds default_args for every task: two retries with a doubling wait for
the errors that pass by themselves, a two-minute execution_timeout and the failure callback
tell_sam, which runs once after the last try (chapter 18). Figure 42 and Plate 8.
"""

from datetime import timedelta
from pathlib import Path

import pendulum
from airflow.providers.common.sql.operators.sql import SQLExecuteQueryOperator
from airflow.sdk import Asset, CronDataIntervalTimetable, dag, task
from airflow.sdk.exceptions import AirflowFailException

from include.bakery.capstone import insert_new_lines, tell_sam
from include.bakery.config import TIMEZONE, WAREHOUSE_CONN_ID
from include.bakery.prices import read_sales_lines  # the decimal-comma parser; include.bakery.tills fails on 30 September
from include.bakery.tills import till_files

SQL_DIR = "/opt/airflow/include/sql"  # include/sql as the containers see it
SALES_DAILY = Asset("sales_daily")  # the weekly report's schedule names the same asset


@dag(
    schedule=CronDataIntervalTimetable("0 0 * * *", timezone=TIMEZONE),
    start_date=pendulum.datetime(2026, 9, 7, tz=TIMEZONE),
    end_date=pendulum.datetime(2026, 10, 4, 23, tz=TIMEZONE),  # the book's data stops on 4 October
    catchup=False,  # history is filled with a backfill
    max_active_runs=1,  # days run one after another: seven runs once raced to create the tables
    template_searchpath=[SQL_DIR],
    default_args={  # every task: retries for passing errors only (chapter 18)
        "retries": 2,
        "retry_delay": timedelta(seconds=10),
        "retry_exponential_backoff": 2.0,
        "max_retry_delay": timedelta(seconds=30),  # the wait doubles, up to this
        "execution_timeout": timedelta(minutes=2),
        "on_failure_callback": tell_sam,  # runs once, after the last try has failed
    },
    tags=["ch20"],
)
def capstone_load_daily():
    create_tables = SQLExecuteQueryOperator(
        task_id="create_tables",
        conn_id=WAREHOUSE_CONN_ID,
        sql="create_tables.sql",
    )

    @task
    def find_till_files(data_interval_start) -> list[str]:
        day = data_interval_start.in_timezone(TIMEZONE).to_date_string()
        paths = [str(path) for path in till_files(day)]
        if not paths:  # an empty list would only skip the day; no file at all is a failure
            raise AirflowFailException(f"No till files for {day}")
        print(f"{len(paths)} till files for {day}")
        return paths

    @task
    def load_till_file(path: str) -> int:
        shop, day = Path(path).stem, Path(path).parent.name
        lines = read_sales_lines(shop, day)
        new = insert_new_lines(lines)
        print(f"{shop} {day}: read {len(lines)} lines, {new} new")
        return new

    total_the_day = SQLExecuteQueryOperator(
        task_id="total_the_day",
        conn_id=WAREHOUSE_CONN_ID,
        sql="load_sales_daily.sql",
    )

    @task.branch
    def is_week_end(data_interval_start) -> str | None:
        day = data_interval_start.in_timezone(TIMEZONE)
        return "publish_week" if day.weekday() == 6 else None  # Monday is 0, Sunday is 6

    @task(outlets=[SALES_DAILY])
    def publish_week(data_interval_start, outlet_events) -> None:
        sunday = data_interval_start.in_timezone(TIMEZONE).date()
        week_start = sunday.subtract(days=6).isoformat()
        outlet_events[SALES_DAILY].extra = {"week_start": week_start}
        print(f"Week of {week_start} is complete in sales_daily")

    files = find_till_files()
    create_tables >> files
    load_till_file.expand(path=files) >> total_the_day >> is_week_end() >> publish_week()


capstone_load_daily()

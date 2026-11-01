"""Capstone, milestones 3 and 5: capstone_late_file waits for Old Mill's late till file, then repairs the day and its week.

Old Mill's file for 2026-09-23 arrives days late, and until it does the loader's day has two
shops and the week's total is short. Trigger this DAG for the late day with its logical date at
midnight New York (`tasks airflow dags trigger capstone_late_file -l 2026-09-23T00:00:00-04:00`).
wait_for_old_mill is a deferrable FileSensor (chapter 17): it hands the wait to the triggerer
and holds no worker slot. It looks for incoming/<ds>/old_mill.csv through the connection
fs_default, whose path is /opt/airflow/data. When the file is there, load_old_mill inserts that
one file's lines (ON CONFLICT DO NOTHING) and rebuilds the day's rows of sales_daily, and
publish_week_again makes a new sales_daily event for the day's week, which starts
capstone_weekly_report once more (chapter 14). Milestone 5 gives every task retries and the failure
callback tell_sam through default_args; there is no execution_timeout here, because the sensor
is meant to wait (its own timeout ends the wait after six hours). Figure 42 and Plate 8.
"""

from datetime import timedelta

import pendulum
from airflow.providers.standard.sensors.filesystem import FileSensor
from airflow.sdk import Asset, dag, task

from include.bakery.capstone import insert_new_lines, tell_sam
from include.bakery.config import TIMEZONE
from include.bakery.prices import read_sales_lines
from include.bakery.warehouse import day_totals, rebuild_sales_daily

SALES_DAILY = Asset("sales_daily")  # spelled exactly as in capstone_load_daily
OLD_MILL_FILE = "incoming/{{ ds }}/old_mill.csv"  # under the path of fs_default


@dag(
    schedule=None,
    default_args={"retries": 2, "retry_delay": timedelta(seconds=10), "on_failure_callback": tell_sam},
    tags=["ch20"],
)
def capstone_late_file():
    wait_for_old_mill = FileSensor(
        task_id="wait_for_old_mill",
        filepath=OLD_MILL_FILE,
        fs_conn_id="fs_default",
        deferrable=True,  # the triggerer waits, not a worker
        poke_interval=15,
        timeout=6 * 60 * 60,  # seconds: give up after six hours
    )

    @task
    def load_old_mill(logical_date) -> str:
        day = logical_date.in_timezone(TIMEZONE).to_date_string()
        lines = read_sales_lines("old_mill", day)
        new = insert_new_lines(lines)
        rebuild_sales_daily(day)
        shops, revenue = day_totals(day)
        print(f"old_mill {day}: read {len(lines)} lines, {new} new")
        print(f"{day}: {shops} shops, {revenue:,.2f}")
        return day

    @task(outlets=[SALES_DAILY])
    def publish_week_again(day: str, outlet_events) -> None:
        week_start = pendulum.parse(day, tz=TIMEZONE).start_of("week").to_date_string()  # the bakery's Monday
        outlet_events[SALES_DAILY].extra = {"week_start": week_start}
        print(f"Week of {week_start} is complete again in sales_daily")

    loaded = load_old_mill()
    wait_for_old_mill >> loaded  # nothing is loaded until the file is there
    publish_week_again(loaded)


capstone_late_file()

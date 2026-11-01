"""Chapter 15: ch15_check_day waits for ch15_load_day's run for the same logical date, then reports.

Sam wants a check that runs only after a day's load has finished. wait_for_load is an
ExternalTaskSensor: a task that waits until check_files in ch15_load_day is success for a run
whose logical date equals this run's. mode="reschedule" gives the worker slot back between
checks (the task shows up_for_reschedule); poke_interval is the seconds between checks and
timeout the seconds before the sensor gives up. report turns the logical date into the
bakery's day and logs what sales_daily holds for it. Trigger it with the logical date the
load will use, midnight New York of the day. Figures 34 and 35.
"""

from airflow.providers.standard.sensors.external_task import ExternalTaskSensor
from airflow.sdk import dag, task

from include.bakery.config import TIMEZONE
from include.bakery.warehouse import day_totals


@dag(schedule=None, tags=["ch15"])
def ch15_check_day():
    wait_for_load = ExternalTaskSensor(
        task_id="wait_for_load",
        external_dag_id="ch15_load_day",
        external_task_id="check_files",
        mode="reschedule",
        poke_interval=20,
        timeout=300,
    )

    @task
    def report(logical_date) -> None:
        day = logical_date.in_timezone(TIMEZONE).to_date_string()
        shops, revenue = day_totals(day)
        print(f"{day}: {shops} shops, {revenue:,.2f}")

    wait_for_load >> report()


ch15_check_day()

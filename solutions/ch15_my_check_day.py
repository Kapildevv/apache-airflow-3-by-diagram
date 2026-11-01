"""X15.1 solution: ch15_my_check_day waits for ch15_load_day's run of the same logical date, then reports.

It is chapter 15's ch15_check_day under its own name. The sensor matches the child run whose
logical date equals this run's, so trigger it with 2026-09-25T00:00:00-04:00, the date the
parent gave that day's child. A run with no logical date has nothing to match: the sensor
uses the moment the run was made as its date, and no child run has that date.
"""

from airflow.providers.standard.sensors.external_task import ExternalTaskSensor
from airflow.sdk import dag, task

from include.bakery.config import TIMEZONE
from include.bakery.warehouse import day_totals


@dag(schedule=None, tags=["ch15"])
def ch15_my_check_day():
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


ch15_my_check_day()

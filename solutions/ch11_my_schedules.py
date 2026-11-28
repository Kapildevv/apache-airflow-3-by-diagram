"""X11.1 solution: one daily schedule written as a preset, a cron string and a timedelta.

Switch the key in SCHEDULE between "preset", "cron" and "delta", save, and run

    tasks airflow dags test ch11_my_schedules 2026-09-09

The task prints CronTriggerTimetable for the preset and the cron string, and
DeltaTriggerTimetable for the timedelta: on 3.4.0 a bare cron string and a preset are
both cron trigger timetables, and a timedelta is a delta trigger timetable. The
start_date and end_date are written with pendulum in New York, so the cron forms run
at midnight New York time. The timedelta repeats every 24 hours from the start_date.
"""

from datetime import timedelta

import pendulum
from airflow.sdk import dag, task

from include.bakery.config import TIMEZONE

FORMS = {"preset": "@daily", "cron": "0 0 * * *", "delta": timedelta(days=1)}
SCHEDULE = FORMS["preset"]


@dag(
    schedule=SCHEDULE,
    start_date=pendulum.datetime(2026, 9, 8, tz=TIMEZONE),
    end_date=pendulum.datetime(2026, 9, 14, 23, tz=TIMEZONE),
    tags=["ch11"],
)
def ch11_my_schedules():
    @task
    def show_timetable(dag):  # a parameter named dag receives the DAG itself
        print(type(dag.timetable).__name__)

    show_timetable()


ch11_my_schedules()

"""X11.1 starter: write one daily schedule three ways and read each timetable.

Copy this file into dags/ and keep its name: the file name is the dag_id.
The DAG's only task prints the class of its own timetable, which is how you read it.
Fill in the two TODOs. Then, for each of the three forms of SCHEDULE, save the file and run

    tasks airflow dags test ch11_my_schedules 2026-09-09

The three forms are the preset "@daily", the cron string "0 0 * * *" and
timedelta(days=1) (add `from datetime import timedelta` for the last). The task's
line should read CronTriggerTimetable for the first two and DeltaTriggerTimetable for
the third. `tasks airflow dags details ch11_my_schedules` shows the summary of each.
"""

import pendulum  # noqa: F401  (TODO 2 needs it)
from airflow.sdk import dag, task

# TODO 1: write the schedule as the preset "@daily". After you have run it, change this
#         line to the cron string, then to the timedelta, and run it again each time.
SCHEDULE = None


@dag(
    schedule=SCHEDULE,
    # TODO 2: start_date 2026-09-08 and end_date 2026-09-14 at 23:00, both in
    #         America/New_York, written with pendulum.datetime(..., tz=...).
    start_date=None,
    end_date=None,
    tags=["ch11"],
)
def ch11_my_schedules():
    @task
    def show_timetable(dag):  # a parameter named dag receives the DAG itself
        print(type(dag.timetable).__name__)

    show_timetable()


ch11_my_schedules()

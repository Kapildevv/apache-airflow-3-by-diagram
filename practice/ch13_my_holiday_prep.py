"""X13.1 starter: list the five event dates, check them with the test, and find a run in the Calendar view.

Copy this file into dags/ and keep its name: the file name is the dag_id.
Read data/reference/holidays.csv (it has five holidays). Fill in the two TODOs. Then run

    tasks test tests/test_ch13_holiday_dates.py

and, with the DAG still paused, make one run of an event with its full timestamp (06:00 in New
York is 11:00 UTC from 1 November 2026) and look for it in the DAG's Calendar tab:

    tasks airflow dags test ch13_my_holiday_prep 2026-11-23T11:00:00+00:00
"""

import pendulum  # noqa: F401  (TODO 1 needs it)
from airflow.sdk import dag, task
from airflow.timetables.events import EventsTimetable  # noqa: F401  (TODO 2 needs it)

from include.bakery.config import TIMEZONE  # noqa: F401  (TODO 1 needs it)

# TODO 1: one pendulum.datetime(year, month, day, 6, tz=TIMEZONE) for each holiday in the CSV,
#         three days before it, in date order.
EVENT_DATES = []


@dag(
    # TODO 2: schedule=EventsTimetable(EVENT_DATES). The default catchup (off) is what you want.
    schedule=None,
    tags=["ch13"],
)
def ch13_my_holiday_prep():
    @task
    def show_dates(logical_date, data_interval_start, data_interval_end):
        print(f"logical_date:        {logical_date}")
        print(f"data_interval_start: {data_interval_start}")
        print(f"data_interval_end:   {data_interval_end}")

    show_dates()


ch13_my_holiday_prep()

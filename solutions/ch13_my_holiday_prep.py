"""X13.1 solution: five event dates at 06:00 New York, three days before each holiday in the CSV.

The holidays are 2026-10-31, 11-26, 12-24, 12-31 and 2027-02-14, so the events are
28 October, 23 November, 21 and 28 December and 11 February. Each date carries its zone
(pendulum, tz=TIMEZONE), so 06:00 is 10:00 UTC on 28 October and 11:00 UTC after the clocks
go back on 1 November. `tasks test tests/test_ch13_holiday_dates.py` checks the list against
the CSV. The run for an event is made with

    tasks airflow dags test ch13_my_holiday_prep 2026-11-23T11:00:00+00:00

and shows in the Calendar tab on 23 November at 06:00 (page set to New York time).
"""

import pendulum
from airflow.sdk import dag, task
from airflow.timetables.events import EventsTimetable

from include.bakery.config import TIMEZONE

EVENT_DATES = [
    pendulum.datetime(2026, 10, 28, 6, tz=TIMEZONE),
    pendulum.datetime(2026, 11, 23, 6, tz=TIMEZONE),
    pendulum.datetime(2026, 12, 21, 6, tz=TIMEZONE),
    pendulum.datetime(2026, 12, 28, 6, tz=TIMEZONE),
    pendulum.datetime(2027, 2, 11, 6, tz=TIMEZONE),
]


@dag(
    schedule=EventsTimetable(EVENT_DATES),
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

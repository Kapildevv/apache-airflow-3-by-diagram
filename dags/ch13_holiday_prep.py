"""Chapter 13: ch13_holiday_prep runs at 06:00 New York time, three days before each holiday.

Tobi approves holiday prices before they go live and wants them prepared three days ahead.
A cron string cannot say five unrelated dates, so the DAG sets schedule=EventsTimetable(EVENT_DATES):
one run at each listed time, with the logical date and both ends of the data interval at the
event time. EVENT_DATES is a constant written with pendulum in the bakery's zone, so the
file reads nothing when Airflow parses it; tests/test_ch13_holiday_dates.py checks the list
against data/reference/holidays.csv. prepare_prices logs the run's dates and looks up the
holiday it is preparing for, inside the task. Figure 31.
"""

import pendulum
from airflow.sdk import dag, task
from airflow.timetables.events import EventsTimetable

from include.bakery.config import TIMEZONE
from include.bakery.holidays import holiday_after

# 06:00 in New York, three days before each holiday in data/reference/holidays.csv.
EVENT_DATES = [
    pendulum.datetime(2026, 10, 28, 6, tz=TIMEZONE),  # Halloween, 31 October
    pendulum.datetime(2026, 11, 23, 6, tz=TIMEZONE),  # Thanksgiving, 26 November
    pendulum.datetime(2026, 12, 21, 6, tz=TIMEZONE),  # Christmas Eve, 24 December
    pendulum.datetime(2026, 12, 28, 6, tz=TIMEZONE),  # New Year's Eve, 31 December
    pendulum.datetime(2027, 2, 11, 6, tz=TIMEZONE),  # Valentine's Day, 14 February
]


@dag(
    schedule=EventsTimetable(EVENT_DATES),
    catchup=False,
    tags=["ch13"],
)
def ch13_holiday_prep():
    @task
    def prepare_prices(dag_run, logical_date, data_interval_start, data_interval_end):
        shop_time = logical_date.in_timezone(TIMEZONE)
        print(f"logical_date:        {logical_date} ({shop_time:%H:%M} in {TIMEZONE})")
        print(f"run_after:           {dag_run.run_after}")
        print(f"data_interval_start: {data_interval_start}")
        print(f"data_interval_end:   {data_interval_end}")
        holiday = holiday_after(logical_date, days=3)
        if holiday is None:
            print("No holiday three days after this run.")
        else:
            print(f"Preparing prices for {holiday[1]} on {holiday[0]}")

    prepare_prices()


ch13_holiday_prep()

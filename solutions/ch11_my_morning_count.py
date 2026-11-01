"""X11.2 solution: ch11_my_morning_count fills the week 2026-09-15 to 2026-09-21.

With catchup=True, unpausing creates one run for each 06:00 New York between start_date
and end_date: seven runs, logical dates 2026-09-15 to 2026-09-21 at 10:00 UTC (06:00
New York time while New York keeps summer time). Each run's data_interval_start equals
its data_interval_end, a trigger timetable's zero-width interval, and each counts the
3 till files of the day before (2026-09-14 to 2026-09-20). With catchup=False and the
same past end_date, unpausing creates no run.
"""

import pendulum
from airflow.sdk import CronTriggerTimetable, dag, task

from include.bakery.clock import day_before
from include.bakery.config import TIMEZONE
from include.bakery.tills import till_files


@dag(
    schedule=CronTriggerTimetable("0 6 * * *", timezone=TIMEZONE),
    start_date=pendulum.datetime(2026, 9, 15, tz=TIMEZONE),
    end_date=pendulum.datetime(2026, 9, 21, 23, tz=TIMEZONE),
    catchup=True,
    tags=["ch11"],
)
def ch11_my_morning_count():
    @task
    def count_files(logical_date, data_interval_start, data_interval_end) -> int:
        day = day_before(logical_date)
        shop_time = logical_date.in_timezone(TIMEZONE)
        print(f"logical_date:        {logical_date} ({shop_time:%H:%M} in {TIMEZONE})")
        print(f"data_interval_start: {data_interval_start}")
        print(f"data_interval_end:   {data_interval_end}")
        found = len(till_files(day))
        print(f"{found} till files for {day}")
        return found

    count_files()


ch11_my_morning_count()

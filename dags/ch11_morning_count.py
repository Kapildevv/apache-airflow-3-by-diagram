"""Chapter 11: ch11_morning_count starts by itself at 06:00 New York time.

Maren wants the count of yesterday's till files ready at 06:00 shop time. The DAG
sets schedule=CronTriggerTimetable("0 6 * * *", timezone=TIMEZONE), a start_date and an
end_date written with pendulum in the bakery's zone, and catchup=True, so unpausing it
creates one run for each 06:00 from 2026-09-08 to 2026-09-14. count_files logs the
run's logical date and data interval (the same moment twice: a trigger timetable gives
the interval no width) and counts the till files of the day before the logical date, on
the bakery's clock. Figures 24-27.
"""

import pendulum
from airflow.sdk import CronTriggerTimetable, dag, task

from include.bakery.clock import day_before
from include.bakery.config import TIMEZONE
from include.bakery.tills import till_files


@dag(
    schedule=CronTriggerTimetable("0 6 * * *", timezone=TIMEZONE),
    start_date=pendulum.datetime(2026, 9, 8, tz=TIMEZONE),
    end_date=pendulum.datetime(2026, 9, 14, 23, tz=TIMEZONE),
    catchup=True,
    tags=["ch11"],
)
def ch11_morning_count():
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


ch11_morning_count()

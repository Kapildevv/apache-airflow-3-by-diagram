"""X11.2 starter: make ch11_my_morning_count fill the week 2026-09-15 to 2026-09-21.

Copy this file into dags/ and keep its name: the file name is the dag_id.
It is chapter 11's morning count with the dates and catchup left for you. Fill in
the TODOs, then, BEFORE you unpause it, write down how many runs you expect and
their logical dates (`tasks airflow dags next-execution ch11_my_morning_count -n 7`
lists them once catchup is on, and does not stop at end_date; with catchup off and a past
end_date it prints None). Unpause the DAG, then
open the Runs tab and a run's page: each run's logical date, data interval and the
file count in its log should match your prediction.
"""

import pendulum  # noqa: F401  (TODO 1 needs it)
from airflow.sdk import CronTriggerTimetable, dag, task

from include.bakery.clock import day_before
from include.bakery.config import TIMEZONE
from include.bakery.tills import till_files


@dag(
    schedule=CronTriggerTimetable("0 6 * * *", timezone=TIMEZONE),
    # TODO 1: start_date 2026-09-15 00:00 and end_date 2026-09-21 23:00, New York time.
    start_date=None,
    end_date=None,
    # TODO 2: with catchup off, how many runs does unpausing make for a past week? Try it,
    #         then turn catchup on, save, and wait for Airflow to read the file again.
    catchup=False,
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

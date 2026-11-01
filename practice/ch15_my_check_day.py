"""X15.1 starter: finish the sensor and the report of ch15_my_check_day.

Copy this file into dags/ and keep its name: the file name is the dag_id. Fill in the two
TODOs, unpause ch15_my_check_day, ch15_load_day and ch15_rebuild_week, and then:

  1. Pause ch15_load_day, then press the button for the week again with a date the parent has
     not used (every child run for that week is cleared and waits, queued):
       tasks airflow dags pause ch15_load_day
       tasks airflow dags trigger ch15_rebuild_week --logical-date 2026-09-26T00:00:00-04:00
  2. Start the check with the logical date the load uses (midnight New York of the day):
       tasks airflow dags trigger ch15_my_check_day --logical-date 2026-09-25T00:00:00-04:00
     Read wait_for_load's state, then unpause the child: tasks airflow dags unpause ch15_load_day
  3. Read the report's line in its log (unfold Post Execute).
  4. Trigger ch15_my_check_day once with no date, and say why the sensor cannot match anything.
"""

from airflow.providers.standard.operators.empty import EmptyOperator
from airflow.sdk import dag, task

from include.bakery.config import TIMEZONE
from include.bakery.warehouse import day_totals


@dag(schedule=None, tags=["ch15"])
def ch15_my_check_day():
    # TODO 1: replace this placeholder with an ExternalTaskSensor named wait_for_load that waits
    #         for check_files in ch15_load_day, in reschedule mode, checking every 20 seconds and
    #         giving up after 300. (from airflow.providers.standard.sensors.external_task import ...)
    wait_for_load = EmptyOperator(task_id="wait_for_load")

    @task
    def report(logical_date) -> None:
        day = logical_date.in_timezone(TIMEZONE).to_date_string()
        shops, revenue = day_totals(day)
        # TODO 2: print one line, "<day>: <shops> shops, <revenue>", the revenue with a comma
        #         between thousands and two decimals.
        pass

    wait_for_load >> report()


ch15_my_check_day()

"""X14.2 starter: finish the guard, the outlet and the event extra of ch14_my_load_and_publish.

Copy this file into dags/ and keep its name: the file name is the dag_id. Fill in the two
TODOs. Then trigger it with no date and read the guard's message in the task's log:

    tasks airflow dags trigger ch14_my_load_and_publish

Backfill 2026-09-14 to 2026-09-20 (one day at a time), and find the week's asset event, with
its extra, on the Assets page. Unpause ch14_my_load_and_publish first (a backfill's runs stay
queued while it is paused) and ch14_weekly_report, the consumer.
"""

import pendulum
from airflow.providers.common.sql.operators.sql import SQLExecuteQueryOperator
from airflow.sdk import Asset, CronDataIntervalTimetable, dag, task
from airflow.sdk.exceptions import AirflowFailException  # noqa: F401  (TODO 1 needs it)

from include.bakery.config import SHOPS, TIMEZONE, WAREHOUSE_CONN_ID
from include.bakery.tills import read_sales_lines
from include.bakery.warehouse import insert_sales_lines

SQL_DIR = "/opt/airflow/include/sql"  # include/sql as the containers see it
SALES_DAILY = Asset("sales_daily")  # the name and the URI are both "sales_daily"


@dag(
    schedule=CronDataIntervalTimetable("0 0 * * *", timezone=TIMEZONE),
    start_date=pendulum.datetime(2026, 9, 7, tz=TIMEZONE),
    end_date=pendulum.datetime(2026, 10, 4, 23, tz=TIMEZONE),  # the book's data stops on 4 October
    catchup=False,
    template_searchpath=[SQL_DIR],
    tags=["ch14"],
)
def ch14_my_load_and_publish():
    @task
    def check_interval(data_interval_start=None):
        # TODO 1: a run made with no date has no data interval, so this parameter keeps its
        #         default, None. Stop such a run here with AirflowFailException and a message
        #         that says why, before create_tables touches the warehouse.
        pass

    create_tables = SQLExecuteQueryOperator(
        task_id="create_tables",
        conn_id=WAREHOUSE_CONN_ID,
        sql="create_tables.sql",
    )

    @task
    def load_lines(data_interval_start, data_interval_end) -> int:
        day = data_interval_start.in_timezone(TIMEZONE).to_date_string()
        print(f"data interval {data_interval_start} to {data_interval_end}")
        lines = [line for shop in SHOPS for line in read_sales_lines(shop, day)]
        inserted = insert_sales_lines(lines)
        print(f"Read {len(lines)} lines for {day}; {inserted} were new")
        return inserted

    build_daily = SQLExecuteQueryOperator(
        task_id="build_daily",
        conn_id=WAREHOUSE_CONN_ID,
        sql="load_sales_daily.sql",
    )

    @task.branch
    def is_week_end(data_interval_start) -> str | None:
        day = data_interval_start.in_timezone(TIMEZONE)
        return "publish_week" if day.weekday() == 6 else None  # Monday is 0, Sunday is 6

    # TODO 2, part 1: make this task the producer of SALES_DAILY, so that a success announces the
    #         asset: give @task the argument outlets=[SALES_DAILY].
    @task
    def publish_week(data_interval_start, outlet_events) -> None:
        sunday = data_interval_start.in_timezone(TIMEZONE).date()
        week_start = sunday.subtract(days=6).isoformat()
        # TODO 2, part 2: put {"week_start": week_start} on this task's asset event as extra.
        print(f"Week of {week_start} is complete in sales_daily")

    check_interval() >> create_tables >> load_lines() >> build_daily >> is_week_end() >> publish_week()


ch14_my_load_and_publish()

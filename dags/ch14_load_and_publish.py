"""Chapter 14: ch14_load_and_publish loads a day a run and tells the world once a week.

Maren's weekly report must run when the warehouse holds the whole week's sales. This is
chapter 12's loader with three changes. check_interval stops a run that has no data
interval (one started with no date) before it touches the warehouse. A @task.branch,
is_week_end, leads to publish_week only on a Sunday's run. publish_week declares the
asset sales_daily as its outlet and attaches the week's first day to the asset event as
extra, so the six other days make no event. Figure 32 and Plate 5.
"""

import pendulum
from airflow.providers.common.sql.operators.sql import SQLExecuteQueryOperator
from airflow.sdk import Asset, CronDataIntervalTimetable, dag, task
from airflow.sdk.exceptions import AirflowFailException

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
def ch14_load_and_publish():
    @task
    def check_interval(data_interval_start=None):
        # A run made with no date has no data interval, so the parameter keeps its default.
        if data_interval_start is None:
            raise AirflowFailException("This run has no data interval, so there is no day to load.")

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

    @task(outlets=[SALES_DAILY])
    def publish_week(data_interval_start, outlet_events) -> None:
        sunday = data_interval_start.in_timezone(TIMEZONE).date()
        week_start = sunday.subtract(days=6).isoformat()
        outlet_events[SALES_DAILY].extra = {"week_start": week_start}
        print(f"Week of {week_start} is complete in sales_daily")

    check_interval() >> create_tables >> load_lines() >> build_daily >> is_week_end() >> publish_week()


ch14_load_and_publish()

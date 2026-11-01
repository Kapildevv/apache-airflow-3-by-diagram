"""Chapter 15: ch15_rebuild_week is the parent DAG: one run rebuilds a week by starting ch15_load_day.

Sam wants one button for a whole week. Trigger this DAG with a logical date inside the week
(midnight New York of any day; write the offset, -04:00 in September). plan_week turns it
into the week's Monday and returns seven (logical date, conf) pairs, one for each day.
expand_kwargs (chapter 10) makes one TriggerDagRunOperator task instance for each pair. Each
starts a run of the child with that logical date, midnight New York of the day, and the conf
{"day": "<date>"}. wait_for_completion=True with deferrable=True hands the wait to the
triggerer, so no worker slot is held while a child runs. reset_dag_run=True lets the button
be pressed twice. create_tables runs first so that seven children never create the tables at
once. Figures 34 and 35.
"""

from airflow.providers.common.sql.operators.sql import SQLExecuteQueryOperator
from airflow.providers.standard.operators.trigger_dagrun import TriggerDagRunOperator
from airflow.sdk import dag, task

from include.bakery.config import TIMEZONE, WAREHOUSE_CONN_ID

SQL_DIR = "/opt/airflow/include/sql"  # include/sql as the containers see it


@dag(schedule=None, template_searchpath=[SQL_DIR], tags=["ch15"])
def ch15_rebuild_week():
    create_tables = SQLExecuteQueryOperator(
        task_id="create_tables",
        conn_id=WAREHOUSE_CONN_ID,
        sql="create_tables.sql",
    )

    @task
    def plan_week(logical_date) -> list[dict]:
        monday = logical_date.in_timezone(TIMEZONE).start_of("week")  # the bakery's Monday
        days = [monday.add(days=offset) for offset in range(7)]
        return [{"logical_date": day.isoformat(), "conf": {"day": day.to_date_string()}} for day in days]

    start_day = TriggerDagRunOperator.partial(
        task_id="start_day",
        trigger_dag_id="ch15_load_day",
        wait_for_completion=True,
        deferrable=True,
        poke_interval=10,
        reset_dag_run=True,
    ).expand_kwargs(plan_week())

    create_tables >> start_day


ch15_rebuild_week()

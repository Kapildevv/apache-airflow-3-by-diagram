"""X15.2 solution: ch15_my_rebuild_week is chapter 15's parent DAG under its own name.

plan_week returns seven (logical date, conf) pairs for the week that holds its own logical
date; expand_kwargs makes one trigger task instance for each. wait_for_completion=True with
deferrable=True hands each wait to the triggerer, so no worker slot is held while a child
runs; reset_dag_run=True clears a child run that already exists for that date, so the button
can be pressed twice. While ch15_load_day is paused its runs stay queued and the trigger
tasks stay deferred.
"""

from airflow.providers.common.sql.operators.sql import SQLExecuteQueryOperator
from airflow.providers.standard.operators.trigger_dagrun import TriggerDagRunOperator
from airflow.sdk import dag, task

from include.bakery.config import TIMEZONE, WAREHOUSE_CONN_ID

SQL_DIR = "/opt/airflow/include/sql"  # include/sql as the containers see it


@dag(schedule=None, template_searchpath=[SQL_DIR], tags=["ch15"])
def ch15_my_rebuild_week():
    create_tables = SQLExecuteQueryOperator(
        task_id="create_tables",
        conn_id=WAREHOUSE_CONN_ID,
        sql="create_tables.sql",
    )

    @task
    def plan_week(logical_date) -> list[dict]:
        monday = logical_date.in_timezone(TIMEZONE).start_of("week")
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


ch15_my_rebuild_week()

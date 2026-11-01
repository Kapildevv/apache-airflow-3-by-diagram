"""X15.2 starter: finish the trigger task of ch15_my_rebuild_week.

Copy this file into dags/ and keep its name: the file name is the dag_id. Fill in the TODO,
unpause ch15_my_rebuild_week and ch15_load_day, and then:

  1. Run it for the week of 14 September (a logical date inside that week, with the offset):
       tasks airflow dags trigger ch15_my_rebuild_week --logical-date 2026-09-14T00:00:00-04:00
     Expect 7 child runs and 7 trigger tasks, all success, and 21 rows for the week in
     sales_daily totalling 13,522.05.
  2. Pause ch15_load_day and press the button again (a new logical date in the same week):
       tasks airflow dags trigger ch15_my_rebuild_week --logical-date 2026-09-15T00:00:00-04:00
     Read the child runs' state and the trigger tasks' state. Unpause the child afterwards.
"""

from airflow.providers.common.sql.operators.sql import SQLExecuteQueryOperator
from airflow.providers.standard.operators.empty import EmptyOperator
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

    # TODO: replace this placeholder with TriggerDagRunOperator.partial(...).expand_kwargs(plan_week()).
    #       Task id start_day, starting ch15_load_day. Wait for each child to finish without
    #       holding a worker slot while it runs, check every 10 seconds, and clear an existing
    #       child run for that date instead of failing. (from airflow.providers.standard.operators.trigger_dagrun import ...)
    start_day = EmptyOperator(task_id="start_day")
    plan_week() >> start_day

    create_tables >> start_day


ch15_my_rebuild_week()

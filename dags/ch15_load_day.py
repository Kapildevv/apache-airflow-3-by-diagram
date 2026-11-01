"""Chapter 15: ch15_load_day is the child DAG: it loads the one day its run's conf names.

Sam's week rebuild starts this DAG once for each day. Nothing schedules it (schedule=None);
a parent starts it, or you do, with a conf like {"day": "2026-09-24"}. The run's logical
date says which run it is (the sensor in ch15_check_day matches it); the conf says what to
load. load_day reads the till files that are there, so a missing file does not stop the
others, rebuilds that day of sales_daily, and returns the day. check_files then fails the
run, naming each shop whose file is missing. create_tables runs chapter 7's SQL first.
Figures 34 and 35.
"""

from airflow.providers.common.sql.operators.sql import SQLExecuteQueryOperator
from airflow.sdk import dag, task
from airflow.sdk.exceptions import AirflowFailException

from include.bakery.config import SHOPS, WAREHOUSE_CONN_ID
from include.bakery.tills import read_sales_lines, till_files
from include.bakery.warehouse import insert_sales_lines, rebuild_sales_daily

SQL_DIR = "/opt/airflow/include/sql"  # include/sql as the containers see it


@dag(schedule=None, template_searchpath=[SQL_DIR], tags=["ch15"])
def ch15_load_day():
    create_tables = SQLExecuteQueryOperator(
        task_id="create_tables",
        conn_id=WAREHOUSE_CONN_ID,
        sql="create_tables.sql",
    )

    @task
    def load_day(dag_run) -> str:
        day = dag_run.conf["day"]  # set by whoever started this run
        files = till_files(day)  # only the files that are there
        lines = [line for file in files for line in read_sales_lines(file.stem, day)]
        inserted = insert_sales_lines(lines)
        rebuild_sales_daily(day)
        print(f"{day}: {len(files)} till files, {len(lines)} lines read, {inserted} new")
        return day

    @task
    def check_files(day: str) -> None:
        found = {file.stem for file in till_files(day)}
        missing = [f"{shop}.csv" for shop in SHOPS if shop not in found]
        if missing:
            raise AirflowFailException(f"No till file for {day}: {', '.join(missing)}")

    loaded = load_day()
    create_tables >> loaded
    check_files(loaded)


ch15_load_day()

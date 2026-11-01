"""Chapter 7: prepare the warehouse with classic operators beside a @task.

Sam asks for the warehouse tables, 2026-09-08's sales lines as a first test,
and a count of last night's till files. Five tasks answer it: an
EmptyOperator starts the run, a SQLExecuteQueryOperator runs
include/sql/create_tables.sql, a BashOperator counts the till files, a @task
inserts the day's lines through a PostgresHook, and a PythonOperator logs how
many rows the warehouse holds for the day. Teaches the four operators and
their provider import paths, template_searchpath, and the hook behind an
operator. Figures 16 and 17.
"""

from airflow.providers.common.sql.operators.sql import SQLExecuteQueryOperator
from airflow.providers.standard.operators.bash import BashOperator
from airflow.providers.standard.operators.empty import EmptyOperator
from airflow.providers.standard.operators.python import PythonOperator
from airflow.sdk import dag, task

from include.bakery.config import INCOMING_DIR, SHOPS, WAREHOUSE_CONN_ID
from include.bakery.tills import read_sales_lines
from include.bakery.warehouse import count_warehouse_lines, insert_sales_lines

DAY = "2026-09-08"  # chapters 6 to 8 use this one date
SQL_DIR = "/opt/airflow/include/sql"  # include/sql as the containers see it


def print_row_count() -> None:
    print(f"sales_lines holds {count_warehouse_lines(DAY)} rows for {DAY}")


@dag(schedule=None, tags=["ch07"], template_searchpath=[SQL_DIR])
def ch07_prepare_warehouse():
    start = EmptyOperator(task_id="start")

    create_tables = SQLExecuteQueryOperator(
        task_id="create_tables",
        conn_id=WAREHOUSE_CONN_ID,
        sql="create_tables.sql",
    )

    count_till_files = BashOperator(
        task_id="count_till_files",
        bash_command=f"ls {INCOMING_DIR / DAY}/*.csv | wc -l",
    )

    @task
    def insert_lines() -> int:
        lines = [line for shop in SHOPS for line in read_sales_lines(shop, DAY)]
        inserted = insert_sales_lines(lines)
        print(f"Inserted {inserted} new sales lines for {DAY}")
        return inserted

    log_row_count = PythonOperator(task_id="log_row_count", python_callable=print_row_count)

    start >> [create_tables, count_till_files]
    create_tables >> insert_lines() >> log_row_count


ch07_prepare_warehouse()

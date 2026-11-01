"""X7.1 starter: write ch07_my_prepare_warehouse, a DAG with all four operators.

Copy this file into dags/ and keep its name: the file name is the dag_id.
Fill in the TODOs, save, and run it twice with

    tasks airflow dags test ch07_my_prepare_warehouse 2026-09-08

Both runs should end in state=success, the Bash task should print 3, and the
PythonOperator should log 254 rows. The starter already loads, so Airflow
lists it while you work.
"""

from airflow.providers.standard.operators.empty import EmptyOperator
from airflow.sdk import dag

# TODO 1: import SQLExecuteQueryOperator, BashOperator and PythonOperator (and
#         `task` from airflow.sdk), each from the provider that holds it, and
#         PostgresHook from the postgres provider.
from include.bakery.config import INCOMING_DIR, SHOPS, WAREHOUSE_CONN_ID  # noqa: F401
from include.bakery.tills import read_sales_lines  # noqa: F401
from include.bakery.warehouse import insert_sales_lines  # noqa: F401

DAY = "2026-09-08"
SQL_DIR = "/opt/airflow/include/sql"  # include/sql as the containers see it


# TODO 2: write print_row_count(). It builds a PostgresHook for WAREHOUSE_CONN_ID,
#         counts the sales_lines of DAY with get_first and one %s query
#         parameter (WHERE DATE(sold_at) = %s), and prints the count.


@dag(schedule=None, tags=["ch07"])  # TODO 3: add template_searchpath=[SQL_DIR]
def ch07_my_prepare_warehouse():
    start = EmptyOperator(task_id="start")

    # TODO 4: create_tables, a SQLExecuteQueryOperator that runs create_tables.sql
    #         on the connection WAREHOUSE_CONN_ID.
    # TODO 5: count_till_files, a BashOperator that counts the CSV files in
    #         INCOMING_DIR / DAY with ls and wc -l.
    # TODO 6: insert_lines, a @task that reads the lines of every shop in SHOPS
    #         with read_sales_lines, passes them to insert_sales_lines and prints
    #         how many were new.
    # TODO 7: log_row_count, a PythonOperator that calls print_row_count.
    # TODO 8: arrows: start before create_tables and count_till_files;
    #         create_tables, then insert_lines, then log_row_count.
    start


ch07_my_prepare_warehouse()

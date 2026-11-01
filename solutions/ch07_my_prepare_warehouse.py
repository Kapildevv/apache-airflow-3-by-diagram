"""X7.1 solution: ch07_my_prepare_warehouse prepares the warehouse with all four operators.

Run it twice with

    tasks airflow dags test ch07_my_prepare_warehouse 2026-09-08

Both runs end in success, the Bash task prints 3 and the PythonOperator logs
254 rows. The second run inserts 0 new lines: ON CONFLICT (sale_id) DO NOTHING
skips every sale_id the table already holds. The PythonOperator's function
asks the warehouse itself, with a PostgresHook and one query parameter.
"""

from airflow.providers.common.sql.operators.sql import SQLExecuteQueryOperator
from airflow.providers.postgres.hooks.postgres import PostgresHook
from airflow.providers.standard.operators.bash import BashOperator
from airflow.providers.standard.operators.empty import EmptyOperator
from airflow.providers.standard.operators.python import PythonOperator
from airflow.sdk import dag, task

from include.bakery.config import INCOMING_DIR, SHOPS, WAREHOUSE_CONN_ID
from include.bakery.tills import read_sales_lines
from include.bakery.warehouse import insert_sales_lines

DAY = "2026-09-08"
SQL_DIR = "/opt/airflow/include/sql"  # include/sql as the containers see it


def print_row_count() -> None:
    hook = PostgresHook(postgres_conn_id=WAREHOUSE_CONN_ID)
    sql = "SELECT count(*) FROM sales_lines WHERE DATE(sold_at) = %s"
    rows = hook.get_first(sql, parameters=(DAY,))[0]
    print(f"sales_lines holds {rows} rows for {DAY}")


@dag(schedule=None, tags=["ch07"], template_searchpath=[SQL_DIR])
def ch07_my_prepare_warehouse():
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


ch07_my_prepare_warehouse()

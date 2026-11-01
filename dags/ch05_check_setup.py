"""Chapter 5: check that your Airflow stack is ready for the book.

Trigger it once from the UI after `tasks up`. Three tasks run on the Celery
worker: one counts the bakery's till files in data/, one asks the warehouse
for its version, and the last prints both. All three green means the data
folder is mounted, include/ can be imported and the bakery_warehouse
connection works. Figures 12 and 13.
"""

from airflow.providers.postgres.hooks.postgres import PostgresHook
from airflow.sdk import dag, task

from include.bakery.config import INCOMING_DIR, WAREHOUSE_CONN_ID


@dag(schedule=None, tags=["ch05"])
def ch05_check_setup():
    @task
    def count_till_files() -> int:
        files = sorted(INCOMING_DIR.glob("*/*.csv"))
        print(f"Found {len(files)} till files in {INCOMING_DIR}")
        return len(files)

    @task
    def ask_warehouse() -> str:
        hook = PostgresHook(postgres_conn_id=WAREHOUSE_CONN_ID)
        version = hook.get_first("select version()")[0]
        print(version)
        return version.split(" on ")[0]

    @task
    def report(files: int, warehouse: str) -> None:
        print(f"Ready: {files} till files; warehouse answers as {warehouse}")

    report(count_till_files(), ask_warehouse())


ch05_check_setup()

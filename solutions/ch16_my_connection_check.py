"""X16.2 solution: ch16_my_connection_check asks for bakery_report by id and prints where it points.

BaseHook.get_connection looks the id up in the places chapter 16 lists (a secrets backend, an
environment variable, the metadata database), so this file holds no host and no password.
It prints host, schema and port only; a password printed here would show as *** in the log.
"""

from airflow.sdk import BaseHook, dag, task


@dag(schedule=None, tags=["ch16"])
def ch16_my_connection_check():
    @task
    def check() -> None:
        conn = BaseHook.get_connection("bakery_report")
        print(f"{conn.conn_id}: {conn.host} {conn.schema} {conn.port}")

    check()


ch16_my_connection_check()

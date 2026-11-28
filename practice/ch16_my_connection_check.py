"""X16.2 starter: ask Airflow for the connection you added and print where it points.

Copy this file into dags/ and keep its name: the file name is the dag_id. Fill in the two
TODOs. Never print the password. Then:

  1. Add bakery_report in the web page (Admin, Connections, Add Connection): type Postgres,
     the warehouse's host, database, port and login, and the password from your .env file.
  2. Read it back with the CLI. This form masks the password:
       tasks airflow connections list --show-values --hide-sensitive --output yaml
  3. Unpause ch16_my_connection_check and run it: tasks airflow dags trigger ch16_my_connection_check
     Read the line in the task's log.
"""

from airflow.sdk import dag, task


@dag(schedule=None, tags=["ch16"])
def ch16_my_connection_check():
    @task
    def check() -> None:
        # TODO 1: fetch the connection whose id is bakery_report with BaseHook.get_connection
        #         (from airflow.sdk import BaseHook; chapter 16, "A connection is a stored address").
        conn = None  # noqa: F841  (TODO 1 and TODO 2 use it)
        # TODO 2: print one line, "<conn_id>: <host> <schema> <port>", from the connection's fields.
        pass

    check()


ch16_my_connection_check()

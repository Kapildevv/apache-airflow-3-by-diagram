"""X6.1 starter: write ch06_my_count_lines, a DAG that counts Maren's sales lines.

Copy this file into dags/ and keep its name: the file name is the dag_id.
Fill in the three TODOs, save, and run

    tasks airflow dags test ch06_my_count_lines 2026-09-08

The log should show riverside 90, market_street 115 and old_mill 49 sales
lines, and a total of 254. The starter already loads, so Airflow lists it
while you work.
"""

from airflow.sdk import dag, task

from include.bakery.tills import till_files  # TODO 1 also needs count_sales_lines

DAY = "2026-09-08"


@dag(schedule=None, tags=["ch06"])
def ch06_my_count_lines():
    @task
    def check_day() -> None:
        print(f"Found {len(till_files(DAY))} till files for {DAY}")

    # TODO 1: three tasks, one per shop, each returning
    #         count_sales_lines(shop, DAY) and printing one line.
    # TODO 2: a task that takes the three counts as arguments and prints their total.
    # TODO 3: call them so the total gets the three return values, and so that
    #         check_day runs before the three counts (use >>).
    check_day()


ch06_my_count_lines()

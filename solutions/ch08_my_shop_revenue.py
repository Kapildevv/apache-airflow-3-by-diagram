"""X8.1 solution: ch08_my_shop_revenue passes three paths and a total.

Run it with

    tasks airflow dags test ch08_my_shop_revenue 2026-09-08

The run ends in success. add_up prints riverside: 583.05, market_street:
733.70 and old_mill: 332.85, and report prints 1,649.60. find_till_files
returns paths, never the rows, and multiple_outputs=True stores one XCom for
each shop; add_up returns the total as text, because money is not a float.
The PythonOperator pulls the total itself, and the arrow is drawn by hand.
"""

from decimal import Decimal

from airflow.providers.standard.operators.python import PythonOperator
from airflow.sdk import dag, task

from include.bakery.tills import file_revenue, till_files

DAY = "2026-09-08"  # chapters 6 to 8 use this one date


def print_revenue(ti) -> None:
    total = ti.xcom_pull(task_ids="add_up")
    print(f"Revenue for {DAY}: {Decimal(total):,.2f}")


@dag(schedule=None, tags=["ch08"])
def ch08_my_shop_revenue():
    @task(multiple_outputs=True)
    def find_till_files() -> dict[str, str]:
        return {path.stem: str(path) for path in till_files(DAY)}

    @task
    def add_up(riverside: str, market_street: str, old_mill: str) -> str:
        total = Decimal(0)
        for shop, path in [
            ("riverside", riverside),
            ("market_street", market_street),
            ("old_mill", old_mill),
        ]:
            revenue = file_revenue(path)
            print(f"{shop}: {revenue:.2f}")
            total += revenue
        return f"{total:.2f}"

    files = find_till_files()
    total = add_up(files["riverside"], files["market_street"], files["old_mill"])
    report = PythonOperator(task_id="report", python_callable=print_revenue)
    total >> report


ch08_my_shop_revenue()

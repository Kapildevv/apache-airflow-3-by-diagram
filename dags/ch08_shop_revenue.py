"""Chapter 8: pass small values between tasks with XComs.

Maren wants last night's revenue for each shop and for the bakery, not only the
line count. find_till_files returns the path of each shop's till file (one XCom
for each shop, because of multiple_outputs), add_up reads the three files and
returns the total as text, and a PythonOperator pulls that total with
ti.xcom_pull(task_ids=...). Teaches what an XCom is, return values, passing a
path instead of the data, pulling by task id, and finding XComs in the web page.
Figures 18 and 19.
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
def ch08_shop_revenue():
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


ch08_shop_revenue()

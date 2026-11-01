"""X9.2 starter: write ch09_my_shop_loads, a DAG whose three loads are a group and run one at a time.

Copy this file into dags/ and keep its name: the file name is the dag_id.
The three loads and daily_summary are written already, ungrouped. Fill in the
TODOs, save, and run

    tasks airflow dags test ch09_my_shop_loads 2026-09-08

The task ids in the log should read shop_loads.load_riverside and so on. Then
switch the DAG on, trigger it from the web page, and open the Gantt view of the
run: the three loads should follow one another, not overlap.
"""

from decimal import Decimal

from airflow.sdk import dag, task, task_group  # noqa: F401

from include.bakery.tills import shop_day_revenue


# TODO 2: add max_active_tasks=1 to @dag, so the DAG runs one task at a time.
@dag(schedule=None, tags=["ch09"])
def ch09_my_shop_loads():
    # TODO 1: put the three loads into a group. Write a function named shop_loads
    #         marked @task_group, move the three load tasks inside it, and make it
    #         return the three loads' calls as a tuple. In the DAG body, unpack
    #         the call shop_loads() into riverside, market_street and old_mill.
    @task
    def load_riverside(logical_date) -> str:
        revenue = shop_day_revenue("riverside", logical_date)
        print(f"riverside: {revenue:.2f}")
        return f"{revenue:.2f}"

    @task
    def load_market_street(logical_date) -> str:
        revenue = shop_day_revenue("market_street", logical_date)
        print(f"market_street: {revenue:.2f}")
        return f"{revenue:.2f}"

    @task
    def load_old_mill(logical_date) -> str:
        revenue = shop_day_revenue("old_mill", logical_date)
        print(f"old_mill: {revenue:.2f}")
        return f"{revenue:.2f}"

    @task
    def daily_summary(riverside: str, market_street: str, old_mill: str) -> None:
        total = Decimal(riverside) + Decimal(market_street) + Decimal(old_mill)
        print(f"Day total: {total:,.2f}")

    daily_summary(load_riverside(), load_market_street(), load_old_mill())


ch09_my_shop_loads()

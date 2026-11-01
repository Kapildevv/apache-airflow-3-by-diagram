"""X9.2 solution: ch09_my_shop_loads groups the three loads and limits the DAG to one task at a time.

Run it with

    tasks airflow dags test ch09_my_shop_loads 2026-09-08

The group is a naming and display device: the task ids become
shop_loads.load_riverside, shop_loads.load_market_street and
shop_loads.load_old_mill, and the Graph view folds them into one box. The three
loads still have no arrow between them, so they can run side by side.
max_active_tasks=1 is the DAG's own limit on how many of its task instances run
at once; with 1, the loads wait for each other and run one after another. Remove
it (the default is 16) and they overlap again. `dags test` runs one task at a
time whatever the limit says, so trigger the DAG from the web page and open the
Gantt view to see the difference.
"""

from decimal import Decimal

from airflow.sdk import dag, task, task_group

from include.bakery.tills import shop_day_revenue


@dag(schedule=None, max_active_tasks=1, tags=["ch09"])
def ch09_my_shop_loads():
    @task_group
    def shop_loads():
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

        return load_riverside(), load_market_street(), load_old_mill()

    @task
    def daily_summary(riverside: str, market_street: str, old_mill: str) -> None:
        total = Decimal(riverside) + Decimal(market_street) + Decimal(old_mill)
        print(f"Day total: {total:,.2f}")

    riverside, market_street, old_mill = shop_loads()
    daily_summary(riverside, market_street, old_mill)


ch09_my_shop_loads()

"""X9.1 solution: ch09_my_monday_summary branches on the weekday and joins.

Run it with

    tasks airflow dags test ch09_my_monday_summary 2026-09-14

is_monday reads only the run's date, so it does not wait for the loads. On a
Monday it returns the id weekly_total and the weekly path runs; on any other
day it returns None, weekly_total is skipped, and report still runs because its
trigger rule, none_failed_min_one_success, lets a skipped parent through while
it needs at least one parent to have succeeded. On 2026-09-23 Old Mill's file is
missing, so shop_loads.load_old_mill fails, daily_summary is upstream_failed
and weekly_total is skipped: two different reasons for not running.
"""

from decimal import Decimal

from airflow.sdk import dag, task, task_group

from include.bakery.tills import last_week_revenue, shop_day_revenue


@dag(schedule=None, tags=["ch09"])
def ch09_my_monday_summary():
    @task.branch
    def is_monday(logical_date) -> str | None:
        return "weekly_total" if logical_date.weekday() == 0 else None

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
    def daily_summary(riverside: str, market_street: str, old_mill: str) -> str:
        return f"{Decimal(riverside) + Decimal(market_street) + Decimal(old_mill):.2f}"

    @task
    def weekly_total(logical_date) -> None:
        first_day, total, found = last_week_revenue(logical_date)
        print(f"Week of {first_day}: {total:,.2f} from {found} till files")

    @task(trigger_rule="none_failed_min_one_success")
    def report(day_total: str, logical_date) -> None:
        print(f"Revenue for {logical_date:%Y-%m-%d}: {Decimal(day_total):,.2f}")

    riverside, market_street, old_mill = shop_loads()
    day_total = daily_summary(riverside, market_street, old_mill)
    is_monday() >> weekly_total() >> report(day_total)


ch09_my_monday_summary()

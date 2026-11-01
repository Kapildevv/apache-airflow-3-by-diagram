"""Chapter 9: run the three shop loads side by side, group them and branch on the weekday.

Maren wants each day's revenue, and on Mondays last week's total as well. The
three loads form a task group, shop_loads, and run side by side; daily_summary
adds them up and report prints the result. A branch, is_monday, reads only the
run's date (a logical_date parameter, so it does not wait for the loads) and
leads to weekly_total on Mondays. report is the join: it runs under
trigger_rule="none_failed_min_one_success", so the skipped weekly path does not
skip it. Run it with `airflow dags test ch09_monday_summary <date>`.
Figures 20, 21 and 22.
"""

from decimal import Decimal

from airflow.sdk import dag, task, task_group

from include.bakery.tills import last_week_revenue, shop_day_revenue


@dag(schedule=None, tags=["ch09"])
def ch09_monday_summary():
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


ch09_monday_summary()

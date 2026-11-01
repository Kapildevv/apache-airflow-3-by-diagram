"""X9.1 starter: write ch09_my_monday_summary, a DAG that adds last week on Mondays.

Copy this file into dags/ and keep its name: the file name is the dag_id.
The loads, daily_summary and report are written already. Fill in the TODOs,
save, and run it three times (while the DAG is paused)

    tasks airflow dags test ch09_my_monday_summary 2026-09-08
    tasks airflow dags test ch09_my_monday_summary 2026-09-14
    tasks airflow dags test ch09_my_monday_summary 2026-09-23

Then list each run's task states with

    tasks airflow tasks states-for-dag-run ch09_my_monday_summary <run_id>

(the run id is in `tasks airflow dags list-runs ch09_my_monday_summary`).
The starter already loads, so Airflow lists it while you work.
"""

from decimal import Decimal

from airflow.sdk import dag, task, task_group

from include.bakery.tills import last_week_revenue, shop_day_revenue  # noqa: F401


@dag(schedule=None, tags=["ch09"])
def ch09_my_monday_summary():
    # TODO 1: is_monday, a @task.branch with a logical_date parameter. It returns the
    #         task id "weekly_total" when logical_date.weekday() == 0 (Monday is 0)
    #         and None on any other day.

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

    # TODO 2: weekly_total, a @task with a logical_date parameter. It calls
    #         last_week_revenue(logical_date), which returns the first day, the
    #         revenue and the number of till files. It prints
    #         "Week of <first day>: <revenue, thousands separator, two decimals>
    #         from <n> till files". It returns nothing.

    # TODO 3: give the next task the trigger rule that lets it run when a parent is
    #         skipped, as long as no parent failed and one succeeded.
    @task
    def report(day_total: str, logical_date) -> None:
        print(f"Revenue for {logical_date:%Y-%m-%d}: {Decimal(day_total):,.2f}")

    riverside, market_street, old_mill = shop_loads()
    day_total = daily_summary(riverside, market_street, old_mill)  # noqa: F841
    # TODO 4: call is_monday() and weekly_total(), draw the arrow from is_monday to
    #         weekly_total and from weekly_total to report, and call report with day_total.


ch09_my_monday_summary()

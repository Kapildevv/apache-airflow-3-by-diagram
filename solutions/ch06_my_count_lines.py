"""X6.1 solution: ch06_my_count_lines counts Maren's sales lines for 2026-09-08.

Run it with

    tasks airflow dags test ch06_my_count_lines 2026-09-08

The three count tasks return their number, so passing those return values to
report_total makes it wait for all three. check_day passes nothing on, so
>> is what makes the counts wait for it.
"""

from airflow.sdk import dag, task

from include.bakery.tills import count_sales_lines, till_files

DAY = "2026-09-08"


@dag(schedule=None, tags=["ch06"])
def ch06_my_count_lines():
    @task
    def check_day() -> None:
        print(f"Found {len(till_files(DAY))} till files for {DAY}")

    @task
    def count_riverside() -> int:
        lines = count_sales_lines("riverside", DAY)
        print(f"riverside: {lines} sales lines on {DAY}")
        return lines

    @task
    def count_market_street() -> int:
        lines = count_sales_lines("market_street", DAY)
        print(f"market_street: {lines} sales lines on {DAY}")
        return lines

    @task
    def count_old_mill() -> int:
        lines = count_sales_lines("old_mill", DAY)
        print(f"old_mill: {lines} sales lines on {DAY}")
        return lines

    @task
    def report_total(riverside: int, market_street: int, old_mill: int) -> None:
        print(f"total: {riverside + market_street + old_mill} sales lines on {DAY}")

    riverside = count_riverside()
    market_street = count_market_street()
    old_mill = count_old_mill()
    check_day() >> [riverside, market_street, old_mill]
    report_total(riverside, market_street, old_mill)


ch06_my_count_lines()

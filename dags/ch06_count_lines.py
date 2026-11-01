"""Chapter 6: your first DAG. Count the sales lines each shop sent on one day.

Maren asks how many sales lines each shop's till exported on 2026-09-08.
Five tasks answer it: check_day looks at the day's folder, a count task per
shop reads that shop's file, and report_total adds the three counts. This file
teaches the anatomy of a DAG file (Plate 3), @dag and @task from airflow.sdk,
dependencies by passing return values and with >>, and airflow dags test.
Figures 14 and 15 and Plate 3.
"""

from airflow.sdk import dag, task

from include.bakery.tills import count_sales_lines, till_files

DAY = "2026-09-08"  # chapters 6 to 8 use this one date


@dag(schedule=None, tags=["ch06"])
def ch06_count_lines():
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


ch06_count_lines()

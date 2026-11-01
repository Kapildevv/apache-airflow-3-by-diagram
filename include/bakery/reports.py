"""The weekly sales report: one week of sales_daily, summed for each shop, written to data/reports/."""

import csv
from decimal import Decimal
from pathlib import Path

from airflow.providers.postgres.hooks.postgres import PostgresHook

from include.bakery.config import DATA_DIR, WAREHOUSE_CONN_ID

REPORTS_DIR = DATA_DIR / "reports"  # weekly_<first day>.csv, one file for each week

WEEK_TOTALS = """
SELECT shop_id, sum(lines), sum(revenue)
FROM sales_daily
WHERE sale_date >= %s::date AND sale_date < %s::date + 7
GROUP BY shop_id
ORDER BY shop_id
"""


def week_totals(week_start: str) -> list[tuple[str, int, Decimal]]:
    """Each shop's lines and revenue for the seven days from `week_start` ('YYYY-MM-DD')."""
    hook = PostgresHook(postgres_conn_id=WAREHOUSE_CONN_ID)
    return [(shop, int(lines), revenue) for shop, lines, revenue in
            hook.get_records(WEEK_TOTALS, parameters=(week_start, week_start))]


def write_weekly_report(week_start: str) -> tuple[Path, Decimal]:
    """Write data/reports/weekly_<week_start>.csv (one row for each shop, then a total row).

    Writing it again replaces the file. Returns the path and the week's revenue.
    """
    rows = week_totals(week_start)
    total = sum((revenue for _, _, revenue in rows), Decimal(0))
    REPORTS_DIR.mkdir(parents=True, exist_ok=True)
    path = REPORTS_DIR / f"weekly_{week_start}.csv"
    with path.open("w", newline="", encoding="utf-8") as file:
        writer = csv.writer(file, lineterminator="\n")
        writer.writerow(["shop_id", "lines", "revenue"])
        writer.writerows((shop, lines, f"{revenue:.2f}") for shop, lines, revenue in rows)
        writer.writerow(["total", sum(lines for _, lines, _ in rows), f"{total:.2f}"])
    return path, total


# Chapter 16: the same report with its shops, its folder and its connection chosen by the caller.
SHOP_WEEK_TOTALS = """
SELECT shop_id, sum(lines), sum(revenue)
FROM sales_daily
WHERE sale_date >= %s::date AND sale_date < %s::date + 7
  AND shop_id = ANY(%s)
GROUP BY shop_id
ORDER BY shop_id
"""


def write_weekly_report_for(
    week_start: str, shops: list[str], folder: str | Path, conn_id: str
) -> tuple[Path, Decimal]:
    """Write <folder>/weekly_<week_start>.csv for the listed shops only, reading through `conn_id`.

    The file has the same layout as write_weekly_report's: one row for each shop, then a total row.
    Writing it again replaces the file. Returns the path and the revenue of the listed shops.
    """
    hook = PostgresHook(postgres_conn_id=conn_id)
    records = hook.get_records(SHOP_WEEK_TOTALS, parameters=(week_start, week_start, list(shops)))
    rows = [(shop, int(lines), revenue) for shop, lines, revenue in records]
    total = sum((revenue for _, _, revenue in rows), Decimal(0))
    folder = Path(folder)
    folder.mkdir(parents=True, exist_ok=True)
    path = folder / f"weekly_{week_start}.csv"
    with path.open("w", newline="", encoding="utf-8") as file:
        writer = csv.writer(file, lineterminator="\n")
        writer.writerow(["shop_id", "lines", "revenue"])
        writer.writerows((shop, lines, f"{revenue:.2f}") for shop, lines, revenue in rows)
        writer.writerow(["total", sum(lines for _, lines, _ in rows), f"{total:.2f}"])
    return path, total

"""Helpers the chapter 20 capstone shares: the loader's insert statement and the weekly total.

tell_sam is the failure callback every capstone task shares (milestone 5).

INSERT_LINE is the loader's first defence. Its last line, ON CONFLICT (sale_id) DO NOTHING,
makes a line that is already stored a no-op, so a till that sends a line twice, or a day that
runs twice, changes nothing. Milestone 6 deletes that line on purpose and restores it.
"""

from contextlib import closing
from decimal import Decimal
from pathlib import Path

from airflow.providers.postgres.hooks.postgres import PostgresHook

from include.bakery.config import WAREHOUSE_CONN_ID

INSERT_LINE = """
INSERT INTO sales_lines (sale_id, sold_at, shop_id, product_id, quantity, unit_price)
VALUES (%s, %s, %s, %s, %s, %s)
ON CONFLICT (sale_id) DO NOTHING
"""


def insert_new_lines(lines: list[tuple]) -> int:
    """Insert sales lines in one transaction; a line whose sale_id is already stored is skipped.

    Returns how many lines were new.
    """
    hook = PostgresHook(postgres_conn_id=WAREHOUSE_CONN_ID)
    with closing(hook.get_conn()) as connection, connection, connection.cursor() as cursor:
        cursor.executemany(INSERT_LINE, lines)  # saved together, or not at all
        return cursor.rowcount


def tell_sam(context) -> None:
    """A task's failure callback: runs once, after the last try has failed, and prints to the task's own log."""
    ti = context["ti"]
    mapped = f"[{ti.map_index}]" if ti.map_index >= 0 else ""
    print(f"CAPSTONE FAILED: {ti.dag_id} {ti.task_id}{mapped} in {ti.run_id} after try {ti.try_number}: {context['exception']!r}")


WEEK_REVENUE = """
SELECT count(*), coalesce(sum(revenue), 0)
FROM sales_daily
WHERE sale_date >= %s::date AND sale_date < %s::date + 7
  AND shop_id = ANY(%s)
"""


def week_revenue(week_start: str, shops: list[str]) -> tuple[int, Decimal]:
    """The seven days from `week_start` ('YYYY-MM-DD'): how many shop-days sales_daily holds, and their revenue."""
    hook = PostgresHook(postgres_conn_id=WAREHOUSE_CONN_ID)
    rows, revenue = hook.get_first(WEEK_REVENUE, parameters=(week_start, week_start, list(shops)))
    return int(rows), revenue


def write_week_total(week_start: str, shops: list[str], folder: str | Path) -> tuple[Path, int, Decimal]:
    """Write <folder>/weekly_sales_<week_start>.csv (a header and one row: the week and its revenue).

    Writing it again replaces the file. Returns the path, the shop-days behind the total and the total.
    """
    shop_days, revenue = week_revenue(week_start, shops)
    folder = Path(folder)
    folder.mkdir(parents=True, exist_ok=True)
    path = folder / f"weekly_sales_{week_start}.csv"
    path.write_text(f"week_start,revenue\n{week_start},{revenue:.2f}\n", encoding="utf-8", newline="")
    return path, shop_days, revenue

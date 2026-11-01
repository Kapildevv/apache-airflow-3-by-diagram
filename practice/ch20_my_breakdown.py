# ruff: noqa: F401  (the imports below are for your TODOs)
"""X20.3 starter: copy this file to tests/test_ch20_my_breakdown.py and do the three TODOs.

The capstone's weekly report holds only the week's total. Add a per-shop breakdown: week_by_shop asks
sales_daily for each listed shop's revenue, write_week_report writes the total, a blank line and one
row for each shop, and the third TODO is the test that pins the numbers of the week of 2026-09-21.
The tests read the live warehouse, so they pass once the capstone is finished. Run them with
`tasks test tests/test_ch20_my_breakdown.py`.
"""

from decimal import Decimal
from pathlib import Path

from airflow.providers.postgres.hooks.postgres import PostgresHook

from include.bakery.config import SHOPS, WAREHOUSE_CONN_ID


def week_by_shop(week_start: str, shops: list[str]) -> dict[str, Decimal]:
    """Each listed shop's revenue for the seven days from `week_start`, in the order of the list."""
    # TODO 1: one query on sales_daily (sale_date from week_start up to but not including week_start + 7,
    # shop_id = ANY(%s), GROUP BY shop_id), run with PostgresHook(postgres_conn_id=WAREHOUSE_CONN_ID)
    # and get_records (get_first returns one row; get_records returns every row). In the query, shop_id = ANY(%s)
    # matches any shop in a list. Return {shop: revenue} with the shops in the order of the `shops` list.
    raise NotImplementedError("TODO 1")


def write_week_report(week_start: str, shops: list[str], folder: str | Path) -> Path:
    """Write <folder>/weekly_sales_<week_start>.csv: the total, a blank line, then the shops."""
    # TODO 2: the file reads  week_start,revenue / <week_start>,<total> / (blank) / shop_id,revenue /
    # one "<shop>,<revenue>" line per shop, every revenue with two decimals. Return the path.
    raise NotImplementedError("TODO 2")


def test_the_week_of_21_september_by_shop():
    # TODO 3: assert that week_by_shop("2026-09-21", SHOPS) is Riverside 4177.10, Market Street 7032.85
    # and Old Mill 2794.60 (Decimals), then write the report into tmp_path and assert its lines.
    # (tmp_path is a built-in pytest fixture: add tmp_path as a parameter of this test and pytest
    # passes in an empty folder of its own. Add the parameter when you write the test.)
    raise NotImplementedError("TODO 3")

"""X20.3 solution: the weekly report with a per-shop breakdown, and the test that pins its numbers.

Copy it to tests/test_ch20_my_breakdown.py. write_week_report writes what include.bakery.capstone's
write_week_total writes (a header and the week's total) and then a blank line and one row for each
shop, in the order of the shops list. The tests read the live warehouse, so they pass once the
capstone is finished: sales_daily holds all 84 shop-days, with Old Mill's file of 2026-09-23.
"""

from decimal import Decimal
from pathlib import Path

from airflow.providers.postgres.hooks.postgres import PostgresHook

from include.bakery.config import SHOPS, WAREHOUSE_CONN_ID

BY_SHOP = """
SELECT shop_id, sum(revenue)
FROM sales_daily
WHERE sale_date >= %s::date AND sale_date < %s::date + 7
  AND shop_id = ANY(%s)
GROUP BY shop_id
"""


def week_by_shop(week_start: str, shops: list[str]) -> dict[str, Decimal]:
    """Each listed shop's revenue for the seven days from `week_start`, in the order of the list."""
    hook = PostgresHook(postgres_conn_id=WAREHOUSE_CONN_ID)
    totals = dict(hook.get_records(BY_SHOP, parameters=(week_start, week_start, list(shops))))
    return {shop: totals[shop] for shop in shops if shop in totals}


def write_week_report(week_start: str, shops: list[str], folder: str | Path) -> Path:
    """Write <folder>/weekly_sales_<week_start>.csv: the total, a blank line, then the shops."""
    by_shop = week_by_shop(week_start, shops)
    total = sum(by_shop.values(), Decimal(0))
    lines = [
        "week_start,revenue",
        f"{week_start},{total:.2f}",
        "",
        "shop_id,revenue",
        *(f"{shop},{revenue:.2f}" for shop, revenue in by_shop.items()),
    ]
    path = Path(folder) / f"weekly_sales_{week_start}.csv"
    path.parent.mkdir(parents=True, exist_ok=True)
    path.write_text("\n".join(lines) + "\n", encoding="utf-8", newline="")
    return path


def test_the_week_of_21_september_by_shop():
    assert week_by_shop("2026-09-21", SHOPS) == {
        "riverside": Decimal("4177.10"),
        "market_street": Decimal("7032.85"),
        "old_mill": Decimal("2794.60"),
    }


def test_the_report_holds_the_total_and_the_breakdown(tmp_path):
    path = write_week_report("2026-09-21", SHOPS, tmp_path)
    assert path.read_text(encoding="utf-8").splitlines() == [
        "week_start,revenue",
        "2026-09-21,14004.55",
        "",
        "shop_id,revenue",
        "riverside,4177.10",
        "market_street,7032.85",
        "old_mill,2794.60",
    ]

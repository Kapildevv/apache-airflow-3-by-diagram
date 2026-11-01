"""Add up one day's sales for each Oatmeadow shop, the way cron would run it.

    python scripts/ch02_nightly_script.py 2026-09-08

With no date it uses yesterday. It reads data/incoming/<date>/<shop>.csv for
each shop (run it from the repository's top folder), prints each shop's revenue
and then the total. It trusts every line: the duplicate lines and the comma
price planted in the data are for later chapters.

Chapter 2 of Apache Airflow 3 by Diagram.
"""

import csv
import sys
from datetime import date, timedelta
from decimal import Decimal
from pathlib import Path

SHOPS = ["riverside", "market_street", "old_mill"]
INCOMING = Path("data/incoming")


def shop_revenue(day: str, shop: str) -> Decimal:
    """Add up quantity * unit_price over one shop's file for one day."""
    revenue = Decimal("0")
    with open(INCOMING / day / f"{shop}.csv", newline="", encoding="utf-8") as f:
        for row in csv.DictReader(f):
            revenue += Decimal(row["quantity"]) * Decimal(row["unit_price"])
    return revenue


def main() -> None:
    day = sys.argv[1] if len(sys.argv) > 1 else str(date.today() - timedelta(days=1))
    total = Decimal("0")
    for shop in SHOPS:
        revenue = shop_revenue(day, shop)
        print(f"{shop:<14}{revenue:>10,.2f}")
        total += revenue
    print(f"{'total':<14}{total:>10,.2f}")


if __name__ == "__main__":
    main()

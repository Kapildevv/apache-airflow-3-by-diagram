"""Read the till files the bakery's shops export each night."""

import csv
from datetime import date, datetime, timedelta
from decimal import Decimal
from pathlib import Path

from include.bakery.config import INCOMING_DIR


def till_files(day: str) -> list[Path]:
    """The till files that arrived for one day, as 'YYYY-MM-DD'."""
    return sorted((INCOMING_DIR / day).glob("*.csv"))


def count_sales_lines(shop: str, day: str) -> int:
    """How many sales lines one shop's till file holds for one day (not the header)."""
    with (INCOMING_DIR / day / f"{shop}.csv").open(newline="", encoding="utf-8") as file:
        return sum(1 for _ in csv.DictReader(file))


def read_sales_lines(shop: str, day: str) -> list[tuple]:
    """One shop's sales lines for one day, as rows for the warehouse's sales_lines table."""
    with (INCOMING_DIR / day / f"{shop}.csv").open(newline="", encoding="utf-8") as file:
        return [
            (
                row["sale_id"],
                datetime.fromisoformat(row["sold_at"]),
                row["shop_id"],
                row["product_id"],
                int(row["quantity"]),
                Decimal(row["unit_price"]),
            )
            for row in csv.DictReader(file)
        ]


def file_revenue(path: str) -> Decimal:
    """The revenue of one till file, given its path: the sum of quantity * unit_price."""
    with open(path, newline="", encoding="utf-8") as file:
        return sum(
            (int(row["quantity"]) * Decimal(row["unit_price"]) for row in csv.DictReader(file)),
            Decimal(0),
        )


def shop_day_revenue(shop: str, when: date) -> Decimal:
    """One shop's revenue for the day `when` falls on; FileNotFoundError if its till file is not there."""
    return file_revenue(str(INCOMING_DIR / when.strftime("%Y-%m-%d") / f"{shop}.csv"))


def last_week_revenue(when: date) -> tuple[str, Decimal, int]:
    """The seven days before `when`: the first day, the revenue and how many till files were found."""
    first = when - timedelta(days=7)
    total, found = Decimal(0), 0
    for offset in range(7):
        for path in till_files((first + timedelta(days=offset)).strftime("%Y-%m-%d")):
            total += file_revenue(str(path))
            found += 1
    return first.strftime("%Y-%m-%d"), total, found

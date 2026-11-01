"""The bakery's holidays, read from data/reference/holidays.csv."""

import csv
from datetime import datetime, timedelta

import pendulum

from include.bakery.config import REFERENCE_DIR, TIMEZONE


def read_holidays() -> dict[str, str]:
    """Every holiday as {'YYYY-MM-DD': name}."""
    with (REFERENCE_DIR / "holidays.csv").open(newline="", encoding="utf-8") as file:
        return {row["holiday_date"]: row["name"] for row in csv.DictReader(file)}


def holiday_after(when: datetime, days: int) -> tuple[str, str] | None:
    """The holiday `days` days after `when` on the bakery's clock, as (date, name), or None."""
    local = pendulum.instance(when).in_timezone(TIMEZONE)
    day = (local.date() + timedelta(days=days)).isoformat()
    name = read_holidays().get(day)
    return (day, name) if name else None


def price_changes(holiday_date: str) -> list[tuple[str, str, str, str]]:
    """The proposed price changes for one holiday, as (product_id, name, current, proposed)."""
    with (REFERENCE_DIR / "products.csv").open(newline="", encoding="utf-8") as file:
        names = {row["product_id"]: row["name"] for row in csv.DictReader(file)}
    with (REFERENCE_DIR / "holiday_prices.csv").open(newline="", encoding="utf-8") as file:
        return [
            (row["product_id"], names[row["product_id"]], row["current_price"], row["proposed_price"])
            for row in csv.DictReader(file)
            if row["holiday_date"] == holiday_date and row["current_price"] != row["proposed_price"]
        ]


def price_changes_text(holiday_date: str) -> str:
    """The changes as Markdown lines a person can read: '- P01 Sourdough loaf: 6.50 → 7.15'."""
    return "\n".join(
        f"- {product_id} {name}: {current} → {proposed}"
        for product_id, name, current, proposed in price_changes(holiday_date)
    )

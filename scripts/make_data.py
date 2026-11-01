"""Make the Oatmeadow Bakehouse data: the till files the book's DAGs load.

Oatmeadow Bakehouse is a fictional bakery with three shops. Every night each
shop's till exports one CSV of the day's sales. This script writes four weeks
of those files, plus the reference tables, into data/:

    data/reference/shops.csv            the three shops
    data/reference/products.csv         ten products and their prices
    data/reference/holidays.csv         event days (chapter 13)
    data/reference/holiday_prices.csv   proposed holiday prices (chapter 17)
    data/incoming/<date>/<shop>.csv     one till file per shop per day
    data/late/<date>/<shop>.csv         the file that arrives late (chapter 17)

Three defects are planted on purpose, for the failure chapters:

    a late file        old_mill, 2026-09-23: written to data/late/, not incoming/
    duplicate rows     market_street, 2026-09-15: the till sent 3 lines twice
    a malformed price  riverside, 2026-09-30: one price written with a comma ("2,80")

The output is the same, byte for byte, on every machine and every Python 3.10+:
the random numbers come from a fixed seed and only random.random() is used.

    python scripts/make_data.py              # writes ./data (the default)
    python scripts/make_data.py --out other  # somewhere else
"""

from __future__ import annotations

import argparse
import csv
import random
import shutil
from datetime import date, datetime, timedelta
from decimal import ROUND_CEILING, Decimal
from pathlib import Path

SEED = 2026
START = date(2026, 9, 7)  # a Monday
DAYS = 28  # four full weeks, Monday 2026-09-07 to Sunday 2026-10-04

SHOPS = [
    # shop_id, name, prefix for sale ids, average lines per day
    ("riverside", "Riverside", "RIV", 90),
    ("market_street", "Market Street", "MKT", 140),
    ("old_mill", "Old Mill", "OLD", 60),
]

PRODUCTS = [
    # product_id, name, category, unit_price, how often it sells (weight)
    ("P01", "Sourdough loaf", "bread", "6.50", 14),
    ("P02", "Rye loaf", "bread", "5.75", 6),
    ("P03", "Oat and honey loaf", "bread", "6.00", 8),
    ("P04", "Butter croissant", "pastry", "3.25", 18),
    ("P05", "Pain au chocolat", "pastry", "3.50", 12),
    ("P06", "Cinnamon bun", "pastry", "3.75", 10),
    ("P07", "Oatmeal cookie", "sweet", "2.25", 9),
    ("P08", "Carrot cake slice", "sweet", "4.50", 5),
    ("P09", "Filter coffee", "drink", "2.80", 11),
    ("P10", "Flat white", "drink", "3.90", 7),
]

# Busier at the weekend. Monday = 0.
WEEKDAY_FACTOR = [0.85, 0.9, 0.95, 1.0, 1.1, 1.4, 1.2]

# How many items one sale line holds.
QUANTITIES = [(1, 60), (2, 25), (3, 10), (4, 5)]

HOLIDAYS = [
    ("2026-10-31", "Halloween"),
    ("2026-11-26", "Thanksgiving"),
    ("2026-12-24", "Christmas Eve"),
    ("2026-12-31", "New Year's Eve"),
    ("2027-02-14", "Valentine's Day"),
]

# Products whose price changes on a holiday, and by how much (percent).
HOLIDAY_UPLIFT = [("P01", 10), ("P06", 15), ("P08", 20)]

LATE_FILE = ("old_mill", date(2026, 9, 23))
DUPLICATES = ("market_street", date(2026, 9, 15), 3)
MALFORMED = ("riverside", date(2026, 9, 30))

HEADER = ["sale_id", "sold_at", "shop_id", "product_id", "quantity", "unit_price"]
OPEN_SECONDS = 7 * 3600  # shops open 07:00
DAY_SECONDS = 11 * 3600  # and close 18:00


def pick(rng: random.Random, weighted: list[tuple[object, int]]) -> object:
    """Choose one value by weight, using random.random() only."""
    total = sum(w for _, w in weighted)
    point = rng.random() * total
    for value, weight in weighted:
        point -= weight
        if point < 0:
            return value
    return weighted[-1][0]


def round_up_to_5_cents(amount: Decimal) -> Decimal:
    return (amount * 20).to_integral_value(ROUND_CEILING) / 20


def write_csv(path: Path, header: list[str], rows: list[list[str]]) -> None:
    path.parent.mkdir(parents=True, exist_ok=True)
    with path.open("w", newline="", encoding="utf-8") as f:
        writer = csv.writer(f, lineterminator="\n")
        writer.writerow(header)
        writer.writerows(rows)


def day_rows(rng: random.Random, shop: tuple, day: date) -> list[list[str]]:
    shop_id, _, prefix, average = shop
    noise = 0.85 + rng.random() * 0.3  # plus or minus 15 percent
    lines = round(average * WEEKDAY_FACTOR[day.weekday()] * noise)
    times = sorted(int(rng.random() * DAY_SECONDS) for _ in range(lines))
    weighted = [(p, p[4]) for p in PRODUCTS]
    opening = datetime(day.year, day.month, day.day)
    rows = []
    for n, offset in enumerate(times, start=1):
        product = pick(rng, weighted)
        quantity = pick(rng, QUANTITIES)
        sold_at = opening + timedelta(seconds=OPEN_SECONDS + offset)
        rows.append([
            f"{prefix}-{day:%Y%m%d}-{n:04d}",
            sold_at.isoformat(),
            shop_id,
            product[0],
            str(quantity),
            product[3],
        ])
    return rows


def plant_defects(shop_id: str, day: date, rows: list[list[str]]) -> list[list[str]]:
    dup_shop, dup_day, dup_count = DUPLICATES
    if (shop_id, day) == (dup_shop, dup_day):
        # The till re-sent three lines from the middle of the day.
        middle = len(rows) // 2
        rows = rows + [list(r) for r in rows[middle:middle + dup_count]]
    if (shop_id, day) == MALFORMED:
        # The till wrote one price with a decimal comma.
        row = rows[len(rows) // 3]
        row[5] = row[5].replace(".", ",")
    return rows


def make(out: Path) -> None:
    if out.exists():
        for sub in ("reference", "incoming", "late"):
            shutil.rmtree(out / sub, ignore_errors=True)
    rng = random.Random(SEED)

    write_csv(out / "reference" / "shops.csv", ["shop_id", "name"],
              [[s[0], s[1]] for s in SHOPS])
    write_csv(out / "reference" / "products.csv",
              ["product_id", "name", "category", "unit_price"],
              [list(p[:4]) for p in PRODUCTS])
    write_csv(out / "reference" / "holidays.csv", ["holiday_date", "name"],
              [list(h) for h in HOLIDAYS])
    price = {p[0]: Decimal(p[3]) for p in PRODUCTS}
    write_csv(out / "reference" / "holiday_prices.csv",
              ["holiday_date", "product_id", "current_price", "proposed_price"],
              [[h, pid, f"{price[pid]}",
                f"{round_up_to_5_cents(price[pid] * (100 + pct) / 100):.2f}"]
               for h, _ in HOLIDAYS for pid, pct in HOLIDAY_UPLIFT])

    for i in range(DAYS):
        day = START + timedelta(days=i)
        for shop in SHOPS:
            rows = plant_defects(shop[0], day, day_rows(rng, shop, day))
            folder = "late" if (shop[0], day) == LATE_FILE else "incoming"
            write_csv(out / folder / day.isoformat() / f"{shop[0]}.csv", HEADER, rows)


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    parser.add_argument("--out", type=Path, default=Path("data"),
                        help="folder to write (default: ./data)")
    args = parser.parse_args()
    make(args.out)
    files = sorted(args.out.rglob("*.csv"))
    print(f"Wrote {len(files)} files to {args.out}/ "
          f"({START} to {START + timedelta(days=DAYS - 1)}, seed {SEED})")


if __name__ == "__main__":
    main()

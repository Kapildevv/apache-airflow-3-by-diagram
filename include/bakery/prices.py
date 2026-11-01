"""Read the prices a till writes, including the decimal comma that one Riverside line carries.

Riverside's till wrote one price as "2,80" on 2026-09-30. tills.read_sales_lines hands that text
to Decimal, which refuses it. parse_price accepts both spellings, and read_sales_lines here is
the same function as the one in tills.py with that one change.
"""

import csv
from datetime import datetime
from decimal import Decimal

from include.bakery.config import INCOMING_DIR


def parse_price(text: str) -> Decimal:
    """A price as the tills write it: '2.80' and the decimal comma '2,80' both give Decimal('2.80')."""
    return Decimal(text.strip().replace(",", "."))


def read_sales_lines(shop: str, day: str) -> list[tuple]:
    """One shop's sales lines for one day, as rows for the warehouse's sales_lines table.

    The same rows as include.bakery.tills.read_sales_lines, but a decimal-comma price is read.
    """
    with (INCOMING_DIR / day / f"{shop}.csv").open(newline="", encoding="utf-8") as file:
        return [
            (
                row["sale_id"],
                datetime.fromisoformat(row["sold_at"]),
                row["shop_id"],
                row["product_id"],
                int(row["quantity"]),
                parse_price(row["unit_price"]),
            )
            for row in csv.DictReader(file)
        ]

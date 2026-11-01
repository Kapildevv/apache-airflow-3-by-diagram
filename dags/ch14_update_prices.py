"""Chapter 14: ch14_update_prices makes the asset bakery_prices with @asset.

@asset turns one function into a DAG with one task and an asset of the same name as the
function. Here the function is bakery_prices, the DAG is called ch14_update_prices (the
dag_id argument; without it the DAG would be called bakery_prices) and schedule=None means
only a person starts it. The task reads data/reference/products.csv and puts the number of
prices on its asset event as extra. Figure 32 and Plate 5.
"""

import csv

from airflow.sdk import asset

from include.bakery.config import REFERENCE_DIR


@asset(schedule=None, dag_id="ch14_update_prices", tags=["ch14"])
def bakery_prices(self, outlet_events) -> None:
    with (REFERENCE_DIR / "products.csv").open(newline="", encoding="utf-8") as file:
        prices = {row["product_id"]: row["unit_price"] for row in csv.DictReader(file)}
    outlet_events[self].extra = {"products": len(prices)}
    print(f"Read {len(prices)} prices for {self.name}")

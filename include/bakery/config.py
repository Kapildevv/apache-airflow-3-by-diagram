"""Facts about Oatmeadow Bakehouse that every DAG shares."""

import os
from pathlib import Path

# data/ in this repository. Every Airflow container sees it at /opt/airflow/data.
DATA_DIR = Path(os.environ.get("OATMEADOW_DATA_DIR", "/opt/airflow/data"))
INCOMING_DIR = DATA_DIR / "incoming"  # one till file per shop per day: <date>/<shop>.csv
REFERENCE_DIR = DATA_DIR / "reference"  # shops, products, holidays

SHOPS = ["riverside", "market_street", "old_mill"]

# The Airflow connection to the bakery's Postgres warehouse.
WAREHOUSE_CONN_ID = "bakery_warehouse"

# The bakery's clocks. Schedules that cut the day at midnight use this zone.
TIMEZONE = "America/New_York"

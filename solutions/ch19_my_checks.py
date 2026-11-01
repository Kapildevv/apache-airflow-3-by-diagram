"""X19.2 solution: copy this file to tests/test_ch19_my_checks.py.

The first test pins the loader's retry settings. The second runs ch12_load_sales_daily for New
York's 2026-09-08 with dag.test(). The date it passes is one second past midnight New York on
the 9th: dag.test() picks the interval that ended at the date given, and midnight itself is the
logical date of chapter 12's backfill run for the 9th, which dag.test() would reuse and replace.
The load is idempotent, so the test changes nothing that is already in the warehouse.
"""

from decimal import Decimal
from pathlib import Path

import pendulum
from airflow.dag_processing.dagbag import DagBag
from airflow.providers.postgres.hooks.postgres import PostgresHook

from include.bakery.config import TIMEZONE, WAREHOUSE_CONN_ID

DAGS = Path(__file__).resolve().parents[1] / "dags"


def load(file_name: str):
    """The one DAG a file builds, loaded the way Airflow loads it."""
    bag = DagBag(dag_folder=str(DAGS / file_name))
    assert bag.import_errors == {}
    return bag.dags[Path(file_name).stem]


def test_the_loader_retries_with_a_backoff():
    load_lines = load("ch18_load_with_retries.py").get_task("load_lines")
    assert load_lines.retries == 2
    assert load_lines.retry_exponential_backoff == 2.0


def test_ch12_loads_riverside_on_2026_09_08():
    run = load("ch12_load_sales_daily.py").test(logical_date=pendulum.datetime(2026, 9, 9, 0, 0, 1, tz=TIMEZONE))
    assert run.state == "success"
    assert pendulum.instance(run.data_interval_start).in_timezone(TIMEZONE).to_date_string() == "2026-09-08"
    row = PostgresHook(postgres_conn_id=WAREHOUSE_CONN_ID).get_first(
        "SELECT revenue FROM sales_daily WHERE sale_date = '2026-09-08' AND shop_id = 'riverside'")
    assert row[0] == Decimal("583.05")

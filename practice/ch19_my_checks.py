"""X19.2 starter: copy this file to tests/test_ch19_my_checks.py and do the two TODOs.

TODO 1 pins down the loader's retry settings; the integrity test only asks for some retries.
TODO 2 is a smoke test: run ch12_load_sales_daily for New York's 2026-09-08 with dag.test(),
inside the test, and read riverside's row for that day from sales_daily.
"""

from pathlib import Path

from airflow.dag_processing.dagbag import DagBag

DAGS = Path(__file__).resolve().parents[1] / "dags"


def load(file_name: str):
    """The one DAG a file builds, loaded the way Airflow loads it."""
    bag = DagBag(dag_folder=str(DAGS / file_name))
    assert bag.import_errors == {}
    return bag.dags[Path(file_name).stem]


def test_the_loader_retries_with_a_backoff():
    # TODO 1: load("ch18_load_with_retries.py"), take its load_lines task with dag.get_task("load_lines")
    # (get_task(id) returns one task of the DAG) and assert that it retries twice with
    # retry_exponential_backoff of 2.0.
    raise NotImplementedError("TODO 1")


def test_ch12_loads_riverside_on_2026_09_08():
    # TODO 2: run ch12_load_sales_daily.py with dag.test() for the interval of 2026-09-08 in New
    # York. Pass a logical_date one second after the midnight that ends that day: chapter 12's
    # backfill already made a run for midnight on the 9th, and dag.test() reuses (replaces) a run
    # that has the date you give. Assert that the run is "success", that its data interval starts
    # on 2026-09-08 and that riverside's revenue for that day is 583.05. Add the imports you
    # need: pendulum, Decimal, PostgresHook, TIMEZONE and WAREHOUSE_CONN_ID, as in
    # tests/test_ch19_smoke.py.
    raise NotImplementedError("TODO 2")

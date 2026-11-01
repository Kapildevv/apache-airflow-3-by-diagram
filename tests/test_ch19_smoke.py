"""Chapter 19: a smoke test with dag.test(), and the checks on the X19.1 and X19.2 starters and solutions.

test_the_loader_loads_riverside_on_2026_09_08 runs ch18_load_with_retries once for New York's
8 September, inside this process: no scheduler, no worker, no web page. It needs what `tasks up`
gives the container: Airflow's metadata database, the warehouse behind the connection id
bakery_warehouse, and the generated till files in data/. The load is idempotent (the conflict
clause skips lines already stored, and build_daily deletes the day before it inserts), so it
changes nothing that a chapter has already loaded and works from any start state.

dag.test() does not raise when a task fails: it logs the error and returns the DagRun, so the
test reads the run's state. Its logical_date is also the moment the run is made for; Airflow
infers the data interval that ENDED then. New York's 8 September ends at midnight on the 9th,
so that is the date to pass. The bare date 2026-09-09 would be midnight UTC and load the 7th, and
2026-09-08 the 6th.

The ruff checks run `ruff check --ignore-noqa` on the X19.1 files, because the starter's first
line (`# ruff: noqa`) only keeps the repository's own `tasks lint` quiet.
"""

import importlib.util
import subprocess
import sys
from decimal import Decimal
from pathlib import Path

import pendulum
import pytest
from airflow.dag_processing.dagbag import DagBag
from airflow.providers.postgres.hooks.postgres import PostgresHook

from include.bakery.config import TIMEZONE, WAREHOUSE_CONN_ID

ROOT = Path(__file__).resolve().parents[1]
DAGS = ROOT / "dags"
X191_STARTER = ROOT / "practice" / "ch19_my_weekly_report.py"
X191_SOLUTION = ROOT / "solutions" / "ch19_my_weekly_report.py"
X192_STARTER = ROOT / "practice" / "ch19_my_checks.py"
X192_SOLUTION = ROOT / "solutions" / "ch19_my_checks.py"


def day_revenue(shop: str, day: str) -> Decimal | None:
    """One shop's revenue for one day in sales_daily, or None when there is no row."""
    row = PostgresHook(postgres_conn_id=WAREHOUSE_CONN_ID).get_first(
        "SELECT revenue FROM sales_daily WHERE sale_date = %s AND shop_id = %s", parameters=(day, shop))
    return row[0] if row else None


def load_module(path: Path):
    """Import a file that is not on the import path, the way pytest would import it from tests/."""
    spec = importlib.util.spec_from_file_location(path.stem, path)
    module = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(module)
    return module


def ruff(path: Path) -> tuple[int, str]:
    """Ruff's findings for one file, with `# noqa` comments ignored."""
    done = subprocess.run(
        [sys.executable, "-m", "ruff", "check", "--ignore-noqa", "--output-format", "concise", str(path)],
        cwd=ROOT, capture_output=True, text=True)
    return done.returncode, done.stdout


# --- the smoke test ---------------------------------------------------------------------------


def test_the_loader_loads_riverside_on_2026_09_08():
    dag = DagBag(dag_folder=str(DAGS / "ch18_load_with_retries.py")).dags["ch18_load_with_retries"]
    run = dag.test(logical_date=pendulum.datetime(2026, 9, 9, tz=TIMEZONE))  # the interval ends here
    assert run.state == "success"
    assert pendulum.instance(run.data_interval_start).in_timezone(TIMEZONE).to_date_string() == "2026-09-08"
    assert day_revenue("riverside", "2026-09-08") == Decimal("583.05")


# --- X19.1: lint an Airflow 2 style file, fix it, keep the top cheap --------------------------


def test_the_x191_starter_has_the_findings_and_the_solution_has_none():
    code, found = ruff(X191_STARTER)
    assert code == 1
    for rule in ("AIR301", "AIR311", "AIR312"):
        assert rule in found, found
    assert ruff(X191_SOLUTION) == (0, "All checks passed!\n")


def test_the_x191_starter_reads_a_variable_at_the_top_and_the_solution_inside_the_task(tmp_path):
    folder = tmp_path / "dags"
    folder.mkdir()
    (folder / "ch19_my_weekly_report.py").write_text(
        X191_SOLUTION.read_text(encoding="utf-8"), encoding="utf-8")
    bag = DagBag(dag_folder=str(folder))
    assert bag.import_errors == {}  # the Variable does not exist, and the file still imports
    dag = bag.dags["ch19_my_weekly_report"]
    assert "ch19" in dag.tags
    assert [task.retries for task in dag.tasks] == [2]
    assert dag.timetable.can_be_scheduled
    starter = X191_STARTER.read_text(encoding="utf-8")
    assert starter.startswith("# ruff: noqa")
    assert all(f"TODO {n}" in starter for n in (1, 2))
    assert "TODO" not in X191_SOLUTION.read_text(encoding="utf-8")


# --- X19.2: a retries check of your own and a smoke test for one day --------------------------


def test_the_x192_solution_passes_and_the_starter_asks_for_both_todos():
    solution = load_module(X192_SOLUTION)
    solution.test_the_loader_retries_with_a_backoff()
    solution.test_ch12_loads_riverside_on_2026_09_08()
    starter = load_module(X192_STARTER)
    for test, todo in ((starter.test_the_loader_retries_with_a_backoff, "TODO 1"),
                       (starter.test_ch12_loads_riverside_on_2026_09_08, "TODO 2")):
        with pytest.raises(NotImplementedError, match=todo):
            test()

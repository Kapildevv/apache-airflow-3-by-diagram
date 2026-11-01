"""Chapter 8: ch08_shop_revenue passes three paths and a total, and its numbers are right.

The bakery data is made into a temporary folder and the helpers read from
there. The DAG files are loaded the way Airflow loads them (a DagBag) and the
tasks' own functions are called, so no Airflow stack has to be running. A small
stand-in plays the task instance that the PythonOperator pulls from.
"""

import json
import shutil
import subprocess
import sys
from decimal import Decimal
from pathlib import Path

import pytest
from airflow.models import DagBag

ROOT = Path(__file__).resolve().parents[1]
DAG_FILE = ROOT / "dags" / "ch08_shop_revenue.py"
STARTER = ROOT / "practice" / "ch08_my_shop_revenue.py"
SOLUTION = ROOT / "solutions" / "ch08_my_shop_revenue.py"
MAKE_DATA = ROOT / "scripts" / "make_data.py"

DAY = "2026-09-08"
REVENUE = {"riverside": "583.05", "market_street": "733.70", "old_mill": "332.85"}
TOTAL = "1649.60"
KINDS = {
    "find_till_files": "_PythonDecoratedOperator",  # a @task
    "add_up": "_PythonDecoratedOperator",  # a @task
    "report": "PythonOperator",
}
ARROWS = {"find_till_files": ["add_up"], "add_up": ["report"], "report": []}


@pytest.fixture(scope="module")
def data(tmp_path_factory) -> Path:
    out = tmp_path_factory.mktemp("data")
    subprocess.run([sys.executable, str(MAKE_DATA), "--out", str(out)],
                   check=True, capture_output=True)
    return out


@pytest.fixture
def bakery_data(data, monkeypatch) -> Path:
    """Point the till-file helpers at the temporary data."""
    monkeypatch.setattr("include.bakery.tills.INCOMING_DIR", data / "incoming")
    return data / "incoming"


class FakeTaskInstance:
    """Stands in for the task instance: remembers what was asked and answers with the total."""

    def __init__(self):
        self.asked = []

    def xcom_pull(self, task_ids=None, **kwargs):
        self.asked.append(task_ids)
        return TOTAL if task_ids == "add_up" else None


def load(path: Path, folder: Path) -> tuple[DagBag, str]:
    """Copy one DAG file into a folder of its own and load that folder."""
    folder.mkdir(exist_ok=True)
    shutil.copy(path, folder / path.name)
    return DagBag(dag_folder=str(folder)), path.stem


def arrows(dag) -> dict[str, list[str]]:
    return {t.task_id: sorted(t.downstream_task_ids) for t in dag.tasks}


def kinds(dag) -> dict[str, str]:
    return {t.task_id: t.task_type for t in dag.tasks}


def test_the_dag_loads_and_follows_the_conventions(tmp_path):
    bag, dag_id = load(DAG_FILE, tmp_path / "dags")
    assert bag.import_errors == {}
    dag = bag.dags[dag_id]
    assert dag_id == "ch08_shop_revenue"
    assert "ch08" in dag.tags
    assert type(dag.timetable).__name__ == "NullTimetable"


def test_the_tasks_and_the_arrows(tmp_path):
    bag, dag_id = load(DAG_FILE, tmp_path / "dags")
    dag = bag.dags[dag_id]
    assert kinds(dag) == KINDS
    assert arrows(dag) == ARROWS
    assert dag.get_task("find_till_files").multiple_outputs is True
    assert dag.get_task("add_up").multiple_outputs is False


def test_a_till_file_gives_its_revenue(bakery_data):
    from include.bakery.tills import file_revenue

    revenue = {shop: file_revenue(str(bakery_data / DAY / f"{shop}.csv")) for shop in REVENUE}
    assert {shop: f"{value:.2f}" for shop, value in revenue.items()} == REVENUE
    assert sum(revenue.values()) == Decimal(TOTAL)


def test_find_till_files_returns_paths_not_rows(tmp_path, bakery_data):
    bag, dag_id = load(DAG_FILE, tmp_path / "dags")
    found = bag.dags[dag_id].get_task("find_till_files").python_callable()
    assert sorted(found) == sorted(REVENUE)
    for shop, path in found.items():
        assert isinstance(path, str)
        assert path == str(bakery_data / DAY / f"{shop}.csv")
    json.dumps(found)  # plain text and a dict: the XCom can be stored as JSON


def test_add_up_prints_each_shop_and_returns_the_total_as_text(tmp_path, bakery_data, capsys):
    bag, dag_id = load(DAG_FILE, tmp_path / "dags")
    paths = {shop: str(bakery_data / DAY / f"{shop}.csv") for shop in REVENUE}
    capsys.readouterr()  # loading the DAG files logs a line; start from an empty page
    total = bag.dags[dag_id].get_task("add_up").python_callable(**paths)
    assert total == TOTAL and isinstance(total, str)
    printed = capsys.readouterr().out.splitlines()
    assert printed == [f"{shop}: {amount}" for shop, amount in REVENUE.items()]


def test_the_report_pulls_the_total_by_task_id(tmp_path, capsys):
    bag, dag_id = load(DAG_FILE, tmp_path / "dags")
    ti = FakeTaskInstance()
    capsys.readouterr()  # loading the DAG files logs a line; start from an empty page
    bag.dags[dag_id].get_task("report").python_callable(ti)
    assert ti.asked == ["add_up"]
    assert capsys.readouterr().out.strip() == "Revenue for 2026-09-08: 1,649.60"


def test_the_starter_loads_with_no_tasks_yet(tmp_path):
    bag, dag_id = load(STARTER, tmp_path / "dags")
    assert bag.import_errors == {}
    assert dag_id == "ch08_my_shop_revenue"
    assert bag.dags[dag_id].tasks == []


def test_the_solution_matches_the_chapters_dag(tmp_path, bakery_data, capsys):
    bag, dag_id = load(SOLUTION, tmp_path / "dags")
    assert bag.import_errors == {}
    dag = bag.dags[dag_id]
    assert dag_id == "ch08_my_shop_revenue" and "ch08" in dag.tags
    assert kinds(dag) == KINDS
    assert arrows(dag) == ARROWS
    assert dag.get_task("find_till_files").multiple_outputs is True
    paths = dag.get_task("find_till_files").python_callable()
    assert dag.get_task("add_up").python_callable(**paths) == TOTAL
    ti = FakeTaskInstance()
    capsys.readouterr()
    dag.get_task("report").python_callable(ti)
    assert ti.asked == ["add_up"]
    assert "Revenue for 2026-09-08: 1,649.60" in capsys.readouterr().out

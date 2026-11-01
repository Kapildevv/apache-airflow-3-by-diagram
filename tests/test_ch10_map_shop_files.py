"""Chapter 10: ch10_map_shop_files maps one load over the till files that arrived.

The bakery data is made into a temporary folder and the helpers read from
there. The DAG files are loaded the way Airflow loads them (a DagBag) and the
tasks' own functions are called with a logical date, so no Airflow stack has to
be running. The mapped task itself is checked through what the DAG file says
about it: its expand input and its partial arguments.
"""

import shutil
import subprocess
import sys
from datetime import UTC, datetime
from pathlib import Path

import pytest
from airflow.models import DagBag

ROOT = Path(__file__).resolve().parents[1]
DAG_FILE = ROOT / "dags" / "ch10_map_shop_files.py"
STARTER = ROOT / "practice" / "ch10_my_map_shop_files.py"
SOLUTION = ROOT / "solutions" / "ch10_my_map_shop_files.py"
MAKE_DATA = ROOT / "scripts" / "make_data.py"

ARROWS = {"find_files": ["load_file"], "load_file": ["add_up"], "add_up": []}
# The list find_files returns is the folder's file names sorted, so map index 0 is
# market_street, 1 is old_mill and 2 is riverside (the late file leaves old_mill out).
SHOPS = {
    "2026-09-08": ["market_street", "old_mill", "riverside"],
    "2026-09-23": ["market_street", "riverside"],
    "2026-10-05": [],  # after the data ends: no folder
}
AMOUNTS = {
    "2026-09-08": ["733.70", "332.85", "583.05"],
    "2026-09-23": ["921.75", "477.15"],
    "2026-10-05": [],
}
LINES = {
    "2026-09-08": "Revenue for 2026-09-08 from 3 till files: 1,649.60",
    "2026-09-23": "Revenue for 2026-09-23 from 2 till files: 1,398.90",
    "2026-10-05": "Revenue for 2026-10-05 from 0 till files: 0.00",
}


def at(day: str) -> datetime:
    """A run's logical date: midnight UTC on the day, as `dags test <dag_id> <day>` makes it."""
    return datetime.fromisoformat(day).replace(tzinfo=UTC)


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


def load(path: Path, folder: Path) -> tuple[DagBag, str]:
    """Copy one DAG file into a folder of its own and load that folder."""
    folder.mkdir(exist_ok=True)
    shutil.copy(path, folder / path.name)
    return DagBag(dag_folder=str(folder)), path.stem


def arrows(dag) -> dict[str, list[str]]:
    return {t.task_id: sorted(t.downstream_task_ids) for t in dag.tasks}


def stems(paths: list[str]) -> list[str]:
    return [Path(p).stem for p in paths]


def test_the_dag_loads_and_follows_the_conventions(tmp_path):
    bag, dag_id = load(DAG_FILE, tmp_path / "dags")
    assert bag.import_errors == {}
    dag = bag.dags[dag_id]
    assert dag_id == "ch10_map_shop_files"
    assert "ch10" in dag.tags
    assert type(dag.timetable).__name__ == "NullTimetable"


def test_the_loads_are_one_mapped_task_between_the_list_and_the_total(tmp_path):
    bag, dag_id = load(DAG_FILE, tmp_path / "dags")
    dag = bag.dags[dag_id]
    assert arrows(dag) == ARROWS
    mapped = dag.get_task("load_file")
    assert mapped.is_mapped
    assert not dag.get_task("find_files").is_mapped
    assert not dag.get_task("add_up").is_mapped
    # .expand(path=...) maps over the list; .partial(places=2) is the same for every copy
    assert list(mapped.op_kwargs_expand_input.value) == ["path"]
    assert mapped.partial_kwargs["op_kwargs"] == {"places": 2}


@pytest.mark.parametrize("day", SHOPS)
def test_find_files_lists_what_arrived_in_file_name_order(tmp_path, bakery_data, capsys, day):
    bag, dag_id = load(DAG_FILE, tmp_path / "dags")
    find_files = bag.dags[dag_id].get_task("find_files").python_callable
    capsys.readouterr()
    paths = find_files(logical_date=at(day))
    assert stems(paths) == SHOPS[day]
    assert all(isinstance(p, str) for p in paths)  # paths, not Path objects: they go through JSON
    assert capsys.readouterr().out.strip() == f"{len(SHOPS[day])} till files for {day}"


def test_old_mills_late_file_is_simply_not_in_the_list(tmp_path, bakery_data):
    bag, dag_id = load(DAG_FILE, tmp_path / "dags")
    find_files = bag.dags[dag_id].get_task("find_files").python_callable
    assert "old_mill" in stems(find_files(logical_date=at("2026-09-22")))
    assert "old_mill" not in stems(find_files(logical_date=at("2026-09-23")))


@pytest.mark.parametrize("day", ["2026-09-08", "2026-09-23"])
def test_each_copy_of_the_load_prints_and_returns_its_files_revenue(tmp_path, bakery_data, capsys, day):
    bag, dag_id = load(DAG_FILE, tmp_path / "dags")
    dag = bag.dags[dag_id]
    paths = dag.get_task("find_files").python_callable(logical_date=at(day))
    load_file = dag.get_task("load_file").python_callable
    capsys.readouterr()
    got = [load_file(path=path, places=2) for path in paths]
    assert got == AMOUNTS[day]
    assert capsys.readouterr().out.splitlines() == [
        f"{shop}: {amount}" for shop, amount in zip(SHOPS[day], AMOUNTS[day], strict=True)
    ]


def test_places_is_what_the_partial_argument_changes(tmp_path, bakery_data):
    bag, dag_id = load(DAG_FILE, tmp_path / "dags")
    dag = bag.dags[dag_id]
    path = dag.get_task("find_files").python_callable(logical_date=at("2026-09-08"))[2]
    assert dag.get_task("load_file").python_callable(path=path, places=3) == "583.050"


@pytest.mark.parametrize("day", SHOPS)
def test_add_up_totals_the_results_and_says_how_many_files_stand_behind_them(tmp_path, capsys, day):
    bag, dag_id = load(DAG_FILE, tmp_path / "dags")
    add_up = bag.dags[dag_id].get_task("add_up").python_callable
    capsys.readouterr()
    add_up(iter(AMOUNTS[day]), at(day))  # a mapped result arrives as a lazy sequence
    assert capsys.readouterr().out.strip() == LINES[day]


def test_the_x101_starter_loops_inside_one_task_and_already_works(tmp_path, bakery_data, capsys):
    bag, dag_id = load(STARTER, tmp_path / "dags")
    assert bag.import_errors == {}
    assert dag_id == "ch10_my_map_shop_files"
    dag = bag.dags[dag_id]
    assert "ch10" in dag.tags
    assert not any(t.is_mapped for t in dag.tasks)
    paths = dag.get_task("find_files").python_callable(logical_date=at("2026-09-08"))
    capsys.readouterr()
    amounts = dag.get_task("load_all").python_callable(paths)
    assert amounts == AMOUNTS["2026-09-08"]


def test_the_x101_solution_maps_the_load(tmp_path, bakery_data, capsys):
    bag, dag_id = load(SOLUTION, tmp_path / "dags")
    assert bag.import_errors == {}
    dag = bag.dags[dag_id]
    assert "ch10" in dag.tags
    assert arrows(dag) == ARROWS
    mapped = dag.get_task("load_file")
    assert mapped.is_mapped
    assert list(mapped.op_kwargs_expand_input.value) == ["path"]
    assert mapped.partial_kwargs["op_kwargs"] == {"places": 2}
    for day in ("2026-09-08", "2026-09-23"):
        paths = dag.get_task("find_files").python_callable(logical_date=at(day))
        amounts = [mapped.python_callable(path=p, places=2) for p in paths]
        capsys.readouterr()
        dag.get_task("add_up").python_callable(iter(amounts), at(day))
        assert capsys.readouterr().out.strip() == LINES[day]

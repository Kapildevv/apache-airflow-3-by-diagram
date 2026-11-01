"""Chapter 6: ch06_count_lines counts a day's sales lines, and its arrows are right.

The bakery data is made into a temporary folder and the helpers read from
there. The DAG files are loaded the way Airflow loads them (a DagBag), and the
tasks' own functions are called, so no Airflow stack has to be running.
"""

import shutil
import subprocess
import sys
from pathlib import Path

import pytest
from airflow.models import DagBag
from airflow.sdk import DAG, chain, task

ROOT = Path(__file__).resolve().parents[1]
DAG_FILE = ROOT / "dags" / "ch06_count_lines.py"
STARTER = ROOT / "practice" / "ch06_my_count_lines.py"
SOLUTION = ROOT / "solutions" / "ch06_my_count_lines.py"
MAKE_DATA = ROOT / "scripts" / "make_data.py"

COUNTS = {"count_riverside": 90, "count_market_street": 115, "count_old_mill": 49}


@pytest.fixture(scope="module")
def data(tmp_path_factory) -> Path:
    out = tmp_path_factory.mktemp("data")
    subprocess.run([sys.executable, str(MAKE_DATA), "--out", str(out)],
                   check=True, capture_output=True)
    return out


@pytest.fixture
def bakery_data(data, monkeypatch):
    """Point the till-file helpers at the temporary data."""
    monkeypatch.setattr("include.bakery.tills.INCOMING_DIR", data / "incoming")


def load(path: Path, folder: Path) -> tuple[DagBag, str]:
    """Copy one DAG file into a folder of its own and load that folder."""
    folder.mkdir(exist_ok=True)
    shutil.copy(path, folder / path.name)
    return DagBag(dag_folder=str(folder)), path.stem


def arrows(dag) -> dict[str, list[str]]:
    return {t.task_id: sorted(t.downstream_task_ids) for t in dag.tasks}


def test_the_dag_loads_and_follows_the_conventions(tmp_path):
    bag, dag_id = load(DAG_FILE, tmp_path / "dags")
    assert bag.import_errors == {}
    dag = bag.dags[dag_id]
    assert dag_id == "ch06_count_lines"
    assert "ch06" in dag.tags
    assert type(dag.timetable).__name__ == "NullTimetable"  # schedule=None: only when triggered


def test_the_arrows(tmp_path):
    bag, dag_id = load(DAG_FILE, tmp_path / "dags")
    counts = sorted(COUNTS)
    assert arrows(bag.dags[dag_id]) == {
        "check_day": counts,  # check_day >> [the three counts]
        **{name: ["report_total"] for name in counts},  # return values
        "report_total": [],
    }


def test_the_case_results(tmp_path, bakery_data, capsys):
    bag, dag_id = load(DAG_FILE, tmp_path / "dags")
    dag = bag.dags[dag_id]
    for name, expected in COUNTS.items():
        assert dag.get_task(name).python_callable() == expected
    dag.get_task("check_day").python_callable()
    dag.get_task("report_total").python_callable(90, 115, 49)
    out = capsys.readouterr().out.splitlines()
    assert "riverside: 90 sales lines on 2026-09-08" in out
    assert "market_street: 115 sales lines on 2026-09-08" in out
    assert "old_mill: 49 sales lines on 2026-09-08" in out
    assert "Found 3 till files for 2026-09-08" in out
    assert "total: 254 sales lines on 2026-09-08" in out


def test_right_left_and_chain_draw_the_same_arrows():
    def build(style: str) -> dict[str, list[str]]:
        with DAG(dag_id=f"arrows_{style}", schedule=None) as dag:
            @task
            def a() -> None: ...

            @task
            def b() -> None: ...

            @task
            def c() -> None: ...

            first, second, third = a(), b(), c()
            if style == "right":
                first >> second >> third
            elif style == "left":
                third << second << first
            else:
                chain(first, second, third)
        return arrows(dag)

    expected = {"a": ["b"], "b": ["c"], "c": []}
    assert build("right") == build("left") == build("chain") == expected


def test_a_typo_in_the_import_names_the_file_and_line(tmp_path):
    broken = tmp_path / "ch06_count_lines.py"
    broken.write_text(DAG_FILE.read_text(encoding="utf-8").replace(
        "import dag, task", "import dag, taks"), encoding="utf-8")
    bag = DagBag(dag_folder=str(tmp_path))
    assert bag.dags == {}
    (message,) = bag.import_errors.values()
    assert 'ch06_count_lines.py", line 11, in <module>' in message
    assert "cannot import name 'taks'" in message


def test_the_starter_loads_and_counts_nothing_yet(tmp_path):
    bag, dag_id = load(STARTER, tmp_path / "dags")
    assert bag.import_errors == {}
    assert dag_id == "ch06_my_count_lines"
    assert [t.task_id for t in bag.dags[dag_id].tasks] == ["check_day"]


def test_the_solution_gives_the_check_values(tmp_path, bakery_data, capsys):
    bag, dag_id = load(SOLUTION, tmp_path / "dags")
    assert bag.import_errors == {}
    dag = bag.dags[dag_id]
    assert dag_id == "ch06_my_count_lines" and "ch06" in dag.tags
    assert arrows(dag)["check_day"] == sorted(COUNTS)
    assert dag.get_task("report_total").upstream_task_ids == set(COUNTS)
    values = [dag.get_task(name).python_callable() for name in COUNTS]
    assert values == [90, 115, 49]
    dag.get_task("report_total").python_callable(*values)
    assert "total: 254 sales lines on 2026-09-08" in capsys.readouterr().out

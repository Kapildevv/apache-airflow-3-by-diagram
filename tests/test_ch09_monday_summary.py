"""Chapter 9: ch09_monday_summary groups the loads, branches on the weekday and joins.

The bakery data is made into a temporary folder and the helpers read from
there. The DAG files are loaded the way Airflow loads them (a DagBag) and the
tasks' own functions are called with a logical date, so no Airflow stack has to
be running.
"""

import shutil
import subprocess
import sys
from datetime import UTC, datetime, timedelta
from decimal import Decimal
from pathlib import Path

import pytest
from airflow.models import DagBag

ROOT = Path(__file__).resolve().parents[1]
DAG_FILE = ROOT / "dags" / "ch09_monday_summary.py"
STARTER = ROOT / "practice" / "ch09_my_monday_summary.py"
SOLUTION = ROOT / "solutions" / "ch09_my_monday_summary.py"
STARTER_LOADS = ROOT / "practice" / "ch09_my_shop_loads.py"
SOLUTION_LOADS = ROOT / "solutions" / "ch09_my_shop_loads.py"
MAKE_DATA = ROOT / "scripts" / "make_data.py"

LOADS = ["shop_loads.load_riverside", "shop_loads.load_market_street", "shop_loads.load_old_mill"]
REVENUE = {"riverside": "583.05", "market_street": "733.70", "old_mill": "332.85"}  # 2026-09-08
ARROWS = {
    "is_monday": ["weekly_total"],
    "shop_loads.load_riverside": ["daily_summary"],
    "shop_loads.load_market_street": ["daily_summary"],
    "shop_loads.load_old_mill": ["daily_summary"],
    "daily_summary": ["report"],
    "weekly_total": ["report"],
    "report": [],
}
LOADS_ARROWS = {
    "shop_loads.load_riverside": ["daily_summary"],
    "shop_loads.load_market_street": ["daily_summary"],
    "shop_loads.load_old_mill": ["daily_summary"],
    "daily_summary": [],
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


def test_the_dag_loads_and_follows_the_conventions(tmp_path):
    bag, dag_id = load(DAG_FILE, tmp_path / "dags")
    assert bag.import_errors == {}
    dag = bag.dags[dag_id]
    assert dag_id == "ch09_monday_summary"
    assert "ch09" in dag.tags
    assert type(dag.timetable).__name__ == "NullTimetable"


def test_the_loads_are_a_group_and_the_arrows_are_the_figures(tmp_path):
    bag, dag_id = load(DAG_FILE, tmp_path / "dags")
    dag = bag.dags[dag_id]
    assert arrows(dag) == ARROWS
    group = dag.task_group.children["shop_loads"]
    assert sorted(group.children) == sorted(LOADS)
    assert group.group_id == "shop_loads"
    # no arrow joins one load to another, so they can run side by side
    for load_id in LOADS:
        assert not set(dag.get_task(load_id).downstream_task_ids) & set(LOADS)
    # the branch has nothing upstream: it waits for no load
    assert dag.get_task("is_monday").upstream_task_ids == set()


def test_only_the_join_changes_its_trigger_rule(tmp_path):
    bag, dag_id = load(DAG_FILE, tmp_path / "dags")
    dag = bag.dags[dag_id]
    rules = {t.task_id: t.trigger_rule.value for t in dag.tasks}
    assert rules.pop("report") == "none_failed_min_one_success"
    assert set(rules.values()) == {"all_success"}


def test_the_branch_picks_the_weekly_path_on_mondays_only(tmp_path):
    bag, dag_id = load(DAG_FILE, tmp_path / "dags")
    branch = bag.dags[dag_id].get_task("is_monday").python_callable
    assert branch(logical_date=at("2026-09-14")) == "weekly_total"  # a Monday
    assert branch(logical_date=at("2026-09-08")) is None  # a Tuesday
    days = [(datetime(2026, 9, 7, tzinfo=UTC) + timedelta(days=n)) for n in range(28)]
    mondays = [day.strftime("%Y-%m-%d") for day in days if branch(logical_date=day) == "weekly_total"]
    assert mondays == ["2026-09-07", "2026-09-14", "2026-09-21", "2026-09-28"]


def test_each_load_prints_and_returns_its_shops_revenue(tmp_path, bakery_data, capsys):
    bag, dag_id = load(DAG_FILE, tmp_path / "dags")
    dag = bag.dags[dag_id]
    capsys.readouterr()  # loading the DAG files logs a line; start from an empty page
    for shop, amount in REVENUE.items():
        got = dag.get_task(f"shop_loads.load_{shop}").python_callable(logical_date=at("2026-09-08"))
        assert got == amount
    assert capsys.readouterr().out.splitlines() == [f"{s}: {a}" for s, a in REVENUE.items()]
    total = dag.get_task("daily_summary").python_callable(**REVENUE)
    assert total == "1649.60"


def test_old_mills_late_file_makes_its_load_fail(tmp_path, bakery_data):
    bag, dag_id = load(DAG_FILE, tmp_path / "dags")
    old_mill = bag.dags[dag_id].get_task("shop_loads.load_old_mill").python_callable
    with pytest.raises(FileNotFoundError):
        old_mill(logical_date=at("2026-09-23"))


def test_weekly_total_adds_the_week_before_and_counts_the_files(tmp_path, bakery_data, capsys):
    bag, dag_id = load(DAG_FILE, tmp_path / "dags")
    weekly = bag.dags[dag_id].get_task("weekly_total").python_callable
    capsys.readouterr()
    weekly(logical_date=at("2026-09-14"))
    assert capsys.readouterr().out.strip() == "Week of 2026-09-07: 13,809.45 from 21 till files"
    # the week of the 21st is missing Old Mill's late file: 20 files and a smaller sum
    weekly(logical_date=at("2026-09-28"))
    out = capsys.readouterr().out
    assert "from 20 till files" in out
    assert f"{Decimal('14004.55') - Decimal('380.70'):,.2f}" in out  # the week's total minus the late file


def test_report_prints_the_day(tmp_path, capsys):
    bag, dag_id = load(DAG_FILE, tmp_path / "dags")
    report = bag.dags[dag_id].get_task("report").python_callable
    capsys.readouterr()
    report("1649.60", at("2026-09-08"))
    assert capsys.readouterr().out.splitlines() == ["Revenue for 2026-09-08: 1,649.60"]


def test_the_x91_starter_loads_with_the_loads_and_no_branch_yet(tmp_path):
    bag, dag_id = load(STARTER, tmp_path / "dags")
    assert bag.import_errors == {}
    assert dag_id == "ch09_my_monday_summary"
    assert "is_monday" not in {t.task_id for t in bag.dags[dag_id].tasks}


def test_the_x91_solution_has_the_chapters_shape(tmp_path, bakery_data, capsys):
    bag, dag_id = load(SOLUTION, tmp_path / "dags")
    assert bag.import_errors == {}
    dag = bag.dags[dag_id]
    assert "ch09" in dag.tags
    assert arrows(dag) == ARROWS
    assert dag.get_task("report").trigger_rule.value == "none_failed_min_one_success"
    assert dag.get_task("is_monday").python_callable(logical_date=at("2026-09-14")) == "weekly_total"
    assert dag.get_task("is_monday").python_callable(logical_date=at("2026-09-08")) is None
    capsys.readouterr()
    dag.get_task("weekly_total").python_callable(logical_date=at("2026-09-14"))
    assert "Week of 2026-09-07: 13,809.45 from 21 till files" in capsys.readouterr().out


def test_the_x92_starter_has_flat_loads_and_no_limit(tmp_path):
    bag, dag_id = load(STARTER_LOADS, tmp_path / "dags")
    assert bag.import_errors == {}
    assert dag_id == "ch09_my_shop_loads"
    dag = bag.dags[dag_id]
    assert sorted(t.task_id for t in dag.tasks) == [
        "daily_summary", "load_market_street", "load_old_mill", "load_riverside"]
    assert dag.max_active_tasks == 16


def test_the_x92_solution_groups_the_loads_and_runs_one_task_at_a_time(tmp_path, bakery_data, capsys):
    bag, dag_id = load(SOLUTION_LOADS, tmp_path / "dags")
    assert bag.import_errors == {}
    dag = bag.dags[dag_id]
    assert "ch09" in dag.tags
    assert arrows(dag) == LOADS_ARROWS
    assert dag.max_active_tasks == 1
    capsys.readouterr()
    amounts = [dag.get_task(i).python_callable(logical_date=at("2026-09-08")) for i in LOADS]
    assert amounts == list(REVENUE.values())
    capsys.readouterr()
    dag.get_task("daily_summary").python_callable(*amounts)
    assert capsys.readouterr().out.strip() == "Day total: 1,649.60"

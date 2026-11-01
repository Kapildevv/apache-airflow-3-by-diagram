"""Chapter 15: the parent, the child and the check, and X15.1 and X15.2.

The DAG files are loaded the way Airflow loads them (a DagBag) and each task's own function is
called, so neither the stack nor the warehouse has to be running. The warehouse calls are
replaced by recorders, and the till files are the generated data in a temporary folder. The
checks cover what the chapter says about each file: the parent turns any date inside a week
into the New York Monday and hands each child midnight New York of its day as the logical date
and the day as conf, the trigger task waits deferrably and clears an existing run, the child
loads the files that are there and then fails naming the missing one (2026-09-23, Old Mill),
the sensor matches the child's logical date in reschedule mode, and the X15.1 and X15.2
starters and solutions do what their exercises say.
"""

import shutil
import subprocess
import sys
from decimal import Decimal
from pathlib import Path
from types import SimpleNamespace

import pendulum
import pytest
from airflow.models import DagBag
from airflow.sdk.exceptions import AirflowFailException

ROOT = Path(__file__).resolve().parents[1]
DAGS = ROOT / "dags"
MAKE_DATA = ROOT / "scripts" / "make_data.py"
NEW_YORK = "America/New_York"


@pytest.fixture(scope="module")
def data(tmp_path_factory) -> Path:
    out = tmp_path_factory.mktemp("data")
    subprocess.run([sys.executable, str(MAKE_DATA), "--out", str(out)], check=True, capture_output=True)
    return out


@pytest.fixture
def bakery_data(data, monkeypatch) -> Path:
    monkeypatch.setattr("include.bakery.tills.INCOMING_DIR", data / "incoming")
    return data


def load(path: Path, folder: Path) -> tuple[DagBag, str]:
    """Copy one DAG file into a folder of its own and load that folder."""
    folder.mkdir(exist_ok=True)
    shutil.copy(path, folder / path.name)
    return DagBag(dag_folder=str(folder)), path.stem


def midnight_new_york(day: str) -> pendulum.DateTime:
    """A child run's logical date: midnight New York of the day, as a task receives it (UTC)."""
    return pendulum.parse(f"{day}T00:00:00", tz=NEW_YORK).in_timezone("UTC")


def task_function(path: Path, tmp_path: Path, task_id: str):
    bag, dag_id = load(path, tmp_path / "dags")
    assert bag.import_errors == {}
    return bag.dags[dag_id].get_task(task_id).python_callable


# --- the child ------------------------------------------------------------------------------


def test_the_child_has_no_schedule_and_three_tasks(tmp_path):
    bag, dag_id = load(DAGS / "ch15_load_day.py", tmp_path / "dags")
    assert bag.import_errors == {}
    dag = bag.dags[dag_id]
    assert "ch15" in dag.tags
    assert type(dag.timetable).__name__ == "NullTimetable"  # a parent or a person starts it
    assert {t.task_id: sorted(t.downstream_task_ids) for t in dag.tasks} == {
        "create_tables": ["load_day"], "load_day": ["check_files"], "check_files": [],
    }


def test_the_child_loads_the_day_its_conf_names(tmp_path, bakery_data, monkeypatch, capsys):
    load_day = task_function(DAGS / "ch15_load_day.py", tmp_path, "load_day")
    inserted, rebuilt = [], []
    monkeypatch.setitem(load_day.__globals__, "insert_sales_lines", lambda lines: inserted.append(len(lines)) or len(lines))
    monkeypatch.setitem(load_day.__globals__, "rebuild_sales_daily", rebuilt.append)
    capsys.readouterr()
    assert load_day(SimpleNamespace(conf={"day": "2026-09-24"})) == "2026-09-24"
    assert inserted == [293] and rebuilt == ["2026-09-24"]  # 98 + 130 + 65 lines
    assert capsys.readouterr().out.splitlines() == ["2026-09-24: 3 till files, 293 lines read, 293 new"]


def test_the_late_day_loads_two_files_and_then_the_check_names_the_third(tmp_path, bakery_data, monkeypatch, capsys):
    load_day = task_function(DAGS / "ch15_load_day.py", tmp_path, "load_day")
    check_files = task_function(DAGS / "ch15_load_day.py", tmp_path, "check_files")
    monkeypatch.setitem(load_day.__globals__, "insert_sales_lines", lambda lines: len(lines))
    monkeypatch.setitem(load_day.__globals__, "rebuild_sales_daily", lambda day: None)
    capsys.readouterr()
    day = load_day(SimpleNamespace(conf={"day": "2026-09-23"}))
    assert capsys.readouterr().out.splitlines() == ["2026-09-23: 2 till files, 208 lines read, 208 new"]  # 75 + 133
    with pytest.raises(AirflowFailException, match=r"No till file for 2026-09-23: old_mill\.csv"):
        check_files(day)
    assert check_files("2026-09-24") is None


def test_a_run_without_a_day_in_its_conf_stops_with_a_key_error(tmp_path, bakery_data):
    load_day = task_function(DAGS / "ch15_load_day.py", tmp_path, "load_day")
    with pytest.raises(KeyError, match="day"):
        load_day(SimpleNamespace(conf={}))


# --- the parent -----------------------------------------------------------------------------


def test_the_parent_waits_deferrably_and_clears_an_existing_run(tmp_path):
    bag, dag_id = load(DAGS / "ch15_rebuild_week.py", tmp_path / "dags")
    assert bag.import_errors == {}
    dag = bag.dags[dag_id]
    assert "ch15" in dag.tags
    assert type(dag.timetable).__name__ == "NullTimetable"
    settings = dag.get_task("start_day").partial_kwargs
    assert settings["trigger_dag_id"] == "ch15_load_day"
    assert settings["wait_for_completion"] is True and settings["deferrable"] is True
    assert settings["reset_dag_run"] is True and settings["poke_interval"] == 10
    assert sorted(dag.get_task("create_tables").downstream_task_ids) == ["start_day"]  # tables before seven children


@pytest.mark.parametrize("given", ["2026-09-21T00:00:00-04:00", "2026-09-23T12:00:00-04:00", "2026-09-27T23:00:00-04:00"])
def test_any_new_york_moment_in_the_week_plans_the_same_seven_days(tmp_path, given):
    plan_week = task_function(DAGS / "ch15_rebuild_week.py", tmp_path, "plan_week")
    plan = plan_week(pendulum.parse(given).in_timezone("UTC"))
    assert [pair["conf"]["day"] for pair in plan] == [f"2026-09-{n}" for n in range(21, 28)]
    for pair in plan:  # midnight New York of the day, written with its offset
        assert pendulum.parse(pair["logical_date"]) == midnight_new_york(pair["conf"]["day"])
        assert pair["logical_date"].endswith("T00:00:00-04:00")


def test_a_bare_date_is_the_evening_before_in_new_york_so_it_plans_the_week_before(tmp_path):
    plan_week = task_function(DAGS / "ch15_rebuild_week.py", tmp_path, "plan_week")
    plan = plan_week(pendulum.datetime(2026, 9, 21, tz="UTC"))  # 2026-09-21T00:00:00+00:00 is Sunday 20:00 in New York
    assert plan[0]["conf"]["day"] == "2026-09-14"


def test_the_clocks_going_back_do_not_move_the_week(tmp_path):
    plan_week = task_function(DAGS / "ch15_rebuild_week.py", tmp_path, "plan_week")
    plan = plan_week(midnight_new_york("2026-10-28"))  # 1 November is the Sunday the clocks go back
    assert [pair["conf"]["day"] for pair in plan] == [
        "2026-10-26", "2026-10-27", "2026-10-28", "2026-10-29", "2026-10-30", "2026-10-31", "2026-11-01"]
    assert plan[-1]["logical_date"] == "2026-11-01T00:00:00-04:00"


# --- the check ------------------------------------------------------------------------------


def test_the_sensor_waits_for_the_childs_last_task_in_reschedule_mode(tmp_path):
    bag, dag_id = load(DAGS / "ch15_check_day.py", tmp_path / "dags")
    assert bag.import_errors == {}
    dag = bag.dags[dag_id]
    assert "ch15" in dag.tags
    sensor = dag.get_task("wait_for_load")
    assert type(sensor).__name__ == "ExternalTaskSensor"
    assert sensor.external_dag_id == "ch15_load_day" and sensor.external_task_ids == ["check_files"]
    assert (sensor.mode, sensor.poke_interval, sensor.timeout) == ("reschedule", 20, 300)
    assert sorted(sensor.downstream_task_ids) == ["report"]


def test_the_report_reads_new_york_midnight_as_that_day_and_a_bare_date_as_the_day_before(tmp_path, monkeypatch, capsys):
    report = task_function(DAGS / "ch15_check_day.py", tmp_path, "report")
    asked = []
    monkeypatch.setitem(report.__globals__, "day_totals", lambda day: asked.append(day) or (3, Decimal("1916.10")))
    capsys.readouterr()
    report(midnight_new_york("2026-09-24"))
    assert capsys.readouterr().out.splitlines() == ["2026-09-24: 3 shops, 1,916.10"]
    report(pendulum.datetime(2026, 9, 24, tz="UTC"))  # the logical date a bare date gives
    assert asked == ["2026-09-24", "2026-09-23"]


# --- X15.1: the check -----------------------------------------------------------------------

X151_STARTER = ROOT / "practice" / "ch15_my_check_day.py"
X151_SOLUTION = ROOT / "solutions" / "ch15_my_check_day.py"


def test_the_x151_starter_waits_for_nothing_and_prints_nothing_yet(tmp_path, monkeypatch, capsys):
    bag, dag_id = load(X151_STARTER, tmp_path / "dags")
    assert bag.import_errors == {}
    assert dag_id == "ch15_my_check_day"
    dag = bag.dags[dag_id]
    assert "ch15" in dag.tags
    assert type(dag.get_task("wait_for_load")).__name__ == "EmptyOperator"
    report = dag.get_task("report").python_callable
    monkeypatch.setitem(report.__globals__, "day_totals", lambda day: (3, Decimal("2135.70")))
    capsys.readouterr()
    report(midnight_new_york("2026-09-25"))
    assert capsys.readouterr().out == ""
    assert all(f"TODO {n}" in X151_STARTER.read_text(encoding="utf-8") for n in (1, 2))


def test_the_x151_solution_is_the_chapters_check_under_its_own_name(tmp_path, monkeypatch, capsys):
    bag, dag_id = load(X151_SOLUTION, tmp_path / "dags")
    assert bag.import_errors == {}
    dag = bag.dags[dag_id]
    assert "ch15" in dag.tags
    sensor = dag.get_task("wait_for_load")
    assert (type(sensor).__name__, sensor.external_dag_id, sensor.external_task_ids, sensor.mode) == (
        "ExternalTaskSensor", "ch15_load_day", ["check_files"], "reschedule")
    report = dag.get_task("report").python_callable
    monkeypatch.setitem(report.__globals__, "day_totals", lambda day: (3, Decimal("2135.70")))
    capsys.readouterr()
    report(midnight_new_york("2026-09-25"))
    assert capsys.readouterr().out.splitlines() == ["2026-09-25: 3 shops, 2,135.70"]


# --- X15.2: the parent ----------------------------------------------------------------------

X152_STARTER = ROOT / "practice" / "ch15_my_rebuild_week.py"
X152_SOLUTION = ROOT / "solutions" / "ch15_my_rebuild_week.py"


def test_the_x152_starter_plans_the_week_but_starts_nothing_yet(tmp_path):
    bag, dag_id = load(X152_STARTER, tmp_path / "dags")
    assert bag.import_errors == {}
    assert dag_id == "ch15_my_rebuild_week"
    dag = bag.dags[dag_id]
    assert "ch15" in dag.tags
    assert type(dag.get_task("start_day")).__name__ == "EmptyOperator"
    plan = dag.get_task("plan_week").python_callable(midnight_new_york("2026-09-14"))
    assert [pair["conf"]["day"] for pair in plan] == [f"2026-09-{n}" for n in range(14, 21)]
    assert "TODO" in X152_STARTER.read_text(encoding="utf-8")


def test_the_x152_solution_is_the_chapters_parent_under_its_own_name(tmp_path):
    bag, dag_id = load(X152_SOLUTION, tmp_path / "dags")
    assert bag.import_errors == {}
    dag = bag.dags[dag_id]
    assert "ch15" in dag.tags
    settings = dag.get_task("start_day").partial_kwargs
    assert settings["trigger_dag_id"] == "ch15_load_day"
    assert settings["wait_for_completion"] is True and settings["deferrable"] is True
    assert settings["reset_dag_run"] is True
    original = DagBag(dag_folder=str(DAGS)).dags["ch15_rebuild_week"].get_task("start_day").partial_kwargs
    assert settings == original

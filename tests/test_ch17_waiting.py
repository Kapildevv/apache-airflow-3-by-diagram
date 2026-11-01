"""Chapter 17: the late-file wait, the price approval, and X17.1 and X17.2.

The DAG files are loaded the way Airflow loads them (a DagBag) and each task's own function is
called, so neither the stack nor the warehouse has to be running. The warehouse calls are
replaced by recorders, and the till files and reference tables are the generated data in a
temporary folder. The checks cover what the chapter says: the sensors look for Old Mill's file
under the path of fs_default, one in reschedule mode and one deferrable, both with a timeout;
a sensor finds the file only once it is in incoming/; load_day loads two files before the late
one arrives and three after; the approval is an ApprovalOperator whose answer on timeout is
"Reject", with a timeout that is not the 7 days a sensor would wait; the changes it shows are
the three Halloween prices; and the X17.1 and X17.2 starters and solutions do what their
exercises say.
"""

import shutil
import subprocess
import sys
from datetime import timedelta
from decimal import Decimal
from pathlib import Path

import pendulum
import pytest
from airflow.models import DagBag

ROOT = Path(__file__).resolve().parents[1]
DAGS = ROOT / "dags"
MAKE_DATA = ROOT / "scripts" / "make_data.py"
NEW_YORK = "America/New_York"
LATE_DAY = "2026-09-23"

WAIT = DAGS / "ch17_wait_for_old_mill.py"
APPROVE = DAGS / "ch17_approve_holiday_prices.py"
X171_STARTER = ROOT / "practice" / "ch17_my_wait_for_old_mill.py"
X171_SOLUTION = ROOT / "solutions" / "ch17_my_wait_for_old_mill.py"
X172_STARTER = ROOT / "practice" / "ch17_my_approve_prices.py"
X172_SOLUTION = ROOT / "solutions" / "ch17_my_approve_prices.py"


@pytest.fixture(scope="module")
def data(tmp_path_factory) -> Path:
    out = tmp_path_factory.mktemp("data")
    subprocess.run([sys.executable, str(MAKE_DATA), "--out", str(out)], check=True, capture_output=True)
    return out


@pytest.fixture
def bakery_data(data, monkeypatch) -> Path:
    monkeypatch.setattr("include.bakery.tills.INCOMING_DIR", data / "incoming")
    monkeypatch.setattr("include.bakery.holidays.REFERENCE_DIR", data / "reference")
    return data


def load(path: Path, folder: Path) -> tuple[DagBag, str]:
    """Copy one DAG file into a folder of its own and load that folder."""
    folder.mkdir(parents=True, exist_ok=True)
    shutil.copy(path, folder / path.name)
    return DagBag(dag_folder=str(folder)), path.stem


def dag_of(path: Path, tmp_path: Path):
    bag, dag_id = load(path, tmp_path / "dags")
    assert bag.import_errors == {}
    return bag.dags[dag_id]


def midnight_new_york(day: str) -> pendulum.DateTime:
    """A run's logical date: midnight New York of the day, as a task receives it (UTC)."""
    return pendulum.parse(f"{day}T00:00:00", tz=NEW_YORK).in_timezone("UTC")


# --- the late file ----------------------------------------------------------------------------


def test_the_wait_is_a_hand_started_dag_with_two_waits_before_the_load(tmp_path):
    dag = dag_of(WAIT, tmp_path)
    assert "ch17" in dag.tags
    assert type(dag.timetable).__name__ == "NullTimetable"
    assert {t.task_id: sorted(t.downstream_task_ids) for t in dag.tasks} == {
        "create_tables": ["wait_deferred", "wait_reschedule"],
        "wait_reschedule": ["load_day"],
        "wait_deferred": ["load_day"],
        "load_day": [],
    }


def test_one_sensor_reschedules_and_the_other_hands_its_wait_to_the_triggerer(tmp_path):
    dag = dag_of(WAIT, tmp_path)
    rescheduled, deferred = dag.get_task("wait_reschedule"), dag.get_task("wait_deferred")
    assert type(rescheduled).__name__ == type(deferred).__name__ == "FileSensor"
    assert (rescheduled.mode, rescheduled.deferrable) == ("reschedule", False)
    assert deferred.deferrable is True
    for sensor in (rescheduled, deferred):
        assert sensor.fs_conn_id == "fs_default"
        assert sensor.poke_interval == 15
        assert sensor.timeout == 3600  # not the 7 days a sensor waits when it is left alone
        assert "filepath" in sensor.template_fields
        assert sensor.filepath == "incoming/{{ ds }}/old_mill.csv"


def test_a_sensor_left_alone_pokes_every_minute_for_seven_days(tmp_path):
    folder = tmp_path / "dags"
    folder.mkdir()
    (folder / "probe_defaults.py").write_text(
        "from airflow.providers.standard.sensors.filesystem import FileSensor\n"
        "from airflow.sdk import dag\n\n\n"
        "@dag(schedule=None)\n"
        "def probe_defaults():\n"
        "    FileSensor(task_id='plain', filepath='x')\n\n\n"
        "probe_defaults()\n",
        encoding="utf-8",
    )
    bag = DagBag(dag_folder=str(folder))
    assert bag.import_errors == {}
    sensor = bag.dags["probe_defaults"].get_task("plain")
    assert (sensor.mode, sensor.poke_interval, sensor.timeout) == ("poke", 60, 7 * 24 * 3600)
    assert (sensor.fs_conn_id, sensor.deferrable, sensor.soft_fail) == ("fs_default", False, False)


def test_the_sensor_finds_the_file_only_once_it_is_in_incoming(tmp_path, monkeypatch):
    base = tmp_path / "data"
    (base / "incoming" / LATE_DAY).mkdir(parents=True)
    monkeypatch.setenv("AIRFLOW_CONN_FS_DEFAULT", f"fs:///?path={base.as_posix().replace('/', '%2F')}")
    sensor = dag_of(WAIT, tmp_path).get_task("wait_reschedule")
    sensor.filepath = f"incoming/{LATE_DAY}/old_mill.csv"  # what {{ ds }} renders to
    assert sensor.poke(context={}) is False  # the file is still in late/
    (base / "incoming" / LATE_DAY / "old_mill.csv").write_text("sale_id\n", encoding="utf-8")
    assert sensor.poke(context={}) is True


def test_the_load_reads_two_files_before_the_late_one_arrives_and_three_after(tmp_path, bakery_data, monkeypatch, capsys):
    load_day = dag_of(WAIT, tmp_path).get_task("load_day").python_callable
    rebuilt = []
    monkeypatch.setitem(load_day.__globals__, "insert_sales_lines", lambda lines: len(lines))
    monkeypatch.setitem(load_day.__globals__, "rebuild_sales_daily", rebuilt.append)
    monkeypatch.setitem(load_day.__globals__, "day_totals", lambda day: (3, Decimal("1779.60")))
    capsys.readouterr()
    load_day(midnight_new_york(LATE_DAY))
    assert capsys.readouterr().out.splitlines() == [
        "2026-09-23: 2 till files, 208 lines read, 208 new",  # 75 + 133 lines
        "2026-09-23: 3 shops, 1,779.60",
    ]
    shutil.copy(bakery_data / "late" / LATE_DAY / "old_mill.csv", bakery_data / "incoming" / LATE_DAY / "old_mill.csv")
    load_day(midnight_new_york(LATE_DAY))
    assert capsys.readouterr().out.splitlines()[0] == "2026-09-23: 3 till files, 273 lines read, 273 new"  # + 65
    assert rebuilt == [LATE_DAY, LATE_DAY]


# --- the approval -----------------------------------------------------------------------------


def test_the_approval_is_a_person_task_that_rejects_on_timeout(tmp_path):
    dag = dag_of(APPROVE, tmp_path)
    assert "ch17" in dag.tags
    assert type(dag.timetable).__name__ == "NullTimetable"
    approve = dag.get_task("approve_prices")
    assert type(approve).__name__ == "ApprovalOperator"
    assert approve.options == ["Approve", "Reject"]
    assert approve.defaults == ["Reject"]
    assert approve.response_timeout == timedelta(minutes=3)
    assert approve.fail_on_reject is False  # a "Reject" answer succeeds the task and skips publish
    assert approve.assigned_users is None
    assert {t.task_id: sorted(t.downstream_task_ids) for t in dag.tasks} == {
        "list_changes": ["approve_prices", "publish"],
        "approve_prices": ["publish"],
        "publish": [],
    }


def test_the_request_shows_the_three_halloween_prices(tmp_path, bakery_data, capsys):
    dag = dag_of(APPROVE, tmp_path)
    text = dag.get_task("list_changes").python_callable()
    assert text.splitlines() == [
        "- P01 Sourdough loaf: 6.50 → 7.15",
        "- P06 Cinnamon bun: 3.75 → 4.35",
        "- P08 Carrot cake slice: 4.50 → 5.40",
    ]
    assert dag.get_task("approve_prices").subject == "Approve the Halloween prices?"
    capsys.readouterr()
    dag.get_task("publish").python_callable(text)
    assert capsys.readouterr().out.splitlines()[0] == "Published the Halloween prices:"


def test_price_changes_list_the_products_whose_price_moves(bakery_data):
    from include.bakery.holidays import price_changes

    assert price_changes("2026-10-31") == [
        ("P01", "Sourdough loaf", "6.50", "7.15"),
        ("P06", "Cinnamon bun", "3.75", "4.35"),
        ("P08", "Carrot cake slice", "4.50", "5.40"),
    ]
    assert all(len(price_changes(day)) == 3 for day in ("2026-11-26", "2026-12-24", "2026-12-31", "2027-02-14"))
    assert price_changes("2026-10-30") == []  # not a holiday


# --- X17.1: the two waits ---------------------------------------------------------------------


def test_the_x171_starter_waits_for_nothing_yet(tmp_path):
    dag = dag_of(X171_STARTER, tmp_path)
    assert dag.dag_id == "ch17_my_wait_for_old_mill"
    assert "ch17" in dag.tags
    for task_id in ("wait_reschedule", "wait_deferred"):
        assert type(dag.get_task(task_id)).__name__ == "EmptyOperator"
    assert all(f"TODO {n}" in X171_STARTER.read_text(encoding="utf-8") for n in (1, 2))


def test_the_x171_solution_is_the_chapters_wait_under_its_own_name(tmp_path):
    dag = dag_of(X171_SOLUTION, tmp_path)
    assert dag.dag_id == "ch17_my_wait_for_old_mill"
    assert "ch17" in dag.tags
    original = dag_of(WAIT, tmp_path / "original")
    for task_id in ("wait_reschedule", "wait_deferred"):
        mine, theirs = dag.get_task(task_id), original.get_task(task_id)
        assert (type(mine).__name__, mine.mode, mine.deferrable, mine.fs_conn_id, mine.filepath) == (
            type(theirs).__name__, theirs.mode, theirs.deferrable, theirs.fs_conn_id, theirs.filepath)
        assert (mine.poke_interval, mine.timeout) == (theirs.poke_interval, theirs.timeout)


# --- X17.2: the approval ----------------------------------------------------------------------


def test_the_x172_starter_asks_nobody_yet(tmp_path):
    dag = dag_of(X172_STARTER, tmp_path)
    assert dag.dag_id == "ch17_my_approve_prices"
    assert "ch17" in dag.tags
    assert type(dag.get_task("approve_prices")).__name__ == "EmptyOperator"
    assert all(f"TODO {n}" in X172_STARTER.read_text(encoding="utf-8") for n in (1, 2))


def test_the_x172_solution_asks_for_approval_and_times_out_in_90_seconds(tmp_path):
    dag = dag_of(X172_SOLUTION, tmp_path)
    assert dag.dag_id == "ch17_my_approve_prices"
    assert "ch17" in dag.tags
    approve = dag.get_task("approve_prices")
    assert type(approve).__name__ == "ApprovalOperator"
    assert approve.defaults == ["Reject"]
    assert approve.response_timeout == timedelta(seconds=90)
    assert approve.subject == "Approve the Halloween prices?"
    assert sorted(approve.downstream_task_ids) == ["publish"]

"""Chapter 18: the loader with retries, the decimal-comma reader, the weekly report's Deadline Alert, X18.1 and X18.3.

The DAG files are loaded the way Airflow loads them (a DagBag) and each task's own function is
called, so neither the stack nor the warehouse has to be running. The till files are the generated
data in a temporary folder and the warehouse calls are replaced by recorders. The checks cover what
the chapter says: tills.read_sales_lines refuses Riverside's "2,80" and prices.read_sales_lines
reads it, giving riverside 443.25 on 2026-09-30 and 13,824.50 for the week of 2026-09-28; the loader
retries twice with a backoff of 2.0 and a timeout; take_lock is a setup task and release_lock its
teardown (so it runs after a failure) while build_daily is an ordinary task; the weekly report has one
experimental Deadline Alert whose async callback is plugins/ch18_alerts.py; and the X18.1 and X18.3
starters and solutions do what their exercises say.
"""

import asyncio
import shutil
import subprocess
import sys
from datetime import timedelta
from decimal import Decimal, InvalidOperation
from pathlib import Path

import pendulum
import pytest
from airflow.models import DagBag

ROOT = Path(__file__).resolve().parents[1]
# The triggerer imports the alert's callback from plugins/. Airflow's own plugins folder is not this
# one when the tests run outside the containers, so name it here.
sys.path.insert(0, str(ROOT / "plugins"))

DAGS = ROOT / "dags"
MAKE_DATA = ROOT / "scripts" / "make_data.py"
NEW_YORK = "America/New_York"

LOADER = DAGS / "ch18_load_with_retries.py"
REPORT = DAGS / "ch18_report_deadline.py"
X181_STARTER = ROOT / "practice" / "ch18_my_load_with_retries.py"
X181_SOLUTION = ROOT / "solutions" / "ch18_my_load_with_retries.py"
X183_STARTER = ROOT / "practice" / "ch18_my_alerts.py"
X183_SOLUTION = ROOT / "solutions" / "ch18_my_alerts.py"

WEEK = [f"2026-09-{d}" for d in (28, 29, 30)] + [f"2026-10-0{d}" for d in (1, 2, 3, 4)]
SHOPS = ["riverside", "market_street", "old_mill"]


@pytest.fixture(scope="module")
def data(tmp_path_factory) -> Path:
    out = tmp_path_factory.mktemp("data")
    subprocess.run([sys.executable, str(MAKE_DATA), "--out", str(out)], check=True, capture_output=True)
    return out


@pytest.fixture
def bakery_data(data, monkeypatch) -> Path:
    monkeypatch.setattr("include.bakery.tills.INCOMING_DIR", data / "incoming")
    monkeypatch.setattr("include.bakery.prices.INCOMING_DIR", data / "incoming")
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
    """A run's data_interval_start: midnight New York of the day, as a task receives it (UTC)."""
    return pendulum.parse(f"{day}T00:00:00", tz=NEW_YORK).in_timezone("UTC")


def week_revenue(read, day: str) -> Decimal:
    return sum((line[4] * line[5] for shop in SHOPS for line in read(shop, day)), Decimal(0))


# --- the decimal comma ------------------------------------------------------------------------


def test_parse_price_reads_both_spellings():
    from include.bakery.prices import parse_price

    assert parse_price("2.80") == parse_price("2,80") == Decimal("2.80")
    assert parse_price(" 6,5 ") == Decimal("6.5")


def test_the_old_reader_refuses_the_comma_and_the_new_one_reads_it(bakery_data):
    from include.bakery import prices, tills

    with pytest.raises(InvalidOperation):
        tills.read_sales_lines("riverside", "2026-09-30")
    assert prices.read_sales_lines("riverside", "2026-09-30")  # the line with "2,80" is read
    assert sum(1 for line in prices.read_sales_lines("riverside", "2026-09-30") if line[0] == "RIV-20260930-0025") == 1


def test_the_new_reader_gives_the_old_readers_rows_on_every_other_day(bakery_data):
    from include.bakery import prices, tills

    for day in WEEK:
        if day == "2026-09-30":
            continue
        for shop in SHOPS:
            assert prices.read_sales_lines(shop, day) == tills.read_sales_lines(shop, day)


def test_riverside_on_the_30th_is_443_25_and_the_week_is_13_824_50(bakery_data):
    from include.bakery import prices

    riverside = sum((line[4] * line[5] for line in prices.read_sales_lines("riverside", "2026-09-30")), Decimal(0))
    assert riverside == Decimal("443.25")
    assert sum((week_revenue(prices.read_sales_lines, day) for day in WEEK), Decimal(0)) == Decimal("13824.50")


# --- the loader -------------------------------------------------------------------------------


def test_the_loader_is_a_daily_interval_dag_with_a_lock_around_the_work(tmp_path):
    dag = dag_of(LOADER, tmp_path)
    assert "ch18" in dag.tags
    assert type(dag.timetable).__name__ == "CronDataIntervalTimetable"
    assert {t.task_id: sorted(t.downstream_task_ids) for t in dag.tasks} == {
        "take_lock": ["create_tables", "release_lock"],
        "create_tables": ["load_lines"],
        "load_lines": ["build_daily"],
        "build_daily": ["release_lock"],
        "release_lock": [],
    }


def test_load_lines_retries_twice_with_a_backoff_of_2_0_and_a_timeout(tmp_path):
    load_lines = dag_of(LOADER, tmp_path).get_task("load_lines")
    assert load_lines.retries == 2  # three tries in all
    assert load_lines.retry_delay == timedelta(seconds=10)
    assert load_lines.retry_exponential_backoff == 2.0
    assert load_lines.max_retry_delay == timedelta(minutes=5)
    assert load_lines.execution_timeout == timedelta(minutes=2)
    assert [function.__name__ for function in load_lines.on_failure_callback] == ["tell_sam"]


def test_the_teardown_runs_after_a_failure_and_an_ordinary_task_does_not(tmp_path):
    dag = dag_of(LOADER, tmp_path)
    take, release, build = dag.get_task("take_lock"), dag.get_task("release_lock"), dag.get_task("build_daily")
    assert take.is_setup and not take.is_teardown
    assert release.is_teardown and not release.is_setup
    assert str(release.trigger_rule) == "TriggerRule.ALL_DONE_SETUP_SUCCESS"  # runs when work failed
    assert str(build.trigger_rule) == "TriggerRule.ALL_SUCCESS"  # becomes upstream_failed
    assert "take_lock" in release.upstream_task_ids


def test_the_loader_reads_with_tills_as_shipped_and_with_prices_once_fixed(tmp_path):
    load_lines = dag_of(LOADER, tmp_path).get_task("load_lines").python_callable
    reader = load_lines.__globals__["read_sales_lines"]
    assert reader.__module__ in ("include.bakery.tills", "include.bakery.prices")


def test_the_lock_is_taken_once_and_released_even_if_released_twice(tmp_path, monkeypatch, capsys):
    dag = dag_of(LOADER, tmp_path)
    take, release = dag.get_task("take_lock").python_callable, dag.get_task("release_lock").python_callable
    for function in (take, release):
        monkeypatch.setitem(function.__globals__, "LOCK_DIR", tmp_path / "locks")
    when = midnight_new_york("2026-09-30")
    capsys.readouterr()
    take(when)
    assert (tmp_path / "locks" / "2026-09-30.lock").exists()
    with pytest.raises(FileExistsError):  # a lock an earlier run left behind stops the next one
        take(when)
    release(when)
    release(when)  # nothing left to remove is not an error
    assert not (tmp_path / "locks" / "2026-09-30.lock").exists()
    assert capsys.readouterr().out.splitlines() == [
        "Took 2026-09-30.lock", "Released 2026-09-30.lock", "Released 2026-09-30.lock"]


def test_the_failure_callback_prints_one_line_for_the_task_log(tmp_path, capsys):
    tell_sam = dag_of(LOADER, tmp_path).get_task("load_lines").on_failure_callback[0]

    class Ti:
        task_id, run_id, try_number = "load_lines", "backfill__2026-10-01T04:00:00+00:00", 3

    capsys.readouterr()
    tell_sam({"ti": Ti(), "exception": ValueError("bad price")})
    assert capsys.readouterr().out == (
        "LOAD FAILED: load_lines in backfill__2026-10-01T04:00:00+00:00 after try 3: ValueError('bad price')\n")


def test_load_lines_loads_a_clean_day_and_the_comma_day_once_the_reader_is_fixed(tmp_path, bakery_data, monkeypatch, capsys):
    from include.bakery import prices, tills

    load_lines = dag_of(LOADER, tmp_path).get_task("load_lines").python_callable
    monkeypatch.setitem(load_lines.__globals__, "insert_sales_lines", lambda lines: len(lines))
    capsys.readouterr()
    monkeypatch.setitem(load_lines.__globals__, "read_sales_lines", tills.read_sales_lines)
    assert load_lines(midnight_new_york("2026-09-29")) == 74 + 109 + 57
    with pytest.raises(InvalidOperation):  # a retry would meet the same text again
        load_lines(midnight_new_york("2026-09-30"))
    monkeypatch.setitem(load_lines.__globals__, "read_sales_lines", prices.read_sales_lines)
    assert load_lines(midnight_new_york("2026-09-30")) == 73 + 137 + 64
    assert capsys.readouterr().out.splitlines() == [
        "Read 240 lines for 2026-09-29; 240 were new", "Read 274 lines for 2026-09-30; 274 were new"]


# --- the weekly report's Deadline Alert -------------------------------------------------------


def test_the_report_has_one_deadline_alert_that_calls_the_plugin(tmp_path):
    dag = dag_of(REPORT, tmp_path)
    assert "ch18" in dag.tags
    assert type(dag.timetable).__name__ == "NullTimetable"
    (alert,) = dag.deadline
    assert type(alert.reference).__name__ == "DagRunQueuedAtDeadline"
    assert alert.interval == timedelta(seconds=30)
    assert type(alert.callback).__name__ == "AsyncCallback"
    assert alert.callback.path == "ch18_alerts.report_is_late"
    assert dag.params.dump() == {"week_start": "2026-09-28", "extra_wait_seconds": 0}


def test_the_report_waits_the_extra_seconds_then_writes_the_week(tmp_path, monkeypatch, capsys):
    write_report = dag_of(REPORT, tmp_path).get_task("write_report").python_callable
    slept = []
    monkeypatch.setitem(write_report.__globals__, "time", type("T", (), {"sleep": staticmethod(slept.append)}))
    monkeypatch.setitem(
        write_report.__globals__, "write_weekly_report", lambda week: (Path("weekly_2026-09-28.csv"), Decimal("13824.50")))
    capsys.readouterr()
    write_report({"week_start": "2026-09-28", "extra_wait_seconds": 45})
    assert slept == [45]
    assert capsys.readouterr().out == "Week of 2026-09-28: 13,824.50 written to weekly_2026-09-28.csv\n"


def test_the_alert_callback_names_the_late_run(capsys):
    from ch18_alerts import report_is_late

    context = {
        "dag_run": {"dag_id": "ch18_report_deadline", "dag_run_id": "report_late"},
        "deadline": {"id": "x", "deadline_time": pendulum.datetime(2026, 10, 29, 14, 20, 52)},
    }
    asyncio.run(report_is_late(context=context))
    assert capsys.readouterr().out == (
        "REPORT LATE: ch18_report_deadline run report_late was due at 14:20:52 UTC and is not finished\n")


# --- X18.1: retries, the fix, the clear -------------------------------------------------------


def test_the_x181_starter_has_no_retries_and_the_old_reader(tmp_path):
    dag = dag_of(X181_STARTER, tmp_path)
    assert dag.dag_id == "ch18_my_load_with_retries"
    assert "ch18" in dag.tags
    load_lines = dag.get_task("load_lines")
    assert load_lines.retries == 0
    assert load_lines.python_callable.__globals__["read_sales_lines"].__module__ == "include.bakery.tills"
    assert all(f"TODO {n}" in X181_STARTER.read_text(encoding="utf-8") for n in (1, 2))


def test_the_x181_solution_retries_twice_and_reads_the_comma(tmp_path):
    load_lines = dag_of(X181_SOLUTION, tmp_path).get_task("load_lines")
    assert load_lines.retries == 2
    assert load_lines.retry_delay == timedelta(seconds=10)
    assert load_lines.retry_exponential_backoff == 2.0
    assert load_lines.execution_timeout == timedelta(minutes=2)
    assert load_lines.python_callable.__globals__["read_sales_lines"].__module__ == "include.bakery.prices"


# --- X18.3: a callback, a Deadline Alert and a teardown ---------------------------------------


def test_the_x183_starter_has_none_of_the_three_yet(tmp_path):
    dag = dag_of(X183_STARTER, tmp_path)
    assert dag.dag_id == "ch18_my_alerts"
    assert "ch18" in dag.tags
    assert not dag.deadline
    assert dag.get_task("load").on_failure_callback == []
    assert not dag.get_task("open_scratch").is_setup and not dag.get_task("remove_scratch").is_teardown
    assert all(f"TODO {n}" in X183_STARTER.read_text(encoding="utf-8") for n in (1, 2, 3))


def test_the_x183_solution_calls_back_alerts_late_and_cleans_up(tmp_path, monkeypatch, capsys):
    dag = dag_of(X183_SOLUTION, tmp_path)
    (alert,) = dag.deadline
    assert alert.interval == timedelta(seconds=30)
    assert alert.callback.path == "ch18_alerts.report_is_late"
    assert dag.get_task("open_scratch").is_setup
    assert dag.get_task("remove_scratch").is_teardown
    assert str(dag.get_task("remove_scratch").trigger_rule) == "TriggerRule.ALL_DONE_SETUP_SUCCESS"
    (tell_me,) = dag.get_task("load").on_failure_callback

    class Ti:
        task_id = "load"

    capsys.readouterr()
    tell_me({"ti": Ti()})
    assert capsys.readouterr().out == "MY LOAD FAILED: load\n"

    scratch = tmp_path / "scratch.txt"
    for task_id in ("open_scratch", "remove_scratch"):
        monkeypatch.setitem(dag.get_task(task_id).python_callable.__globals__, "SCRATCH", scratch)
    dag.get_task("open_scratch").python_callable()
    assert scratch.exists()
    dag.get_task("remove_scratch").python_callable()
    assert not scratch.exists()

    load = dag.get_task("load").python_callable
    monkeypatch.setitem(load.__globals__, "time", type("T", (), {"sleep": staticmethod(lambda seconds: None)}))
    with pytest.raises(ValueError, match="planned failure"):
        load()

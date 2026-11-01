"""Chapter 11: ch11_morning_count runs at 06:00 New York time, and X11.1 and X11.2.

The bakery data is made into a temporary folder and the helpers read from there. The DAG
files are loaded the way Airflow loads them (a DagBag) and the task's own function is
called with a logical date, so no Airflow stack has to be running. The schedule is checked
through what the DAG says about itself (its timetable's expression, zone and interval, and
its start_date, end_date and catchup) and through croniter, the library Airflow reads cron
strings with, which lists the 06:00 ticks between start_date and end_date.
"""

import re
import shutil
import subprocess
import sys
from datetime import UTC, datetime, timedelta
from pathlib import Path

import pendulum
import pytest
from airflow.models import DagBag
from croniter import croniter

ROOT = Path(__file__).resolve().parents[1]
DAG_FILE = ROOT / "dags" / "ch11_morning_count.py"
MAKE_DATA = ROOT / "scripts" / "make_data.py"
NEW_YORK = "America/New_York"

FORMS_STARTER = ROOT / "practice" / "ch11_my_schedules.py"
FORMS_SOLUTION = ROOT / "solutions" / "ch11_my_schedules.py"
COUNT_STARTER = ROOT / "practice" / "ch11_my_morning_count.py"
COUNT_SOLUTION = ROOT / "solutions" / "ch11_my_morning_count.py"

# The seven runs of the case: 06:00 New York is 10:00 UTC from 2026-09-08 to 2026-09-14.
CASE_RUNS = [datetime(2026, 9, day, 10, tzinfo=UTC) for day in range(8, 15)]
CASE_FILES = [f"3 till files for 2026-09-{day:02d}" for day in range(7, 14)]
# X11.2 uses the next week, so it does not repeat the case.
WEEK_RUNS = [datetime(2026, 9, day, 10, tzinfo=UTC) for day in range(15, 22)]
FORMS = {"preset": "CronTriggerTimetable", "cron": "CronTriggerTimetable", "delta": "DeltaTriggerTimetable"}


def at(logical_date: datetime) -> pendulum.DateTime:
    """A scheduled run's logical date as a task receives it: a pendulum DateTime in UTC."""
    return pendulum.instance(logical_date)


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


def load(path: Path, folder: Path, source: str | None = None) -> tuple[DagBag, str]:
    """Copy one DAG file (or the given source text) into a folder of its own and load that folder."""
    folder.mkdir(exist_ok=True)
    if source is None:
        shutil.copy(path, folder / path.name)
    else:
        (folder / path.name).write_text(source, encoding="utf-8")
    return DagBag(dag_folder=str(folder)), path.stem


def ticks(expression: str, zone: str, start: datetime, end: datetime) -> list[datetime]:
    """The times a cron expression ticks in `zone` from start to end, as UTC datetimes."""
    found = []
    cron = croniter(expression, (start - timedelta(seconds=1)).astimezone(pendulum.timezone(zone)))
    while (tick := cron.get_next(datetime)) <= end:
        found.append(tick.astimezone(UTC))
    return found


def test_the_dag_loads_and_follows_the_conventions(tmp_path):
    bag, dag_id = load(DAG_FILE, tmp_path / "dags")
    assert bag.import_errors == {}
    dag = bag.dags[dag_id]
    assert dag_id == "ch11_morning_count"
    assert "ch11" in dag.tags


def test_the_schedule_is_a_cron_trigger_timetable_at_0600_new_york_with_no_interval_width(tmp_path):
    bag, dag_id = load(DAG_FILE, tmp_path / "dags")
    timetable = bag.dags[dag_id].timetable
    assert type(timetable).__name__ == "CronTriggerTimetable"
    assert timetable.expression == "0 6 * * *"
    assert str(timetable.timezone) == NEW_YORK
    assert timetable.interval == timedelta(0)  # start equals end: the zero-width interval


def test_start_date_end_date_and_catchup_make_a_week_of_runs(tmp_path):
    bag, dag_id = load(DAG_FILE, tmp_path / "dags")
    dag = bag.dags[dag_id]
    assert dag.catchup is True
    assert dag.start_date == datetime(2026, 9, 8, 4, tzinfo=UTC)  # 00:00 New York
    assert dag.end_date == datetime(2026, 9, 15, 3, tzinfo=UTC)  # 23:00 New York on the 14th
    assert ticks(dag.timetable.expression, NEW_YORK, dag.start_date, dag.end_date) == CASE_RUNS


def test_06_00_new_york_is_10_00_utc_in_summer_and_11_00_in_winter():
    summer = pendulum.datetime(2026, 9, 9, 6, tz=NEW_YORK).in_timezone("UTC")
    winter = pendulum.datetime(2026, 11, 2, 6, tz=NEW_YORK).in_timezone("UTC")
    assert (summer.hour, winter.hour) == (10, 11)


@pytest.mark.parametrize(
    ("logical_date", "day"),
    [
        (datetime(2026, 9, 9, 10, tzinfo=UTC), "2026-09-08"),  # a scheduled run: 06:00 on the 9th
        (datetime(2026, 9, 9, 0, tzinfo=UTC), "2026-09-07"),  # `dags test ... 2026-09-09`: 20:00 on the 8th in New York
        (datetime(2026, 11, 2, 11, tzinfo=UTC), "2026-11-01"),  # 06:00 after the clocks went back
    ],
)
def test_day_before_counts_on_the_bakerys_clock(logical_date, day):
    from include.bakery.clock import day_before

    assert day_before(logical_date) == day


def test_each_scheduled_run_logs_its_dates_and_counts_the_three_till_files_of_the_day_before(
        tmp_path, bakery_data, capsys):
    bag, dag_id = load(DAG_FILE, tmp_path / "dags")
    count_files = bag.dags[dag_id].get_task("count_files").python_callable
    for logical_date, files_line in zip(CASE_RUNS, CASE_FILES, strict=True):
        moment = at(logical_date)
        capsys.readouterr()
        assert count_files(moment, moment, moment) == 3  # start = end = logical date
        assert capsys.readouterr().out.splitlines() == [
            f"logical_date:        {moment} (06:00 in {NEW_YORK})",
            f"data_interval_start: {moment}",
            f"data_interval_end:   {moment}",
            files_line,
        ]


def test_the_morning_after_old_mills_late_file_counts_two(tmp_path, bakery_data, capsys):
    bag, dag_id = load(DAG_FILE, tmp_path / "dags")
    count_files = bag.dags[dag_id].get_task("count_files").python_callable
    moment = at(datetime(2026, 9, 24, 10, tzinfo=UTC))  # 06:00 on the 24th counts the 23rd
    capsys.readouterr()
    assert count_files(moment, moment, moment) == 2
    assert capsys.readouterr().out.splitlines()[-1] == "2 till files for 2026-09-23"


# --- X11.1: one daily schedule, three ways ---------------------------------------------


def test_the_x111_starter_loads_with_no_schedule_yet(tmp_path):
    bag, dag_id = load(FORMS_STARTER, tmp_path / "dags")
    assert bag.import_errors == {}
    assert dag_id == "ch11_my_schedules"
    dag = bag.dags[dag_id]
    assert "ch11" in dag.tags
    assert type(dag.timetable).__name__ == "NullTimetable"


@pytest.mark.parametrize("form", FORMS)
def test_the_x111_solution_reads_as_the_timetable_each_form_becomes(tmp_path, form):
    source = FORMS_SOLUTION.read_text(encoding="utf-8")
    assert 'SCHEDULE = FORMS["preset"]' in source
    swapped = source.replace('FORMS["preset"]', f'FORMS["{form}"]')
    bag, dag_id = load(FORMS_SOLUTION, tmp_path / "dags", swapped)
    assert bag.import_errors == {}
    dag = bag.dags[dag_id]
    assert type(dag.timetable).__name__ == FORMS[form]
    assert dag.start_date == datetime(2026, 9, 8, 4, tzinfo=UTC)
    assert dag.end_date == datetime(2026, 9, 15, 3, tzinfo=UTC)
    if form == "delta":
        assert dag.timetable.delta == timedelta(days=1)
    else:
        assert dag.timetable.expression == "0 0 * * *"
        assert str(dag.timetable.timezone) == NEW_YORK  # a bare string takes the zone of start_date


def test_the_x111_task_prints_its_timetable_class(tmp_path, capsys):
    bag, dag_id = load(FORMS_SOLUTION, tmp_path / "dags")
    dag = bag.dags[dag_id]
    capsys.readouterr()
    dag.get_task("show_timetable").python_callable(dag)
    assert capsys.readouterr().out.strip() == "CronTriggerTimetable"


# --- X11.2: the next week, catchup off and on -------------------------------------------


def test_the_x112_starter_has_dates_to_fill_in_and_catchup_off(tmp_path):
    bag, dag_id = load(COUNT_STARTER, tmp_path / "dags")
    assert bag.import_errors == {}
    assert dag_id == "ch11_my_morning_count"
    dag = bag.dags[dag_id]
    assert "ch11" in dag.tags
    assert dag.catchup is False
    assert dag.start_date is None
    assert "TODO 1" in COUNT_STARTER.read_text(encoding="utf-8")


def test_the_x112_solution_fills_the_week_of_the_15th_with_catchup_on(tmp_path, bakery_data, capsys):
    bag, dag_id = load(COUNT_SOLUTION, tmp_path / "dags")
    assert bag.import_errors == {}
    dag = bag.dags[dag_id]
    assert dag.catchup is True
    assert dag.start_date == datetime(2026, 9, 15, 4, tzinfo=UTC)
    assert dag.end_date == datetime(2026, 9, 22, 3, tzinfo=UTC)
    assert ticks(dag.timetable.expression, NEW_YORK, dag.start_date, dag.end_date) == WEEK_RUNS
    count_files = dag.get_task("count_files").python_callable
    for logical_date in WEEK_RUNS:
        moment = at(logical_date)
        capsys.readouterr()
        assert count_files(moment, moment, moment) == 3
        assert re.fullmatch(r"3 till files for 2026-09-(1[4-9]|20)", capsys.readouterr().out.splitlines()[-1])

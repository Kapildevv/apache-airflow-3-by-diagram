"""Chapter 13: ch13_holiday_prep lists the dates three days before each holiday.

The bakery data is made into a temporary folder. The DAG file is loaded the way Airflow loads
it (a DagBag), so no Airflow stack has to be running. The main check reads holidays.csv with
the csv module and compares it with the DAG's EVENT_DATES: each event is 06:00 in New York,
three days before a holiday in the file, and every holiday has an event. The rest checks the
timetable (an EventsTimetable, in UTC 10:00 for 28 October and 11:00 after the clocks go back)
and the task, which is called with the dates of the run for 28 October. The last tests are
X13.1's: the starter has no dates yet, the solution matches the CSV, and the file the reader
puts in dags/ (skipped until it exists) is held to the same check.
"""

import csv
import shutil
import subprocess
import sys
from datetime import UTC, datetime
from pathlib import Path

import pendulum
import pytest
from airflow.models import DagBag

ROOT = Path(__file__).resolve().parents[1]
DAG_FILE = ROOT / "dags" / "ch13_holiday_prep.py"
MAKE_DATA = ROOT / "scripts" / "make_data.py"
STARTER = ROOT / "practice" / "ch13_my_holiday_prep.py"
SOLUTION = ROOT / "solutions" / "ch13_my_holiday_prep.py"
READERS = ROOT / "dags" / "ch13_my_holiday_prep.py"  # where X13.1 has the reader put the file
NEW_YORK = "America/New_York"

# 06:00 New York is 10:00 UTC until the clocks go back on 1 November 2026, 11:00 UTC after.
EVENTS_UTC = [
    datetime(2026, 10, 28, 10, tzinfo=UTC),
    datetime(2026, 11, 23, 11, tzinfo=UTC),
    datetime(2026, 12, 21, 11, tzinfo=UTC),
    datetime(2026, 12, 28, 11, tzinfo=UTC),
    datetime(2027, 2, 11, 11, tzinfo=UTC),
]


@pytest.fixture(scope="module")
def data(tmp_path_factory) -> Path:
    out = tmp_path_factory.mktemp("data")
    subprocess.run([sys.executable, str(MAKE_DATA), "--out", str(out)],
                   check=True, capture_output=True)
    return out


@pytest.fixture
def bakery_data(data, monkeypatch) -> Path:
    """Point the holiday helper at the temporary data."""
    monkeypatch.setattr("include.bakery.holidays.REFERENCE_DIR", data / "reference")
    return data / "reference"


def load(path: Path, folder: Path) -> tuple[DagBag, str]:
    """Copy one DAG file into a folder of its own and load that folder."""
    folder.mkdir(exist_ok=True)
    shutil.copy(path, folder / path.name)
    return DagBag(dag_folder=str(folder)), path.stem


def holiday_events(reference: Path) -> list[datetime]:
    """06:00 New York, three days before each holiday in holidays.csv, as UTC datetimes in date order."""
    with (reference / "holidays.csv").open(newline="", encoding="utf-8") as file:
        days = [row["holiday_date"] for row in csv.DictReader(file)]
    return sorted(
        pendulum.parse(day, tz=NEW_YORK).add(days=-3).set(hour=6).astimezone(UTC) for day in days
    )


def test_the_dag_loads_and_follows_the_conventions(tmp_path):
    bag, dag_id = load(DAG_FILE, tmp_path / "dags")
    assert bag.import_errors == {}
    dag = bag.dags[dag_id]
    assert dag_id == "ch13_holiday_prep"
    assert "ch13" in dag.tags


def test_the_schedule_is_an_events_timetable_of_five_aware_dates(tmp_path):
    bag, dag_id = load(DAG_FILE, tmp_path / "dags")
    timetable = bag.dags[dag_id].timetable
    assert type(timetable).__name__ == "EventsTimetable"
    assert len(timetable.event_dates) == 5
    assert all(d.utcoffset() is not None for d in timetable.event_dates)  # no naive datetimes
    assert [d.astimezone(UTC) for d in timetable.event_dates] == EVENTS_UTC


def test_each_event_is_0600_new_york_three_days_before_a_holiday_in_the_csv(tmp_path, bakery_data):
    bag, dag_id = load(DAG_FILE, tmp_path / "dags")
    events = bag.dags[dag_id].timetable.event_dates
    # every holiday has an event and every event belongs to a holiday: the same five dates
    assert [e.astimezone(UTC) for e in events] == holiday_events(bakery_data)
    assert len(events) == 5
    for event in events:
        local = pendulum.instance(event).in_timezone(NEW_YORK)
        assert (local.hour, local.minute) == (6, 0)


@pytest.mark.parametrize(
    ("logical_date", "line"),
    [
        (EVENTS_UTC[0], "Preparing prices for Halloween on 2026-10-31"),
        (EVENTS_UTC[1], "Preparing prices for Thanksgiving on 2026-11-26"),
        (EVENTS_UTC[4], "Preparing prices for Valentine's Day on 2027-02-14"),
        (datetime(2026, 10, 29, 10, tzinfo=UTC), "No holiday three days after this run."),
    ],
)
def test_the_task_logs_the_run_dates_and_names_the_holiday(
        tmp_path, bakery_data, capsys, logical_date, line):
    bag, dag_id = load(DAG_FILE, tmp_path / "dags")
    prepare_prices = bag.dags[dag_id].get_task("prepare_prices").python_callable
    moment = pendulum.instance(logical_date)  # a trigger-style run: both interval ends equal the event
    run = type("Run", (), {"run_after": moment})()
    capsys.readouterr()
    prepare_prices(run, moment, moment, moment)
    lines = capsys.readouterr().out.splitlines()
    assert lines[0] == f"logical_date:        {moment} ({moment.in_timezone(NEW_YORK):%H:%M} in {NEW_YORK})"
    assert lines[1:4] == [
        f"run_after:           {moment}",
        f"data_interval_start: {moment}",
        f"data_interval_end:   {moment}",
    ]
    assert lines[-1] == line


# --- X13.1: list the five event dates ----------------------------------------------------


def test_the_x131_starter_has_no_dates_yet(tmp_path):
    bag, dag_id = load(STARTER, tmp_path / "dags")
    assert bag.import_errors == {}
    assert dag_id == "ch13_my_holiday_prep"
    dag = bag.dags[dag_id]
    assert "ch13" in dag.tags
    assert type(dag.timetable).__name__ == "NullTimetable"
    assert "TODO 1" in STARTER.read_text(encoding="utf-8")


def test_the_x131_solution_lists_the_dates_of_the_csv(tmp_path, bakery_data):
    bag, dag_id = load(SOLUTION, tmp_path / "dags")
    assert bag.import_errors == {}
    timetable = bag.dags[dag_id].timetable
    assert type(timetable).__name__ == "EventsTimetable"
    assert [e.astimezone(UTC) for e in timetable.event_dates] == holiday_events(bakery_data) == EVENTS_UTC


@pytest.mark.skipif(not READERS.exists(), reason="X13.1: copy the starter into dags/ first")
def test_x131_your_dates_match_the_csv(tmp_path, bakery_data):
    bag, dag_id = load(READERS, tmp_path / "dags")
    assert bag.import_errors == {}
    timetable = bag.dags[dag_id].timetable
    assert type(timetable).__name__ == "EventsTimetable", "TODO 2: schedule=EventsTimetable(EVENT_DATES)"
    assert [e.astimezone(UTC) for e in timetable.event_dates] == holiday_events(bakery_data)

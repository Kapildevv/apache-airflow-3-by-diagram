"""Chapter 14: assets, the producer, its two consumers, and X14.2 and X14.3.

The DAG files are loaded the way Airflow loads them (a DagBag) and each task's own function is
called, so neither the stack nor the warehouse has to be running. The warehouse query behind
the weekly report is replaced by a sum over the temporary till files (the repeated lines of
15 September counted once), and the totals are the ones in the book: 13,522.05 for the week
of 2026-09-14 and 13,809.45 for the week of 2026-09-07. The checks cover what the chapter
says about each file: sales_daily is the producer's outlet and carries the week's first day
as extra, only a Sunday's run publishes, a run with no data interval stops at the guard,
the consumers' schedules are an asset condition (all of the assets, or any of them),
@asset names the DAG after the asset unless dag_id says otherwise, and the X14.2 and X14.3
starters and solutions do what their exercises say.
"""

import csv
import shutil
import subprocess
import sys
from collections import defaultdict
from datetime import UTC, datetime
from decimal import Decimal
from pathlib import Path
from types import SimpleNamespace

import pendulum
import pytest
from airflow.models import DagBag
from airflow.sdk import Asset
from airflow.sdk.exceptions import AirflowFailException

ROOT = Path(__file__).resolve().parents[1]
DAGS = ROOT / "dags"
MAKE_DATA = ROOT / "scripts" / "make_data.py"
NEW_YORK = "America/New_York"
SALES_DAILY = Asset("sales_daily")
BAKERY_PRICES = Asset("bakery_prices")
SHOPS = ["riverside", "market_street", "old_mill"]

WEEK_TOTALS = {  # verify/CHECK-VALUES.md, "Per week"
    "2026-09-07": {"riverside": "4041.50", "market_street": "6796.90", "old_mill": "2971.05", "total": "13809.45"},
    "2026-09-14": {"riverside": "4053.15", "market_street": "6488.45", "old_mill": "2980.45", "total": "13522.05"},
}


@pytest.fixture(scope="module")
def data(tmp_path_factory) -> Path:
    out = tmp_path_factory.mktemp("data")
    subprocess.run([sys.executable, str(MAKE_DATA), "--out", str(out)],
                   check=True, capture_output=True)
    return out


@pytest.fixture
def bakery_data(data, monkeypatch, tmp_path) -> Path:
    """Point the till-file helpers at the temporary data, and write each test's reports into its own folder."""
    monkeypatch.setattr("include.bakery.tills.INCOMING_DIR", data / "incoming")
    monkeypatch.setattr("include.bakery.reports.REPORTS_DIR", tmp_path / "reports")
    return data


@pytest.fixture
def warehouse(bakery_data, monkeypatch):
    """week_totals without Postgres: the same sums, made from the till files."""
    from include.bakery.tills import read_sales_lines

    def week_totals(week_start: str) -> list[tuple[str, int, Decimal]]:
        first = pendulum.parse(week_start)
        rows = []
        for shop in sorted(SHOPS):
            lines = {}
            for offset in range(7):
                for line in read_sales_lines(shop, first.add(days=offset).to_date_string()):
                    lines[line[0]] = line  # one line for each sale_id, as ON CONFLICT DO NOTHING keeps
            revenue = sum((line[4] * line[5] for line in lines.values()), Decimal(0))
            rows.append((shop, len(lines), revenue))
        return rows

    monkeypatch.setattr("include.bakery.reports.week_totals", week_totals)
    return bakery_data


def load(path: Path, folder: Path) -> tuple[DagBag, str]:
    """Copy one DAG file into a folder of its own and load that folder."""
    folder.mkdir(exist_ok=True)
    shutil.copy(path, folder / path.name)
    return DagBag(dag_folder=str(folder)), path.stem


def midnight_new_york(day: str) -> pendulum.DateTime:
    """A run's data_interval_start as a task receives it: midnight New York, in UTC."""
    return pendulum.parse(day, tz=NEW_YORK).in_timezone("UTC")


def events_for(*weeks: str) -> dict:
    """What triggering_asset_events holds for sales_daily: a list of events, newest first."""
    return defaultdict(list, {SALES_DAILY: [SimpleNamespace(extra={"week_start": week}) for week in weeks]})


class OutletEvents(dict):
    """outlet_events: asking for an asset gives an object whose extra the task can set (kept by asset name)."""

    def __getitem__(self, asset):
        return self.setdefault(asset.name, SimpleNamespace(extra={}))


# --- the producer ---------------------------------------------------------------------------


def test_the_producer_loads_and_follows_the_conventions(tmp_path):
    bag, dag_id = load(DAGS / "ch14_load_and_publish.py", tmp_path / "dags")
    assert bag.import_errors == {}
    dag = bag.dags[dag_id]
    assert "ch14" in dag.tags
    assert type(dag.timetable).__name__ == "CronDataIntervalTimetable"  # chapter 12's schedule
    assert dag.catchup is False
    assert {t.task_id: sorted(t.downstream_task_ids) for t in dag.tasks} == {
        "check_interval": ["create_tables"], "create_tables": ["load_lines"],
        "load_lines": ["build_daily"], "build_daily": ["is_week_end"],
        "is_week_end": ["publish_week"], "publish_week": [],
    }


def test_only_publish_week_has_the_asset_as_its_outlet(tmp_path):
    bag, dag_id = load(DAGS / "ch14_load_and_publish.py", tmp_path / "dags")
    outlets = {t.task_id: t.outlets for t in bag.dags[dag_id].tasks if t.outlets}
    assert list(outlets) == ["publish_week"]
    (outlet,) = outlets["publish_week"]
    assert (outlet.name, outlet.uri) == ("sales_daily", "sales_daily")  # Asset("x") sets both


def test_a_run_with_no_data_interval_stops_at_the_guard(tmp_path):
    bag, dag_id = load(DAGS / "ch14_load_and_publish.py", tmp_path / "dags")
    check_interval = bag.dags[dag_id].get_task("check_interval").python_callable
    with pytest.raises(AirflowFailException, match="no data interval, so there is no day to load"):
        check_interval()  # the parameter keeps its default, as it does when the run has no interval
    assert check_interval(midnight_new_york("2026-09-20")) is None


@pytest.mark.parametrize(
    ("day", "weekday", "publishes"),
    [("2026-09-14", "Monday", False), ("2026-09-17", "Thursday", False), ("2026-09-19", "Saturday", False),
     ("2026-09-20", "Sunday", True), ("2026-11-01", "Sunday", True)],  # the clocks go back on 1 November
)
def test_only_a_sundays_run_leads_to_publish_week(tmp_path, day, weekday, publishes):
    bag, dag_id = load(DAGS / "ch14_load_and_publish.py", tmp_path / "dags")
    is_week_end = bag.dags[dag_id].get_task("is_week_end").python_callable
    start = midnight_new_york(day)
    assert start.in_timezone(NEW_YORK).format("dddd") == weekday
    assert is_week_end(start) == ("publish_week" if publishes else None)


@pytest.mark.parametrize(("sunday", "week_start"), [("2026-09-20", "2026-09-14"), ("2026-09-13", "2026-09-07")])
def test_publish_week_puts_the_weeks_first_day_on_the_event(tmp_path, capsys, sunday, week_start):
    bag, dag_id = load(DAGS / "ch14_load_and_publish.py", tmp_path / "dags")
    publish_week = bag.dags[dag_id].get_task("publish_week").python_callable
    outlet_events = OutletEvents()
    capsys.readouterr()
    publish_week(midnight_new_york(sunday), outlet_events)
    assert outlet_events[SALES_DAILY].extra == {"week_start": week_start}
    assert capsys.readouterr().out.splitlines() == [f"Week of {week_start} is complete in sales_daily"]


def test_the_backfilled_week_has_seven_runs_and_one_publisher(tmp_path):
    from airflow.timetables.base import TimeRestriction
    from airflow.timetables.interval import CronDataIntervalTimetable

    bag, dag_id = load(DAGS / "ch14_load_and_publish.py", tmp_path / "dags")
    dag = bag.dags[dag_id]
    timetable = CronDataIntervalTimetable(dag.timetable.expression, dag.timetable.timezone)
    restriction = TimeRestriction(earliest=dag.start_date, latest=dag.end_date, catchup=True)
    previous, starts = None, []
    while len(starts) < 28 and (info := timetable.next_dagrun_info(
            last_automated_data_interval=previous, restriction=restriction)):
        starts.append(info.data_interval.start)
        previous = info.data_interval
    week = [s for s in starts if datetime(2026, 9, 14, tzinfo=UTC) <= s < datetime(2026, 9, 21, tzinfo=UTC)]
    assert len(week) == 7
    is_week_end = dag.get_task("is_week_end").python_callable
    assert [is_week_end(s) for s in week].count("publish_week") == 1  # one event for the week
    assert is_week_end(week[-1]) == "publish_week"  # and it is the last day, so Sunday loads last


# --- the consumers --------------------------------------------------------------------------


def condition_assets(dag) -> tuple[str, list[str]]:
    condition = dag.timetable.asset_condition
    return type(condition).__name__, sorted(a.name for a in condition.objects)


def test_a_list_of_assets_as_the_schedule_means_all_of_them(tmp_path):
    bag, dag_id = load(DAGS / "ch14_weekly_report.py", tmp_path / "dags")
    assert bag.import_errors == {}
    dag = bag.dags[dag_id]
    assert "ch14" in dag.tags
    assert type(dag.timetable).__name__ == "AssetTriggeredTimetable"
    assert condition_assets(dag) == ("AssetAll", ["sales_daily"])


def test_the_weekly_report_reads_the_week_from_the_event_and_totals_it(tmp_path, warehouse, capsys):
    bag, dag_id = load(DAGS / "ch14_weekly_report.py", tmp_path / "dags")
    write_report = bag.dags[dag_id].get_task("write_report").python_callable
    capsys.readouterr()
    write_report(events_for("2026-09-14"))
    assert capsys.readouterr().out.splitlines() == ["Week of 2026-09-14: 13,522.05 written to weekly_2026-09-14.csv"]
    rows = list(csv.DictReader((tmp_path / "reports" / "weekly_2026-09-14.csv").open(encoding="utf-8")))
    totals = {row["shop_id"]: row["revenue"] for row in rows}
    expected = WEEK_TOTALS["2026-09-14"]
    assert totals == {"market_street": expected["market_street"], "old_mill": expected["old_mill"],
                      "riverside": expected["riverside"], "total": expected["total"]}
    market = next(row for row in rows if row["shop_id"] == "market_street")
    assert market["lines"] == "980"  # 983 lines in the files; three were sent twice and count once


def test_two_events_in_one_run_give_two_reports(tmp_path, warehouse, capsys):
    bag, dag_id = load(DAGS / "ch14_weekly_report.py", tmp_path / "dags")
    capsys.readouterr()
    bag.dags[dag_id].get_task("write_report").python_callable(events_for("2026-09-07", "2026-09-14"))
    assert capsys.readouterr().out.splitlines() == [
        "Week of 2026-09-07: 13,809.45 written to weekly_2026-09-07.csv",
        "Week of 2026-09-14: 13,522.05 written to weekly_2026-09-14.csv",
    ]
    assert sorted(p.name for p in (tmp_path / "reports").iterdir()) == [
        "weekly_2026-09-07.csv", "weekly_2026-09-14.csv"]


def test_a_report_written_twice_is_the_same_file(tmp_path, warehouse):
    from include.bakery.reports import write_weekly_report

    first = write_weekly_report("2026-09-07")[0].read_bytes()
    assert write_weekly_report("2026-09-07")[0].read_bytes() == first
    assert first.decode().splitlines()[0] == "shop_id,lines,revenue"
    assert first.decode().splitlines()[-1].endswith(",13809.45")


def test_the_prices_asset_is_named_after_the_function_and_the_dag_after_the_file(tmp_path, capsys):
    bag, dag_id = load(DAGS / "ch14_update_prices.py", tmp_path / "dags")
    assert bag.import_errors == {}
    assert dag_id == "ch14_update_prices" and list(bag.dags) == [dag_id]  # dag_id= keeps the repository's rule
    dag = bag.dags[dag_id]
    assert "ch14" in dag.tags
    assert type(dag.timetable).__name__ == "NullTimetable"  # schedule=None
    (task,) = dag.tasks
    assert task.task_id == "bakery_prices"
    (outlet,) = task.outlets
    assert outlet.name == "bakery_prices"
    capsys.readouterr()
    outlet_events = OutletEvents()
    task.python_callable(outlet, outlet_events)  # @asset passes the asset itself as `self`
    assert outlet_events[outlet].extra == {"products": 10}
    assert capsys.readouterr().out.splitlines() == ["Read 10 prices for bakery_prices"]


def test_the_and_report_waits_for_both_assets_and_one_character_makes_it_either(tmp_path, warehouse, capsys):
    path = DAGS / "ch14_report_when_both.py"
    bag, dag_id = load(path, tmp_path / "dags")
    assert bag.import_errors == {}
    dag = bag.dags[dag_id]
    assert "ch14" in dag.tags
    assert condition_assets(dag) == ("AssetAll", ["bakery_prices", "sales_daily"])
    text = path.read_text(encoding="utf-8")
    assert text.count("SALES_DAILY & BAKERY_PRICES") == 2  # the schedule, and the docstring that names it
    either = tmp_path / "either"
    either.mkdir()
    (either / path.name).write_text(text.replace("SALES_DAILY & BAKERY_PRICES", "SALES_DAILY | BAKERY_PRICES"),
                                    encoding="utf-8")
    assert condition_assets(DagBag(dag_folder=str(either)).dags[dag_id]) == ("AssetAny", ["bakery_prices", "sales_daily"])
    report = dag.get_task("report").python_callable
    capsys.readouterr()
    report(defaultdict(list, {BAKERY_PRICES: [SimpleNamespace(extra={"products": 10})]}))  # a prices event alone
    assert capsys.readouterr().out.splitlines() == ["bakery_prices: 1 event(s)"]
    both = events_for("2026-09-14", "2026-09-07")  # newest first
    both[BAKERY_PRICES] = [SimpleNamespace(extra={"products": 10})]
    report(both)
    assert capsys.readouterr().out.splitlines() == [
        "bakery_prices: 1 event(s)",
        "sales_daily: 2 event(s)",
        "Week of 2026-09-14: 13,522.05 written to weekly_2026-09-14.csv",
        "Week of 2026-09-07: 13,809.45 written to weekly_2026-09-07.csv",
    ]


# --- X14.2: the guard and the event extra ---------------------------------------------------

X142_STARTER = ROOT / "practice" / "ch14_my_load_and_publish.py"
X142_SOLUTION = ROOT / "solutions" / "ch14_my_load_and_publish.py"


def test_the_x142_starter_has_no_guard_and_no_extra_yet(tmp_path):
    bag, dag_id = load(X142_STARTER, tmp_path / "dags")
    assert bag.import_errors == {}
    assert dag_id == "ch14_my_load_and_publish"
    dag = bag.dags[dag_id]
    assert "ch14" in dag.tags
    assert dag.get_task("check_interval").python_callable() is None  # nothing stops a run with no interval
    outlet_events = OutletEvents()
    dag.get_task("publish_week").python_callable(midnight_new_york("2026-09-20"), outlet_events)
    assert outlet_events[SALES_DAILY].extra == {}
    assert all(f"TODO {n}" in X142_STARTER.read_text(encoding="utf-8") for n in (1, 2))


def test_the_x142_solution_is_the_chapters_loader_under_its_own_name(tmp_path, capsys):
    bag, dag_id = load(X142_SOLUTION, tmp_path / "dags")
    assert bag.import_errors == {}
    assert dag_id == "ch14_my_load_and_publish"
    dag = bag.dags[dag_id]
    assert "ch14" in dag.tags
    original = DagBag(dag_folder=str(DAGS)).dags["ch14_load_and_publish"]
    assert {t.task_id: sorted(t.downstream_task_ids) for t in dag.tasks} == {
        t.task_id: sorted(t.downstream_task_ids) for t in original.tasks}
    with pytest.raises(AirflowFailException, match="no data interval"):
        dag.get_task("check_interval").python_callable()
    outlet_events = OutletEvents()
    capsys.readouterr()
    dag.get_task("publish_week").python_callable(midnight_new_york("2026-09-20"), outlet_events)
    assert outlet_events[SALES_DAILY].extra == {"week_start": "2026-09-14"}


# --- X14.3: wait for two assets, then for either ---------------------------------------------

X143_STARTER = ROOT / "practice" / "ch14_my_report_when_both.py"
X143_SOLUTION = ROOT / "solutions" / "ch14_my_report_when_both.py"


def test_the_x143_starter_has_no_schedule_and_writes_no_report_yet(tmp_path, warehouse, capsys):
    bag, dag_id = load(X143_STARTER, tmp_path / "dags")
    assert bag.import_errors == {}
    assert dag_id == "ch14_my_report_when_both"
    dag = bag.dags[dag_id]
    assert "ch14" in dag.tags
    assert type(dag.timetable).__name__ == "NullTimetable"
    capsys.readouterr()
    dag.get_task("report").python_callable(events_for("2026-09-07"))
    assert capsys.readouterr().out == "" and not (tmp_path / "reports").exists()
    assert all(f"TODO {n}" in X143_STARTER.read_text(encoding="utf-8") for n in (1, 2))


def test_the_x143_solution_waits_for_both_and_writes_week_one(tmp_path, warehouse, capsys):
    bag, dag_id = load(X143_SOLUTION, tmp_path / "dags")
    assert bag.import_errors == {}
    dag = bag.dags[dag_id]
    assert "ch14" in dag.tags
    assert condition_assets(dag) == ("AssetAll", ["bakery_prices", "sales_daily"])
    capsys.readouterr()
    both = events_for("2026-09-07")
    both[BAKERY_PRICES] = [SimpleNamespace(extra={"products": 10})]
    dag.get_task("report").python_callable(both)
    assert capsys.readouterr().out.splitlines() == ["Week of 2026-09-07: 13,809.45 written to weekly_2026-09-07.csv"]

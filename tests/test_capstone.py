"""Chapter 20: the capstone's DAGs, helpers and numbers, one block of tests for each milestone.

The DAG files in dags/capstone/ are loaded the way Airflow loads them (a DagBag) and each task's
own function is called, so most of these tests need neither the stack nor the warehouse: the
bakery data is made into a temporary folder and the helpers are pointed at it. The two smoke
tests at the end of each loader block use dag.test() and need `tasks up` (the metadata database,
the warehouse behind bakery_warehouse and the generated data/); both load a day that is already
right in a finished pipeline, and the load is idempotent, so they change nothing.

M1  capstone_load_daily: an interval timetable, a mapped load, the conflict clause, the comma parser
M2  the Sunday publish and capstone_weekly_report
M3  capstone_late_file waits for Old Mill's file, then loads the day and publishes the week again
M4  capstone_holiday_prices on chapter 13's event dates, with an ApprovalOperator
M5  retries on every task, a failure callback and the weekly report's Deadline Alert
X20.2, X20.3  the starters ask for their TODOs; the solutions show the symptoms and the per-shop breakdown
"""

import csv
import importlib.util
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
from airflow.dag_processing.dagbag import DagBag
from airflow.models.dagrun import DagRun
from airflow.providers.postgres.hooks.postgres import PostgresHook
from airflow.sdk import Asset
from airflow.sdk.exceptions import AirflowFailException, AirflowSkipException
from airflow.utils.session import create_session

from include.bakery.config import TIMEZONE, WAREHOUSE_CONN_ID

ROOT = Path(__file__).resolve().parents[1]
DAGS = ROOT / "dags" / "capstone"
MAKE_DATA = ROOT / "scripts" / "make_data.py"
SALES_DAILY = Asset("sales_daily")
SHOPS = ["riverside", "market_street", "old_mill"]
WEEK_TOTALS = {  # verify/CHECK-VALUES.md, "Per week"; the third is 13,623.85 until Old Mill's file is loaded
    "2026-09-07": Decimal("13809.45"),
    "2026-09-14": Decimal("13522.05"),
    "2026-09-21": Decimal("14004.55"),
    "2026-09-28": Decimal("13824.50"),
}


@pytest.fixture(scope="module")
def data(tmp_path_factory) -> Path:
    out = tmp_path_factory.mktemp("data")
    subprocess.run([sys.executable, str(MAKE_DATA), "--out", str(out)], check=True, capture_output=True)
    return out


@pytest.fixture
def bakery_data(data, monkeypatch) -> Path:
    """Point the till-file helpers at the temporary data."""
    monkeypatch.setattr("include.bakery.tills.INCOMING_DIR", data / "incoming")
    monkeypatch.setattr("include.bakery.prices.INCOMING_DIR", data / "incoming")
    monkeypatch.setattr("include.bakery.holidays.REFERENCE_DIR", data / "reference")
    return data


def load(name: str):
    """The DAG that dags/capstone/<name>.py defines, and the bag's import errors."""
    bag = DagBag(dag_folder=str(DAGS / f"{name}.py"))
    assert bag.import_errors == {}
    return bag.dags[name]


def day(text: str):
    """Midnight New York on a day: the moment its data interval starts."""
    return pendulum.parse(text, tz=TIMEZONE)


def forget(run) -> None:
    """Delete the run that dag.test() left in the metadata database (its id is the test's own)."""
    with create_session() as session:
        for left in session.query(DagRun).filter_by(dag_id=run.dag_id, run_id=run.run_id).all():
            session.delete(left)


def warehouse_first(sql: str, *parameters):
    return PostgresHook(postgres_conn_id=WAREHOUSE_CONN_ID).get_first(sql, parameters=parameters)


# --- M1: the daily loader ------------------------------------------------------------------------


def test_the_loader_is_a_mapped_load_on_an_interval_timetable():
    dag = load("capstone_load_daily")
    assert dag.dag_id == "capstone_load_daily" and "ch20" in dag.tags
    assert type(dag.timetable).__name__ == "CronDataIntervalTimetable"  # a day with width (chapter 12)
    assert dag.catchup is False
    assert dag.max_active_runs == 1
    assert getattr(dag.get_task("load_till_file"), "is_mapped", False)  # one instance for each file (chapter 10)
    assert (dag.get_task("load_till_file").retries or 0) > 0


def test_the_insert_skips_a_line_it_already_holds():
    from include.bakery.capstone import INSERT_LINE

    assert INSERT_LINE.strip().endswith("ON CONFLICT (sale_id) DO NOTHING")


def test_the_parser_reads_the_decimal_comma_of_30_september(bakery_data):
    from include.bakery.prices import read_sales_lines

    prices = {line[0]: line[5] for line in read_sales_lines("riverside", "2026-09-30")}
    assert prices["RIV-20260930-0025"] == Decimal("2.80")


def test_the_loader_follows_the_files_that_arrived(bakery_data):
    find_till_files = load("capstone_load_daily").get_task("find_till_files").python_callable
    assert len(find_till_files(day("2026-09-22"))) == 3
    late = find_till_files(day("2026-09-23"))  # Old Mill's file has not arrived
    assert [Path(path).stem for path in late] == ["market_street", "riverside"]
    with pytest.raises(AirflowFailException, match="No till files for 2026-10-05"):
        find_till_files(day("2026-10-05"))


def test_the_loader_loads_the_8th_of_september():
    # dag.test() infers the interval that ENDS at the logical date it is given, and it reuses a run that
    # already has that logical date. Midnight on the 9th is the logical date of the backfill's run for
    # the 9th itself, so the test asks for one second past it: the same interval, a run of its own.
    run = load("capstone_load_daily").test(logical_date=day("2026-09-09").add(seconds=1))
    try:
        assert pendulum.instance(run.data_interval_start).in_timezone(TIMEZONE).to_date_string() == "2026-09-08"
        assert run.state == "success"
        rows, revenue = warehouse_first(
            "SELECT count(*), sum(revenue) FROM sales_daily WHERE sale_date = %s", "2026-09-08")
        assert (rows, revenue) == (3, Decimal("1649.60"))
    finally:
        forget(run)


# --- M2: the Sunday publish and the weekly report ----------------------------------------------------


def events(*weeks: str):
    """What triggering_asset_events holds for a run started by these weeks' sales_daily events."""
    return {SALES_DAILY: [SimpleNamespace(extra={"week_start": week}) for week in weeks]}


PARAMS = {"week_start": "2026-09-28", "extra_wait_seconds": 0}  # the DAG's defaults


@pytest.fixture
def warehouse(bakery_data, monkeypatch):
    """week_revenue without Postgres: the same sums, made from the till files in `incoming/`.

    A line counts once for each sale_id (what ON CONFLICT DO NOTHING keeps), and a day with no
    file for a shop counts nothing, which is how the loader treats Old Mill's late file.
    """
    from include.bakery.prices import read_sales_lines

    def week_revenue(week_start: str, shops: list[str]) -> tuple[int, Decimal]:
        first = pendulum.parse(week_start)
        shop_days, revenue = 0, Decimal(0)
        for offset in range(7):
            for shop in shops:
                try:
                    lines = {line[0]: line for line in read_sales_lines(shop, first.add(days=offset).to_date_string())}
                except FileNotFoundError:
                    continue
                shop_days += 1
                revenue += sum((line[4] * line[5] for line in lines.values()), Decimal(0))
        return shop_days, revenue

    monkeypatch.setattr("include.bakery.capstone.week_revenue", week_revenue)
    monkeypatch.setattr(
        "airflow.sdk.Variable.get", classmethod(lambda cls, key, **kwargs: SHOPS))  # bakery_shops
    return bakery_data


def test_only_a_sunday_publishes_the_week():
    dag = load("capstone_load_daily")
    is_week_end = dag.get_task("is_week_end").python_callable
    assert is_week_end(day("2026-09-13")) == "publish_week"  # a Sunday
    assert is_week_end(day("2026-09-14")) is None  # a Monday
    publish_week = dag.get_task("publish_week")
    assert SALES_DAILY in publish_week.outlets
    outlet_events = defaultdict(lambda: SimpleNamespace(extra=None))
    publish_week.python_callable(day("2026-09-27"), outlet_events)
    assert outlet_events[SALES_DAILY].extra == {"week_start": "2026-09-21"}  # the Monday of that Sunday's week


def test_the_report_runs_on_the_asset_and_reads_its_settings_in_the_task():
    dag = load("capstone_weekly_report")
    assert "ch20" in dag.tags
    write_report = dag.get_task("write_report")
    assert write_report.op_kwargs["folder"] == "{{ var.value.report_dir }}"  # a template, not a call at the top
    source = (DAGS / "capstone_weekly_report.py").read_text(encoding="utf-8")
    assert source.count("Variable.get") == 1 and source.index("Variable.get") > source.index("def write_report")


def test_the_report_writes_each_weeks_total(warehouse, tmp_path, capsys):
    write_report = load("capstone_weekly_report").get_task("write_report").python_callable
    write_report(events("2026-09-07", "2026-09-14", "2026-09-28"), PARAMS, str(tmp_path))
    printed = capsys.readouterr().out
    assert f"Week of 2026-09-07: {WEEK_TOTALS['2026-09-07']:,.2f} from 21 shop-days written to weekly_sales_2026-09-07.csv" in printed
    assert "Week of 2026-09-14: 13,522.05 from 21 shop-days" in printed  # the repeated lines count once
    assert "Week of 2026-09-28: 13,824.50 from 21 shop-days" in printed  # the comma price is read
    assert (tmp_path / "weekly_sales_2026-09-07.csv").read_text(encoding="utf-8") == "week_start,revenue\n2026-09-07,13809.45\n"


def test_week_three_is_short_until_old_mills_file_arrives(warehouse, data, tmp_path, capsys):
    write_report = load("capstone_weekly_report").get_task("write_report").python_callable
    write_report(events("2026-09-21"), PARAMS, str(tmp_path))
    assert "Week of 2026-09-21: 13,623.85 from 20 shop-days" in capsys.readouterr().out
    arrived = data / "incoming" / "2026-09-23" / "old_mill.csv"
    shutil.copy(data / "late" / "2026-09-23" / "old_mill.csv", arrived)
    try:
        write_report(events("2026-09-21"), PARAMS, str(tmp_path))
    finally:
        arrived.unlink()  # the generated data is shared by the module's tests
    assert "Week of 2026-09-21: 14,004.55 from 21 shop-days" in capsys.readouterr().out
    assert (tmp_path / "weekly_sales_2026-09-21.csv").read_text(encoding="utf-8").endswith("2026-09-21,14004.55\n")


# --- M3: the late file ---------------------------------------------------------------------------


def test_the_late_file_dag_waits_without_a_worker_and_then_announces_the_week():
    dag = load("capstone_late_file")
    wait = dag.get_task("wait_for_old_mill")
    assert type(wait).__name__ == "FileSensor"
    assert wait.deferrable is True  # the triggerer waits (chapter 17)
    assert wait.fs_conn_id == "fs_default"
    assert wait.filepath == "incoming/{{ ds }}/old_mill.csv"
    assert 0 < wait.timeout <= 24 * 60 * 60  # a wait that ends
    assert dag.get_task("load_old_mill").upstream_task_ids == {"wait_for_old_mill"}
    publish = dag.get_task("publish_week_again")
    assert SALES_DAILY in publish.outlets
    outlet_events = defaultdict(lambda: SimpleNamespace(extra=None))
    publish.python_callable("2026-09-23", outlet_events)
    assert outlet_events[SALES_DAILY].extra == {"week_start": "2026-09-21"}  # the 23rd belongs to this week


# --- M4: holiday prices -----------------------------------------------------------------------------


def holiday_events(reference: Path) -> list[datetime]:
    """06:00 New York, three days before each holiday in holidays.csv, as UTC datetimes in date order."""
    with (reference / "holidays.csv").open(newline="", encoding="utf-8") as file:
        days = [row["holiday_date"] for row in csv.DictReader(file)]
    return sorted(pendulum.parse(d, tz=TIMEZONE).add(days=-3).set(hour=6).astimezone(UTC) for d in days)


def test_the_approval_runs_on_chapter_13s_event_dates(bakery_data):
    timetable = load("capstone_holiday_prices").timetable
    assert type(timetable).__name__ == "EventsTimetable"
    assert [d.astimezone(UTC) for d in timetable.event_dates] == holiday_events(bakery_data / "reference")
    assert len(timetable.event_dates) == 5


def test_the_request_lists_the_holidays_changes_and_a_date_without_one_skips(bakery_data):
    list_changes = load("capstone_holiday_prices").get_task("list_changes").python_callable
    halloween = pendulum.datetime(2026, 10, 28, 10, tz="UTC")  # the first event, 06:00 in New York
    assert list_changes(halloween) == (
        "**Halloween, 2026-10-31**\n\n"
        "- P01 Sourdough loaf: 6.50 → 7.15\n"
        "- P06 Cinnamon bun: 3.75 → 4.35\n"
        "- P08 Carrot cake slice: 4.50 → 5.40"
    )
    with pytest.raises(AirflowSkipException):
        list_changes(pendulum.datetime(2026, 10, 29, 10, tz="UTC"))


def test_no_answer_means_reject_so_a_forgotten_request_changes_no_price():
    approve = load("capstone_holiday_prices").get_task("approve_prices")
    assert type(approve).__name__ == "ApprovalOperator"
    assert approve.defaults == ["Reject"]
    assert approve.response_timeout is not None


# --- M5: retries on every task, a failure callback, a Deadline Alert ------------------------------------

CAPSTONE_DAGS = ["capstone_load_daily", "capstone_weekly_report", "capstone_late_file", "capstone_holiday_prices"]


@pytest.mark.parametrize("name", CAPSTONE_DAGS)
def test_every_task_retries_and_tells_sam_when_the_last_try_fails(name):
    from include.bakery.capstone import tell_sam

    for task in load(name).tasks:
        assert (task.retries or 0) > 0, f"{name}.{task.task_id} has no retries"
        callbacks = task.on_failure_callback
        assert tell_sam in (callbacks if isinstance(callbacks, list) else [callbacks]), (
            f"{name}.{task.task_id} has no failure callback")


def test_the_loader_backs_off_and_bounds_every_try():
    for task in load("capstone_load_daily").tasks:
        assert task.retry_exponential_backoff, task.task_id
        assert task.execution_timeout is not None, task.task_id


def test_the_callback_names_the_task_and_the_mapped_file(capsys):
    from include.bakery.capstone import tell_sam

    ti = SimpleNamespace(dag_id="capstone_load_daily", task_id="load_till_file", map_index=2,
                         run_id="backfill__2026-10-01T04:00:00+00:00", try_number=3)
    tell_sam({"ti": ti, "exception": ValueError("2,80")})
    assert capsys.readouterr().out == (
        "CAPSTONE FAILED: capstone_load_daily load_till_file[2] in backfill__2026-10-01T04:00:00+00:00 "
        "after try 3: ValueError('2,80')\n")


def test_the_weekly_report_carries_a_deadline_alert():
    deadline = load("capstone_weekly_report").deadline
    alert = deadline[0] if isinstance(deadline, list) else deadline
    assert type(alert).__name__ == "DeadlineAlert"
    assert alert.interval.total_seconds() == 30
    assert type(alert.callback).__name__ == "AsyncCallback"
    assert alert.callback.path.endswith("report_is_late")


def test_a_report_started_by_hand_writes_the_week_in_its_param(warehouse, tmp_path, capsys):
    write_report = load("capstone_weekly_report").get_task("write_report").python_callable
    write_report({}, PARAMS, str(tmp_path))
    assert "Week of 2026-09-28: 13,824.50 from 21 shop-days" in capsys.readouterr().out


# --- X20.2 and X20.3: the starters ask for their TODOs, the solutions do what the exercises say --------

X202_STARTER = ROOT / "practice" / "ch20_my_defences.py"
X202_SOLUTION = ROOT / "solutions" / "ch20_my_defences.py"
X203_STARTER = ROOT / "practice" / "ch20_my_breakdown.py"
X203_SOLUTION = ROOT / "solutions" / "ch20_my_breakdown.py"


def load_module(path: Path):
    """Import a file that is not on the import path, the way pytest would import it from tests/."""
    spec = importlib.util.spec_from_file_location(path.stem, path)
    module = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(module)
    return module


def test_the_x202_solution_shows_each_defences_symptom():
    solution = load_module(X202_SOLUTION)
    solution.test_without_the_conflict_clause_the_repeated_lines_stop_the_load()
    solution.test_without_the_comma_parser_the_price_of_30_september_stops_the_load()
    solution.test_without_the_wait_a_load_before_the_file_arrives_fails()
    left = warehouse_first("SELECT to_regclass('scratch_lines')")[0]
    assert left is None  # the scratch table is dropped again


def test_the_x202_starter_asks_for_the_three_todos():
    starter = load_module(X202_STARTER)
    for test, todo in (
        (starter.test_without_the_conflict_clause_the_repeated_lines_stop_the_load, "TODO 1"),
        (starter.test_without_the_comma_parser_the_price_of_30_september_stops_the_load, "TODO 2"),
        (starter.test_without_the_wait_a_load_before_the_file_arrives_fails, "TODO 3"),
    ):
        with pytest.raises(NotImplementedError, match=todo):
            test()


def test_the_x203_solution_writes_the_total_and_the_breakdown(bakery_data, data, tmp_path, monkeypatch):
    from include.bakery.prices import read_sales_lines

    def get_records(self, sql, parameters=None):
        """The solution's query without Postgres: each shop's revenue from the till files, in name order."""
        week_start, _, shops = parameters
        first = pendulum.parse(week_start)
        rows = []
        for shop in sorted(shops):
            revenue = Decimal(0)
            for offset in range(7):
                lines = {line[0]: line for line in read_sales_lines(shop, first.add(days=offset).to_date_string())}
                revenue += sum((line[4] * line[5] for line in lines.values()), Decimal(0))
            rows.append((shop, revenue))
        return rows

    monkeypatch.setattr(PostgresHook, "get_records", get_records)
    arrived = data / "incoming" / "2026-09-23" / "old_mill.csv"
    shutil.copy(data / "late" / "2026-09-23" / "old_mill.csv", arrived)  # the finished capstone's state
    try:
        path = load_module(X203_SOLUTION).write_week_report("2026-09-21", SHOPS, tmp_path)
    finally:
        arrived.unlink()
    assert path.read_text(encoding="utf-8").splitlines() == [
        "week_start,revenue",
        "2026-09-21,14004.55",
        "",
        "shop_id,revenue",
        "riverside,4177.10",
        "market_street,7032.85",
        "old_mill,2794.60",
    ]


def test_the_x203_starter_asks_for_the_three_todos(tmp_path):
    starter = load_module(X203_STARTER)
    for call, todo in (
        (lambda: starter.week_by_shop("2026-09-21", SHOPS), "TODO 1"),
        (lambda: starter.write_week_report("2026-09-21", SHOPS, tmp_path), "TODO 2"),
        (starter.test_the_week_of_21_september_by_shop, "TODO 3"),
    ):
        with pytest.raises(NotImplementedError, match=todo):
            call()

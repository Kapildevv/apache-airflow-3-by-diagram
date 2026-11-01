"""Chapter 12: ch12_load_sales_daily loads one New York day per run, and X12.2.

The bakery data is made into a temporary folder and the helpers read from there. The DAG
files are loaded the way Airflow loads them (a DagBag) and the load task's own function is
called, so neither the stack nor the warehouse has to be running (the insert helper is
replaced). The schedule is checked through what the DAG says about itself and through the
timetable Airflow's scheduler builds from it (airflow.timetables.interval), which gives each
run's logical date, data interval and run_after. The SQL is rendered with the DAG's own
template environment, and run twice in SQLite on real till lines to show that the second run
leaves the same rows (delete-then-insert).
"""

import shutil
import sqlite3
import subprocess
import sys
from datetime import UTC, datetime, timedelta
from pathlib import Path

import pendulum
import pytest
from airflow.models import DagBag
from airflow.timetables.base import TimeRestriction
from airflow.timetables.interval import CronDataIntervalTimetable as SchedulerTimetable

ROOT = Path(__file__).resolve().parents[1]
DAG_FILE = ROOT / "dags" / "ch12_load_sales_daily.py"
SQL_FILE = ROOT / "include" / "sql" / "load_sales_daily.sql"
MAKE_DATA = ROOT / "scripts" / "make_data.py"
STARTER = ROOT / "practice" / "ch12_my_load_sales_daily.py"
SOLUTION = ROOT / "solutions" / "ch12_my_load_sales_daily.py"
NEW_YORK = "America/New_York"
SHOPS = ["riverside", "market_street", "old_mill"]


def midnight_new_york(day: str) -> pendulum.DateTime:
    """A run's data_interval_start as a task receives it: midnight New York, in UTC."""
    return pendulum.parse(day, tz=NEW_YORK).in_timezone("UTC")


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


def scheduler_timetable(dag) -> SchedulerTimetable:
    """The timetable the scheduler builds from the DAG's schedule."""
    return SchedulerTimetable(dag.timetable.expression, dag.timetable.timezone)


def runs(dag, count: int, earliest: datetime | None = None) -> list:
    """The first `count` runs the DAG's timetable would make, as the scheduler computes them."""
    timetable = scheduler_timetable(dag)
    restriction = TimeRestriction(earliest=earliest or dag.start_date, latest=dag.end_date, catchup=True)
    found, previous = [], None
    while len(found) < count and (info := timetable.next_dagrun_info(
            last_automated_data_interval=previous, restriction=restriction)):
        found.append(info)
        previous = info.data_interval
    return found


def test_the_dag_loads_and_follows_the_conventions(tmp_path):
    bag, dag_id = load(DAG_FILE, tmp_path / "dags")
    assert bag.import_errors == {}
    dag = bag.dags[dag_id]
    assert dag_id == "ch12_load_sales_daily"
    assert "ch12" in dag.tags
    assert dag.template_searchpath == ["/opt/airflow/include/sql"]
    assert dag.catchup is False


def test_each_run_is_one_new_york_day_made_after_the_day_ends(tmp_path):
    bag, dag_id = load(DAG_FILE, tmp_path / "dags")
    dag = bag.dags[dag_id]
    assert type(dag.timetable).__name__ == "CronDataIntervalTimetable"
    assert dag.timetable.expression == "0 0 * * *"
    assert str(dag.timetable.timezone) == NEW_YORK
    first, second = runs(dag, 2)
    # the run for 2026-09-07's interval: it starts after midnight on the 8th (New York)
    assert first.logical_date == datetime(2026, 9, 7, 4, tzinfo=UTC)
    assert first.data_interval.start == first.logical_date
    assert first.data_interval.end == datetime(2026, 9, 8, 4, tzinfo=UTC)
    assert first.run_after == first.data_interval.end
    assert second.logical_date == first.data_interval.end  # intervals follow each other


def test_the_schedule_stops_with_the_data(tmp_path):
    bag, dag_id = load(DAG_FILE, tmp_path / "dags")
    dag = bag.dags[dag_id]
    assert dag.end_date == datetime(2026, 10, 5, 3, tzinfo=UTC)  # 23:00 New York on 4 October
    found = runs(dag, 100)
    assert len(found) == 28  # 2026-09-07 to 2026-10-04: the till files there are
    assert found[-1].data_interval.start == datetime(2026, 10, 4, 4, tzinfo=UTC)


def test_the_day_follows_the_wall_clock_when_the_clocks_change(tmp_path):
    bag, dag_id = load(DAG_FILE, tmp_path / "dags")
    dag = bag.dags[dag_id]
    clocks_back = pendulum.datetime(2026, 11, 1, tz=NEW_YORK)
    info = scheduler_timetable(dag).next_dagrun_info(
        last_automated_data_interval=None,
        restriction=TimeRestriction(earliest=clocks_back, latest=None, catchup=True))
    assert info.data_interval.start == datetime(2026, 11, 1, 4, tzinfo=UTC)
    assert info.data_interval.end == datetime(2026, 11, 2, 5, tzinfo=UTC)  # 25 hours later


def test_the_sql_is_a_template_and_renders_the_day_of_the_interval(tmp_path):
    bag, dag_id = load(DAG_FILE, tmp_path / "dags")
    dag = bag.dags[dag_id]
    task = dag.get_task("build_daily")
    assert task.sql == SQL_FILE.read_text(encoding="utf-8")  # template_searchpath found the file
    assert task.conn_id == "bakery_warehouse"
    assert task.sql.count("{{ data_interval_start | ds }}") == 2
    assert task.sql.count("{{ data_interval_end | ds }}") == 1
    start = midnight_new_york("2026-09-10")
    rendered = dag.get_template_env().from_string(task.sql).render(
        data_interval_start=start, data_interval_end=start + timedelta(days=1))
    assert "WHERE sale_date = '2026-09-10';" in rendered
    assert "WHERE sold_at >= '2026-09-10'" in rendered
    assert "AND sold_at <  '2026-09-11'" in rendered
    assert "{{" not in rendered


def test_the_dag_has_three_tasks_in_a_line(tmp_path):
    bag, dag_id = load(DAG_FILE, tmp_path / "dags")
    dag = bag.dags[dag_id]
    assert {t.task_id: sorted(t.downstream_task_ids) for t in dag.tasks} == {
        "create_tables": ["load_lines"], "load_lines": ["build_daily"], "build_daily": []}


@pytest.mark.parametrize(
    ("day", "lines"),
    [("2026-09-08", 254), ("2026-09-15", 259)],  # 259 lines: Market Street's three repeats are in the file
)
def test_load_lines_reads_the_day_the_interval_starts_on(tmp_path, bakery_data, monkeypatch, capsys, day, lines):
    taken = []
    monkeypatch.setattr("include.bakery.warehouse.insert_sales_lines",
                        lambda rows: taken.append(rows) or len({row[0] for row in rows}))
    bag, dag_id = load(DAG_FILE, tmp_path / "dags")  # loaded after the patch
    load_lines = bag.dags[dag_id].get_task("load_lines").python_callable
    capsys.readouterr()  # drop the DagBag's own log line
    start = midnight_new_york(day)
    new = load_lines(start, start + timedelta(days=1))
    assert len(taken[0]) == lines
    assert new == len({row[0] for row in taken[0]})
    assert capsys.readouterr().out.splitlines() == [
        f"data interval {start} to {start + timedelta(days=1)}",
        f"Read {lines} lines for {day}; {new} were new",
    ]


@pytest.mark.parametrize(
    ("day", "hour"),
    [("2026-10-31", 4), ("2026-11-01", 4), ("2026-11-02", 5)],  # the clocks go back on 1 November
)
def test_the_day_is_read_on_the_bakerys_clock_in_winter_too(tmp_path, monkeypatch, capsys, day, hour):
    asked = []
    monkeypatch.setattr("include.bakery.tills.read_sales_lines", lambda shop, day: asked.append(day) or [])
    monkeypatch.setattr("include.bakery.warehouse.insert_sales_lines", lambda rows: 0)
    bag, dag_id = load(DAG_FILE, tmp_path / "dags")  # loaded after the patches
    start = midnight_new_york(day)
    assert start.hour == hour
    capsys.readouterr()
    bag.dags[dag_id].get_task("load_lines").python_callable(start, start + timedelta(days=1))
    assert asked == [day] * 3
    assert capsys.readouterr().out.splitlines()[-1] == f"Read 0 lines for {day}; 0 were new"


# --- the delete-then-insert statements, run twice in SQLite on real till lines ------------


def run_day(connection, day: str, rendered_sql: str, lines: list) -> None:
    connection.executemany(
        "INSERT OR IGNORE INTO sales_lines VALUES (?, ?, ?, ?, ?, ?)",
        [(a, b.isoformat(), c, d, e, str(f)) for a, b, c, d, e, f in lines])
    connection.executescript(rendered_sql)


def test_the_sql_gives_the_same_rows_when_it_runs_again(tmp_path, bakery_data):
    from include.bakery.tills import read_sales_lines

    bag, dag_id = load(DAG_FILE, tmp_path / "dags")
    dag = bag.dags[dag_id]
    template = dag.get_template_env().from_string(dag.get_task("build_daily").sql)
    connection = sqlite3.connect(":memory:")
    connection.execute("CREATE TABLE sales_lines (sale_id TEXT PRIMARY KEY, sold_at TEXT, shop_id TEXT,"
                       " product_id TEXT, quantity INTEGER, unit_price NUMERIC)")
    connection.execute("CREATE TABLE sales_daily (sale_date TEXT, shop_id TEXT, lines INTEGER, revenue NUMERIC,"
                       " PRIMARY KEY (sale_date, shop_id))")
    for first_run, day in enumerate(["2026-09-14", "2026-09-15"]):
        start = midnight_new_york(day)
        sql = template.render(data_interval_start=start, data_interval_end=start + timedelta(days=1))
        lines = [line for shop in SHOPS for line in read_sales_lines(shop, day)]
        for _ in range(2):  # the second pass is a re-run
            run_day(connection, day, sql, lines)
    rows = connection.execute("SELECT sale_date, shop_id, lines, revenue FROM sales_daily ORDER BY 1, 2").fetchall()
    assert len(rows) == 6  # three shops, two days, however often each day ran
    revenue = {(date, shop): round(value, 2) for date, shop, _, value in rows}
    assert revenue[("2026-09-15", "market_street")] == 886.25  # the repeats counted once
    assert round(sum(revenue.values()), 2) == 3272.40  # 1,617.45 + 1,654.95
    stored = dict(connection.execute("SELECT shop_id, count(*) FROM sales_lines WHERE sold_at >= '2026-09-15' "
                                     "AND sold_at < '2026-09-16' GROUP BY shop_id"))
    assert stored["market_street"] == 130  # 133 lines in the file, three sent twice


# --- X12.2: write the interval loader ---------------------------------------------------


def test_the_x122_starter_loads_with_no_schedule_and_a_hard_coded_day(tmp_path):
    bag, dag_id = load(STARTER, tmp_path / "dags")
    assert bag.import_errors == {}
    assert dag_id == "ch12_my_load_sales_daily"
    dag = bag.dags[dag_id]
    assert "ch12" in dag.tags
    assert type(dag.timetable).__name__ == "NullTimetable"
    assert [t.task_id for t in dag.tasks] == ["create_tables", "load_lines"]
    text = STARTER.read_text(encoding="utf-8")
    assert all(f"TODO {n}" in text for n in (1, 2, 3))


def test_the_x122_solution_is_the_chapters_loader_under_its_own_name(tmp_path, bakery_data, monkeypatch, capsys):
    monkeypatch.setattr("include.bakery.warehouse.insert_sales_lines",
                        lambda rows: len({row[0] for row in rows}))
    bag, dag_id = load(SOLUTION, tmp_path / "dags")
    assert bag.import_errors == {}
    dag = bag.dags[dag_id]
    assert dag_id == "ch12_my_load_sales_daily" and "ch12" in dag.tags
    assert type(dag.timetable).__name__ == "CronDataIntervalTimetable"
    assert dag.timetable.expression == "0 0 * * *"
    assert str(dag.timetable.timezone) == NEW_YORK
    assert dag.get_task("build_daily").sql == SQL_FILE.read_text(encoding="utf-8")
    assert {t.task_id: sorted(t.downstream_task_ids) for t in dag.tasks} == {
        "create_tables": ["load_lines"], "load_lines": ["build_daily"], "build_daily": []}
    # the week of X12.2: seven runs, one for each day from 2026-09-14
    week = [info for info in runs(dag, 100) if datetime(2026, 9, 14, tzinfo=UTC) <= info.logical_date
            < datetime(2026, 9, 21, tzinfo=UTC)]
    assert [info.logical_date.day for info in week] == list(range(14, 21))
    capsys.readouterr()
    start = midnight_new_york("2026-09-15")
    dag.get_task("load_lines").python_callable(start, start + timedelta(days=1))
    assert capsys.readouterr().out.splitlines()[-1] == "Read 259 lines for 2026-09-15; 256 were new"

"""Chapter 16: the report that reads Variables and its own connection, and X16.1 and X16.2.

The DAG files are loaded the way Airflow loads them (a DagBag) and each task's own function is
called, so neither the stack nor the warehouse has to be running. Variable.get is replaced by a
dictionary and the warehouse query by a sum over the temporary till files (the repeated lines of
15 September counted once). The checks cover what the chapter says: the shop list and the report
folder come from Variables and the folder is a template, nothing in a DAG file asks for a
Variable at the top level, the report reads through the connection id bakery_report, no DAG file
holds a password or a connection URI, the helper writes the chapter 14 file for all three shops
(13,522.05 for the week of 2026-09-14) and a smaller one for two, and the X16.1 and X16.2
starters and solutions do what their exercises say.
"""

import ast
import csv
import re
import shutil
import subprocess
import sys
from decimal import Decimal
from pathlib import Path

import pendulum
import pytest
from airflow.models import DagBag

ROOT = Path(__file__).resolve().parents[1]
DAGS = ROOT / "dags"
MAKE_DATA = ROOT / "scripts" / "make_data.py"
NEW_YORK = "America/New_York"
SHOPS = ["riverside", "market_street", "old_mill"]
FILES = {
    "settings": DAGS / "ch16_report_settings.py",
    "x161_starter": ROOT / "practice" / "ch16_my_report_settings.py",
    "x161_solution": ROOT / "solutions" / "ch16_my_report_settings.py",
    "x162_starter": ROOT / "practice" / "ch16_my_connection_check.py",
    "x162_solution": ROOT / "solutions" / "ch16_my_connection_check.py",
}


@pytest.fixture(scope="module")
def data(tmp_path_factory) -> Path:
    out = tmp_path_factory.mktemp("data")
    subprocess.run([sys.executable, str(MAKE_DATA), "--out", str(out)], check=True, capture_output=True)
    return out


class FakeHook:
    """PostgresHook without Postgres: the same sums, made from the till files, for the listed shops."""

    calls: list[str] = []
    incoming: Path

    def __init__(self, postgres_conn_id: str):
        FakeHook.calls.append(postgres_conn_id)

    def get_records(self, sql: str, parameters: tuple):
        from include.bakery.tills import read_sales_lines

        week_start, _, shops = parameters
        first = pendulum.parse(week_start)
        rows = []
        for shop in sorted(shops):
            lines = {}
            for offset in range(7):
                for line in read_sales_lines(shop, first.add(days=offset).to_date_string()):
                    lines[line[0]] = line  # one line for each sale_id, as ON CONFLICT DO NOTHING keeps
            revenue = sum((line[4] * line[5] for line in lines.values()), Decimal(0))
            rows.append((shop, len(lines), revenue))
        return rows


@pytest.fixture
def warehouse(data, monkeypatch):
    monkeypatch.setattr("include.bakery.tills.INCOMING_DIR", data / "incoming")
    monkeypatch.setattr("include.bakery.reports.PostgresHook", FakeHook)
    FakeHook.calls = []
    return data


def load(path: Path, folder: Path) -> tuple[DagBag, str]:
    """Copy one DAG file into a folder of its own and load that folder."""
    folder.mkdir(exist_ok=True)
    shutil.copy(path, folder / path.name)
    return DagBag(dag_folder=str(folder)), path.stem


def midnight_new_york(day: str) -> pendulum.DateTime:
    """A run's logical date as a task receives it: midnight New York, in UTC."""
    return pendulum.parse(day, tz=NEW_YORK).in_timezone("UTC")


def fake_variables(monkeypatch, task, **values):
    """Make Variable.get inside `task` read from a dictionary (JSON values are already lists)."""
    asked = []

    def get(key, deserialize_json=False, default=...):
        asked.append((key, deserialize_json))
        return values[key]

    monkeypatch.setattr(task.__globals__["Variable"], "get", get)
    return asked


def read_rows(path: Path) -> list[list[str]]:
    with path.open(newline="", encoding="utf-8") as file:
        return list(csv.reader(file))


# --- the helper -----------------------------------------------------------------------------


def test_the_helper_writes_the_chapter_14_file_for_all_three_shops(warehouse, tmp_path):
    from include.bakery.reports import write_weekly_report_for

    path, total = write_weekly_report_for("2026-09-14", SHOPS, tmp_path / "reports", "bakery_report")
    assert path == tmp_path / "reports" / "weekly_2026-09-14.csv"
    assert total == Decimal("13522.05")
    assert read_rows(path) == [
        ["shop_id", "lines", "revenue"],
        ["market_street", "980", "6488.45"],
        ["old_mill", "450", "2980.45"],
        ["riverside", "629", "4053.15"],
        ["total", "2059", "13522.05"],
    ]
    assert FakeHook.calls == ["bakery_report"]  # the connection id is the caller's choice


def test_the_helper_reports_only_the_listed_shops(warehouse, tmp_path):
    from include.bakery.reports import write_weekly_report_for

    path, total = write_weekly_report_for("2026-09-14", ["riverside", "old_mill"], tmp_path, "bakery_warehouse")
    assert total == Decimal("7033.60")  # Riverside 4,053.15 + Old Mill 2,980.45
    assert [row[0] for row in read_rows(path)] == ["shop_id", "old_mill", "riverside", "total"]


def test_the_helper_makes_a_missing_folder_and_replaces_the_file(warehouse, tmp_path):
    from include.bakery.reports import write_weekly_report_for

    folder = tmp_path / "not" / "there" / "yet"
    write_weekly_report_for("2026-09-14", SHOPS, str(folder), "bakery_report")
    path, _ = write_weekly_report_for("2026-09-14", ["riverside"], str(folder), "bakery_report")
    assert [row[0] for row in read_rows(path)] == ["shop_id", "riverside", "total"]


# --- the chapter's DAG ----------------------------------------------------------------------


def test_the_dag_loads_and_follows_the_conventions(tmp_path):
    bag, dag_id = load(FILES["settings"], tmp_path / "dags")
    assert bag.import_errors == {}
    dag = bag.dags[dag_id]
    assert "ch16" in dag.tags
    assert type(dag.timetable).__name__ == "NullTimetable"
    assert [t.task_id for t in dag.tasks] == ["write_report"]


def test_the_folder_reaches_the_task_through_a_template(tmp_path):
    bag, dag_id = load(FILES["settings"], tmp_path / "dags")
    task = bag.dags[dag_id].get_task("write_report")
    assert task.op_kwargs == {"folder": "{{ var.value.report_dir }}"}
    assert "op_kwargs" in task.template_fields


def test_the_task_reads_the_shop_list_and_writes_for_the_week_that_holds_the_date(tmp_path, warehouse, monkeypatch, capsys):
    bag, dag_id = load(FILES["settings"], tmp_path / "dags")
    write_report = bag.dags[dag_id].get_task("write_report").python_callable
    asked = fake_variables(monkeypatch, write_report, bakery_shops=SHOPS)
    capsys.readouterr()
    write_report(str(tmp_path / "reports"), midnight_new_york("2026-09-17"))  # a Thursday
    assert capsys.readouterr().out.splitlines() == ["Week of 2026-09-14: 13,522.05 written to weekly_2026-09-14.csv"]
    assert asked == [("bakery_shops", True)]  # one Variable, asked for as JSON
    assert FakeHook.calls == ["bakery_report"]
    assert (tmp_path / "reports" / "weekly_2026-09-14.csv").exists()


def test_a_shorter_shop_list_gives_a_smaller_total_with_no_edit_to_the_dag(tmp_path, warehouse, monkeypatch, capsys):
    bag, dag_id = load(FILES["settings"], tmp_path / "dags")
    write_report = bag.dags[dag_id].get_task("write_report").python_callable
    fake_variables(monkeypatch, write_report, bakery_shops=["riverside", "old_mill"])
    capsys.readouterr()
    write_report(str(tmp_path), midnight_new_york("2026-09-15"))
    assert capsys.readouterr().out.splitlines() == ["Week of 2026-09-14: 7,033.60 written to weekly_2026-09-14.csv"]


def test_the_new_york_monday_decides_the_week_not_the_utc_date(tmp_path, warehouse, monkeypatch, capsys):
    bag, dag_id = load(FILES["settings"], tmp_path / "dags")
    write_report = bag.dags[dag_id].get_task("write_report").python_callable
    fake_variables(monkeypatch, write_report, bakery_shops=SHOPS)
    capsys.readouterr()
    # 2026-09-21T01:00 UTC is Sunday 21:00 in New York: still the week of 14 September.
    write_report(str(tmp_path), pendulum.datetime(2026, 9, 21, 1, tz="UTC"))
    assert capsys.readouterr().out.startswith("Week of 2026-09-14:")


# --- the mistakes the chapter names ---------------------------------------------------------


def top_level_calls(path: Path) -> list[str]:
    """Names of the calls that run when the file is imported (outside every function body)."""
    tree = ast.parse(path.read_text(encoding="utf-8"))
    found = []

    def walk(node):
        for child in ast.iter_child_nodes(node):
            if isinstance(child, (ast.FunctionDef, ast.AsyncFunctionDef, ast.Lambda)):
                continue  # the body runs later, inside a task
            if isinstance(child, ast.Call):
                found.append(ast.unparse(child.func))
            walk(child)

    walk(tree)
    return found


@pytest.mark.parametrize("key", ["settings", "x161_solution", "x162_solution"])
def test_no_file_asks_for_a_variable_or_a_connection_at_the_top_level(key):
    assert not [c for c in top_level_calls(FILES[key]) if c.endswith(("Variable.get", "get_connection", "Connection.get"))]


def test_the_checker_does_notice_a_lookup_at_the_top_of_a_file(tmp_path):
    bad = tmp_path / "bad.py"
    bad.write_text('from airflow.sdk import Variable\nFOLDER = Variable.get("report_dir")\n', encoding="utf-8")
    assert top_level_calls(bad) == ["Variable.get"]


PASSWORD_WORDS = re.compile(r"(password\s*=\s*['\"][^'\"]+['\"])|(://[^/\s'\"]+:[^@\s'\"]+@)", re.IGNORECASE)


@pytest.mark.parametrize("key", list(FILES))
def test_no_file_holds_a_password_or_a_connection_uri_with_one(key):
    assert PASSWORD_WORDS.search(FILES[key].read_text(encoding="utf-8")) is None


def test_the_dag_names_the_report_connection_by_id_only():
    text = FILES["settings"].read_text(encoding="utf-8")
    assert 'REPORT_CONN_ID = "bakery_report"' in text
    assert "bakery_warehouse" not in text


# --- X16.1: the report with its settings in Variables ---------------------------------------


def test_the_x161_starter_works_but_keeps_its_settings_in_the_file(tmp_path, warehouse, capsys):
    bag, dag_id = load(FILES["x161_starter"], tmp_path / "dags")
    assert bag.import_errors == {}
    assert dag_id == "ch16_my_report_settings"
    dag = bag.dags[dag_id]
    assert "ch16" in dag.tags
    text = FILES["x161_starter"].read_text(encoding="utf-8")
    assert all(f"TODO {n}" in text for n in (1, 2))
    assert "SHOPS = [" in text and "REPORT_DIR = " in text
    capsys.readouterr()
    dag.get_task("write_report").python_callable(midnight_new_york("2026-09-14"))
    assert "13,522.05" in capsys.readouterr().out


def test_the_x161_solution_reads_both_settings_from_variables(tmp_path, warehouse, monkeypatch, capsys):
    bag, dag_id = load(FILES["x161_solution"], tmp_path / "dags")
    assert bag.import_errors == {}
    assert dag_id == "ch16_my_report_settings"
    task = bag.dags[dag_id].get_task("write_report")
    assert task.op_kwargs == {"folder": "{{ var.value.report_dir }}"}
    text = FILES["x161_solution"].read_text(encoding="utf-8")
    assert "SHOPS = [" not in text and "REPORT_DIR" not in text
    fake_variables(monkeypatch, task.python_callable, bakery_shops=SHOPS)
    capsys.readouterr()
    task.python_callable(str(tmp_path / "out"), midnight_new_york("2026-09-14"))
    assert capsys.readouterr().out.splitlines() == ["Week of 2026-09-14: 13,522.05 written to weekly_2026-09-14.csv"]
    assert FakeHook.calls == ["bakery_warehouse"]  # X16.1 does not need the connection X16.2 adds


# --- X16.2: the connection check ------------------------------------------------------------


class FakeConnection:
    conn_id, host, schema, port, password = "bakery_report", "warehouse", "bakery", 5432, "never-printed"


def test_the_x162_starter_prints_nothing_yet(tmp_path, capsys):
    bag, dag_id = load(FILES["x162_starter"], tmp_path / "dags")
    assert bag.import_errors == {}
    assert dag_id == "ch16_my_connection_check"
    assert "ch16" in bag.dags[dag_id].tags
    capsys.readouterr()
    bag.dags[dag_id].get_task("check").python_callable()
    assert capsys.readouterr().out == ""
    assert all(f"TODO {n}" in FILES["x162_starter"].read_text(encoding="utf-8") for n in (1, 2))


def test_the_x162_solution_prints_where_the_connection_points_and_not_its_password(tmp_path, monkeypatch, capsys):
    bag, dag_id = load(FILES["x162_solution"], tmp_path / "dags")
    assert bag.import_errors == {}
    check = bag.dags[dag_id].get_task("check").python_callable
    asked = []
    monkeypatch.setattr(check.__globals__["BaseHook"], "get_connection", lambda conn_id: asked.append(conn_id) or FakeConnection())
    capsys.readouterr()
    check()
    assert asked == ["bakery_report"]
    out = capsys.readouterr().out
    assert out.splitlines() == ["bakery_report: warehouse bakery 5432"]
    assert "never-printed" not in out

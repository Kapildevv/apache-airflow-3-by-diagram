"""Chapter 7: ch07_prepare_warehouse uses all four operators and the warehouse helpers.

The bakery data is made into a temporary folder and the helpers read from there.
The DAG files are loaded the way Airflow loads them (a DagBag) and the tasks'
own functions are called, so neither the stack nor the warehouse has to be
running: the hook is replaced by a small fake wherever a test would reach it.
"""

import shutil
import subprocess
import sys
from datetime import datetime
from decimal import Decimal
from pathlib import Path

import pytest
from airflow.models import DagBag
from airflow.providers.postgres.hooks.postgres import PostgresHook

ROOT = Path(__file__).resolve().parents[1]
DAG_FILE = ROOT / "dags" / "ch07_prepare_warehouse.py"
STARTER = ROOT / "practice" / "ch07_my_prepare_warehouse.py"
SOLUTION = ROOT / "solutions" / "ch07_my_prepare_warehouse.py"
SQL_FILE = ROOT / "include" / "sql" / "create_tables.sql"
MAKE_DATA = ROOT / "scripts" / "make_data.py"

DAY = "2026-09-08"
PER_SHOP = {"riverside": 90, "market_street": 115, "old_mill": 49}
KINDS = {
    "start": "EmptyOperator",
    "create_tables": "SQLExecuteQueryOperator",
    "count_till_files": "BashOperator",
    "insert_lines": "_PythonDecoratedOperator",  # a @task
    "log_row_count": "PythonOperator",
}
ARROWS = {
    "start": ["count_till_files", "create_tables"],
    "create_tables": ["insert_lines"],
    "count_till_files": [],
    "insert_lines": ["log_row_count"],
    "log_row_count": [],
}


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


class FakeHook:
    """Stands in for PostgresHook: records what the warehouse helper does."""

    calls: list = []

    def __init__(self, postgres_conn_id: str):
        self.calls.append(("hook", postgres_conn_id))

    def get_conn(self):
        calls = self.calls

        class Cursor:
            rowcount = 0

            def __enter__(self):
                return self

            def __exit__(self, *exc):
                calls.append("cursor closed")

            def executemany(self, sql, rows):
                calls.append(("executemany", sql, len(rows)))
                Cursor.rowcount = len(rows)

        class Connection:
            def cursor(self):
                return Cursor()

            def __enter__(self):
                return self

            def __exit__(self, *exc):
                calls.append("committed")

            def close(self):
                calls.append("closed")

        return Connection()


def load(path: Path, folder: Path) -> tuple[DagBag, str]:
    """Copy one DAG file into a folder of its own and load that folder."""
    folder.mkdir(exist_ok=True)
    shutil.copy(path, folder / path.name)
    return DagBag(dag_folder=str(folder)), path.stem


def arrows(dag) -> dict[str, list[str]]:
    return {t.task_id: sorted(t.downstream_task_ids) for t in dag.tasks}


def kinds(dag) -> dict[str, str]:
    return {t.task_id: t.task_type for t in dag.tasks}


def test_the_dag_loads_and_follows_the_conventions(tmp_path):
    bag, dag_id = load(DAG_FILE, tmp_path / "dags")
    assert bag.import_errors == {}
    dag = bag.dags[dag_id]
    assert dag_id == "ch07_prepare_warehouse"
    assert "ch07" in dag.tags
    assert type(dag.timetable).__name__ == "NullTimetable"
    assert dag.template_searchpath == ["/opt/airflow/include/sql"]


def test_each_step_is_the_right_kind_of_task_and_the_arrows_are_right(tmp_path):
    bag, dag_id = load(DAG_FILE, tmp_path / "dags")
    dag = bag.dags[dag_id]
    assert kinds(dag) == KINDS
    assert arrows(dag) == ARROWS
    create = dag.get_task("create_tables")
    assert create.conn_id == "bakery_warehouse"
    # template_searchpath found create_tables.sql: the field holds the file's text
    assert create.sql == SQL_FILE.read_text(encoding="utf-8")


def test_the_tables_sql_is_safe_to_run_twice():
    sql = SQL_FILE.read_text(encoding="utf-8")
    assert sql.count("CREATE TABLE IF NOT EXISTS") == 2
    assert "CREATE TABLE sales" not in sql
    assert "sale_id    TEXT PRIMARY KEY" in sql
    assert "PRIMARY KEY (sale_date, shop_id)" in sql
    for table in ("sales_lines", "sales_daily"):
        assert f"EXISTS {table} (" in sql


def test_the_till_reader_gives_the_check_values(bakery_data):
    from include.bakery.tills import read_sales_lines

    counts = {shop: len(read_sales_lines(shop, DAY)) for shop in PER_SHOP}
    assert counts == PER_SHOP
    assert sum(counts.values()) == 254
    first = read_sales_lines("riverside", DAY)[0]
    assert first[0].startswith("RIV-20260908-")
    assert isinstance(first[1], datetime) and first[1].date().isoformat() == DAY
    assert first[2] == "riverside"
    assert isinstance(first[4], int) and isinstance(first[5], Decimal)
    ids = [line[0] for shop in PER_SHOP for line in read_sales_lines(shop, DAY)]
    assert len(set(ids)) == 254


def test_the_insert_uses_parameters_and_skips_known_sale_ids(monkeypatch):
    from include.bakery import warehouse

    sql = warehouse.INSERT_SALES_LINE
    assert sql.count("%s") == 6
    assert "ON CONFLICT (sale_id) DO NOTHING" in sql
    FakeHook.calls = []
    monkeypatch.setattr(warehouse, "PostgresHook", FakeHook)
    lines = [(f"id-{n}", datetime(2026, 9, 8), "riverside", "P01", 1, Decimal("6.50"))
             for n in range(5)]
    assert warehouse.insert_sales_lines(lines) == 5
    assert FakeHook.calls == [
        ("hook", "bakery_warehouse"),
        ("executemany", sql, 5),
        "cursor closed",
        "committed",
        "closed",
    ]


def test_the_insert_task_reads_three_files_and_reports(tmp_path, bakery_data, monkeypatch, capsys):
    taken = []
    monkeypatch.setattr("include.bakery.warehouse.insert_sales_lines",
                        lambda lines: taken.append(lines) or len(lines))
    bag, dag_id = load(DAG_FILE, tmp_path / "dags")  # loaded after the patch
    assert bag.import_errors == {}
    assert bag.dags[dag_id].get_task("insert_lines").python_callable() == 254
    assert len(taken[0]) == 254
    assert "Inserted 254 new sales lines for 2026-09-08" in capsys.readouterr().out


def test_the_bash_task_prints_three(tmp_path, bakery_data):
    bag, dag_id = load(DAG_FILE, tmp_path / "dags")
    command = bag.dags[dag_id].get_task("count_till_files").bash_command
    assert command.endswith("/2026-09-08/*.csv | wc -l")
    command = command.replace("/opt/airflow/data/incoming", str(bakery_data))
    out = subprocess.run(["bash", "-c", command], capture_output=True, text=True, check=True)
    assert out.stdout.strip() == "3"


def test_the_python_operator_logs_the_row_count(tmp_path, monkeypatch, capsys):
    monkeypatch.setattr(PostgresHook, "get_first", lambda self, sql, parameters=None: (254,))
    bag, dag_id = load(DAG_FILE, tmp_path / "dags")
    bag.dags[dag_id].get_task("log_row_count").python_callable()
    assert "sales_lines holds 254 rows for 2026-09-08" in capsys.readouterr().out


def test_the_starter_loads_with_only_its_first_task(tmp_path):
    bag, dag_id = load(STARTER, tmp_path / "dags")
    assert bag.import_errors == {}
    assert dag_id == "ch07_my_prepare_warehouse"
    assert [t.task_id for t in bag.dags[dag_id].tasks] == ["start"]


def test_the_solution_matches_the_chapters_dag(tmp_path, monkeypatch, capsys):
    monkeypatch.setattr(PostgresHook, "get_first", lambda self, sql, parameters=None: (254,))
    bag, dag_id = load(SOLUTION, tmp_path / "dags")
    assert bag.import_errors == {}
    dag = bag.dags[dag_id]
    assert dag_id == "ch07_my_prepare_warehouse" and "ch07" in dag.tags
    assert kinds(dag) == KINDS
    assert arrows(dag) == ARROWS
    assert dag.template_searchpath == ["/opt/airflow/include/sql"]
    assert dag.get_task("create_tables").conn_id == "bakery_warehouse"
    dag.get_task("log_row_count").python_callable()
    assert "sales_lines holds 254 rows for 2026-09-08" in capsys.readouterr().out

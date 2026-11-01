"""X20.2 optional extra, solved: three tests that show what each of the capstone's defences prevents.

X20.2 itself is done by hand (remove the conflict clause, see the symptom, restore it). This file is the
same idea as tests. Copy it to tests/test_ch20_my_defences.py and run `tasks test tests/test_ch20_my_defences.py`.
Each test takes one defence away from a throwaway copy and shows the symptom, then shows that the real
helper has none. The third test checks the symptom only: it runs no sensor. Nothing in dags/ or include/
is edited, and no stored row is touched: the conflict-clause test loads the repeated lines into a scratch
table that it drops again.
"""

import functools
import shutil
import subprocess
import sys
import tempfile
from contextlib import closing
from decimal import Decimal, InvalidOperation
from pathlib import Path
from unittest.mock import patch

import pytest
from airflow.providers.postgres.hooks.postgres import PostgresHook
from psycopg import errors

from include.bakery import prices, tills
from include.bakery.capstone import INSERT_LINE
from include.bakery.config import WAREHOUSE_CONN_ID

ROOT = Path(__file__).resolve().parents[1]
CLAUSE = "ON CONFLICT (sale_id) DO NOTHING"


@functools.cache
def bakery_data() -> Path:
    """The bakery's data, made once into a temporary folder (the late file is in `late/`, not `incoming/`)."""
    out = Path(tempfile.mkdtemp())
    subprocess.run([sys.executable, str(ROOT / "scripts" / "make_data.py"), "--out", str(out)],
                   check=True, capture_output=True)
    return out


def load_into_scratch_table(statement: str, lines: list[tuple]) -> int:
    """Run `statement` for the lines against a throwaway copy of sales_lines; return the rows it holds."""
    hook = PostgresHook(postgres_conn_id=WAREHOUSE_CONN_ID)
    hook.run(["DROP TABLE IF EXISTS scratch_lines", "CREATE TABLE scratch_lines (LIKE sales_lines INCLUDING ALL)"])
    try:
        with closing(hook.get_conn()) as connection, connection, connection.cursor() as cursor:
            cursor.executemany(statement.replace("sales_lines", "scratch_lines"), lines)
        return hook.get_first("SELECT count(*) FROM scratch_lines")[0]
    finally:
        hook.run("DROP TABLE IF EXISTS scratch_lines")


def test_without_the_conflict_clause_the_repeated_lines_stop_the_load():
    with patch.object(prices, "INCOMING_DIR", bakery_data() / "incoming"):
        lines = prices.read_sales_lines("market_street", "2026-09-15")  # three lines were sent twice
    assert len(lines) == 133
    assert load_into_scratch_table(INSERT_LINE, lines) == 130  # the real statement keeps one of each
    with pytest.raises(errors.UniqueViolation, match="duplicate key value violates unique constraint"):
        load_into_scratch_table(INSERT_LINE.replace(CLAUSE, ""), lines)  # the symptom of Figure 43


def test_without_the_comma_parser_the_price_of_30_september_stops_the_load():
    incoming = bakery_data() / "incoming"
    with patch.object(tills, "INCOMING_DIR", incoming), patch.object(prices, "INCOMING_DIR", incoming):
        with pytest.raises(InvalidOperation):
            tills.read_sales_lines("riverside", "2026-09-30")  # the plain reader gives up on "2,80"
        read = {line[0]: line[5] for line in prices.read_sales_lines("riverside", "2026-09-30")}
    assert read["RIV-20260930-0025"] == Decimal("2.80")  # the comma parser reads it


def test_without_the_wait_a_load_before_the_file_arrives_fails():
    data = bakery_data()
    with patch.object(prices, "INCOMING_DIR", data / "incoming"):
        with pytest.raises(FileNotFoundError):
            prices.read_sales_lines("old_mill", "2026-09-23")  # no wait: the file is still in late/
    arrived = Path(tempfile.mkdtemp())
    (arrived / "2026-09-23").mkdir()
    shutil.copy(data / "late" / "2026-09-23" / "old_mill.csv", arrived / "2026-09-23" / "old_mill.csv")
    with patch.object(prices, "INCOMING_DIR", arrived):
        assert len(prices.read_sales_lines("old_mill", "2026-09-23")) == 65  # what the wait is for

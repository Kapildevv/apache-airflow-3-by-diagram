# ruff: noqa: F401  (the imports below are for your TODOs)
"""X20.2 optional extra: copy this file to tests/test_ch20_my_defences.py and do the three TODOs.

X20.2 itself is done by hand: take the conflict clause out of the loader, watch the symptom, put it
back. This file turns the three experiments of Milestone 6 into tests that touch no stored row. It
uses two tools that this book does not teach, so look them up in the documentation of Python and pytest:

    with patch.object(module, "NAME", value): ...   sets module.NAME to value inside the block
    with pytest.raises(SomeError): ...              passes only if the block raises SomeError

Each test takes one of the capstone's defences away from a throwaway copy, shows the symptom that
Figure 43 names, and shows that the real helper has none. The third test checks the symptom only: it
runs no sensor. Nothing in dags/ or include/ is edited, and no stored row is touched: the first test
loads into a scratch table that load_into_scratch_table drops again. Run it with
`tasks test tests/test_ch20_my_defences.py`.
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
    # TODO 1: read Market Street's file for 2026-09-15 with prices.read_sales_lines, pointing
    # prices.INCOMING_DIR at bakery_data() / "incoming" with patch.object. Assert that it holds 133
    # lines, that load_into_scratch_table(INSERT_LINE, lines) leaves 130 rows, and that the same call
    # with CLAUSE taken out of the statement raises errors.UniqueViolation.
    raise NotImplementedError("TODO 1")


def test_without_the_comma_parser_the_price_of_30_september_stops_the_load():
    # TODO 2: with tills.INCOMING_DIR and prices.INCOMING_DIR both pointing at the temporary data,
    # assert that tills.read_sales_lines("riverside", "2026-09-30") raises InvalidOperation, and that
    # prices.read_sales_lines reads sale RIV-20260930-0025 (the unit price is the sixth value of a
    # line) as Decimal("2.80").
    raise NotImplementedError("TODO 2")


def test_without_the_wait_a_load_before_the_file_arrives_fails():
    # TODO 3: assert that prices.read_sales_lines("old_mill", "2026-09-23") raises FileNotFoundError
    # while the file is only in the temporary data's late/ folder. Then copy it into a second
    # temporary folder's 2026-09-23/ and assert that the same call reads 65 lines.
    raise NotImplementedError("TODO 3")

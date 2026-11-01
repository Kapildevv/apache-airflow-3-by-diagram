"""make_data.py writes the same bakery data, byte for byte, on every machine.

The book prints numbers computed from this data, so a change here means the
book's numbers must be checked again.
"""

import csv
import hashlib
import subprocess
import sys
from pathlib import Path

import pytest

SCRIPT = Path(__file__).resolve().parents[1] / "scripts" / "make_data.py"

# SHA-256 over every file's relative path and bytes, in path order.
EXPECTED_SHA256 = "d7256ba9368459cd70b0e4cf8923fc4894db8685b0a7e1c79d190312bab0ac5c"


def digest(folder: Path) -> str:
    h = hashlib.sha256()
    for path in sorted(folder.rglob("*.csv")):
        h.update(path.relative_to(folder).as_posix().encode())
        h.update(path.read_bytes())
    return h.hexdigest()


@pytest.fixture(scope="module")
def data(tmp_path_factory) -> Path:
    out = tmp_path_factory.mktemp("data")
    subprocess.run([sys.executable, str(SCRIPT), "--out", str(out)], check=True)
    return out


def rows(path: Path) -> list[dict]:
    with path.open(newline="", encoding="utf-8") as f:
        return list(csv.DictReader(f))


def test_same_bytes_every_time(data):
    assert digest(data) == EXPECTED_SHA256


def test_84_till_files(data):
    assert len(list((data / "incoming").glob("*/*.csv"))) == 83
    assert len(list((data / "late").glob("*/*.csv"))) == 1


def test_the_late_file(data):
    assert (data / "late" / "2026-09-23" / "old_mill.csv").exists()
    assert not (data / "incoming" / "2026-09-23" / "old_mill.csv").exists()


def test_the_duplicate_rows(data):
    ids = [r["sale_id"] for r in rows(data / "incoming" / "2026-09-15" / "market_street.csv")]
    assert len(ids) - len(set(ids)) == 3


def test_the_malformed_price(data):
    bad = [r for r in rows(data / "incoming" / "2026-09-30" / "riverside.csv")
           if "," in r["unit_price"]]
    assert len(bad) == 1

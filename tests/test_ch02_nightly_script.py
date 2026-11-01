"""Chapter 2: the nightly script adds up a day, and stops when a file is missing.

Standard library and pytest only. The bakery data is made into a temporary
folder, and each script runs from there, the way the reader runs it from the
repository's top folder.
"""

import subprocess
import sys
from datetime import date, timedelta
from pathlib import Path

import pytest

ROOT = Path(__file__).resolve().parents[1]
SCRIPT = ROOT / "scripts" / "ch02_nightly_script.py"
MAKE_DATA = ROOT / "scripts" / "make_data.py"
CRONTAB = ROOT / "scripts" / "ch02_crontab.txt"
STARTER = ROOT / "practice" / "ch02_nobody_learns.py"
SOLUTION = ROOT / "solutions" / "ch02_nobody_learns.py"


@pytest.fixture(scope="module")
def repo(tmp_path_factory) -> Path:
    """A folder with data/ in it, like the reader's clone after make_data.py."""
    folder = tmp_path_factory.mktemp("repo")
    subprocess.run([sys.executable, str(MAKE_DATA), "--out", str(folder / "data")],
                   check=True, capture_output=True)
    return folder


def run(repo: Path, script: Path, *args: str) -> subprocess.CompletedProcess:
    return subprocess.run([sys.executable, str(script), *args], cwd=repo,
                          capture_output=True, text=True)


def shop_lines(stdout: str) -> dict[str, str]:
    """{'riverside': '583.05', ..., 'total': '1,649.60'} from the script's output."""
    return dict(line.split() for line in stdout.splitlines())


def test_a_day_that_works(repo):
    result = run(repo, SCRIPT, "2026-09-08")
    assert result.returncode == 0
    assert shop_lines(result.stdout) == {
        "riverside": "583.05",
        "market_street": "733.70",
        "old_mill": "332.85",
        "total": "1,649.60",
    }


def test_the_late_day_stops_on_old_mills_file(repo):
    result = run(repo, SCRIPT, "2026-09-23")
    assert result.returncode == 1
    assert "FileNotFoundError" in result.stderr
    assert "old_mill.csv" in result.stderr
    # The two files that were there were already added up and printed; no total.
    assert shop_lines(result.stdout) == {"riverside": "477.15", "market_street": "921.75"}


def test_no_date_means_yesterday(repo):
    yesterday = (date.today() - timedelta(days=1)).isoformat()
    result = run(repo, SCRIPT)  # the data ends in 2026, so yesterday has no files
    assert result.returncode == 1
    assert yesterday in result.stderr


def test_the_crontab_line_runs_at_0600_every_day():
    lines = [ln for ln in CRONTAB.read_text(encoding="utf-8").splitlines()
             if ln.strip() and not ln.lstrip().startswith("#")]
    assert len(lines) == 1
    assert lines[0].split()[:5] == ["0", "6", "*", "*", "*"]
    assert "ch02_nightly_script.py" in lines[0]


def test_the_starter_runs_and_lists_no_gaps_yet(repo):
    result = run(repo, STARTER)
    assert result.returncode == 0
    assert "0 gaps listed" in result.stdout


def test_the_solution_prints_the_check_values_and_the_gaps(repo):
    result = run(repo, SOLUTION)
    assert result.returncode == 0
    out = result.stdout
    assert "1,649.60" in out
    assert "FileNotFoundError" in out and "old_mill.csv" in out
    gaps = [line for line in out.splitlines() if line.startswith("chapter")]
    chapters = {int(line.split()[1].rstrip(":")) for line in gaps}
    assert len(gaps) >= 6
    assert {5, 12, 17, 18} <= chapters

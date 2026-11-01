"""Every DAG file imports cleanly and follows the repository's conventions.

    dags/chNN_<slug>.py       dag_id = the file name, tagged "chNN"
    dags/capstone/<slug>.py   dag_id = the file name, tagged "ch20"

and every file opens with a docstring saying what it teaches.

From chapter 18 on, a DAG that Airflow can start by itself (any schedule but None) sets `retries`
on at least one task, directly or through default_args. The default is 0, so a DAG that never
mentions retries gives up on the first hiccup of a run that nobody is watching. A DAG with
schedule=None is started by a person who sees the failure, so it is exempt. This is a floor, not a design:
a real pipeline decides its retries task by task.
"""

import ast
import re
from pathlib import Path

import pytest
from airflow.dag_processing.dagbag import DagBag

DAGS = Path(__file__).resolve().parents[1] / "dags"
FILES = sorted(p for p in DAGS.rglob("*.py") if not p.name.startswith("_"))
CHAPTER_FILE = re.compile(r"^ch(\d\d)_[a-z0-9_]+$")
RETRIES_FROM = 18  # the chapter that teaches retries


def chapter_tag(path: Path) -> str:
    if path.parent.name == "capstone":
        return "ch20"
    match = CHAPTER_FILE.match(path.stem)
    assert match, f"{path.name}: name it chNN_<slug>.py"
    return f"ch{match.group(1)}"


def chapter_number(path: Path) -> int:
    """7 for ch07_x.py, 20 for dags/capstone/x.py, 0 for a name that fits neither (the naming test fails it)."""
    if path.parent.name == "capstone":
        return 20
    match = CHAPTER_FILE.match(path.stem)
    return int(match.group(1)) if match else 0


RETRY_FILES = [p for p in FILES if chapter_number(p) >= RETRIES_FROM]


@pytest.fixture(scope="session")
def dagbag() -> DagBag:
    return DagBag(dag_folder=str(DAGS))


def test_no_import_errors(dagbag):
    assert dagbag.import_errors == {}


@pytest.mark.parametrize("path", FILES, ids=lambda p: p.relative_to(DAGS).as_posix())
def test_file_has_a_docstring(path):
    assert ast.get_docstring(ast.parse(path.read_text(encoding="utf-8"))), (
        f"{path.name}: start the file with a docstring saying what it teaches"
    )


@pytest.mark.parametrize("path", FILES, ids=lambda p: p.relative_to(DAGS).as_posix())
def test_one_dag_per_file_named_after_it(dagbag, path):
    dags = [d for d in dagbag.dags.values() if Path(d.fileloc).resolve() == path]
    assert [d.dag_id for d in dags] == [path.stem]
    assert chapter_tag(path) in dags[0].tags


@pytest.mark.parametrize("path", RETRY_FILES, ids=lambda p: p.relative_to(DAGS).as_posix())
def test_a_dag_that_runs_by_itself_sets_retries(dagbag, path):
    for dag in (d for d in dagbag.dags.values() if Path(d.fileloc).resolve() == path):
        if dag.timetable.can_be_scheduled:  # schedule=None is a person's run: exempt
            retrying = [task.task_id for task in dag.tasks if (task.retries or 0) > 0]
            assert retrying, f"{dag.dag_id} runs by itself, so give a task retries=2 (or use default_args)"

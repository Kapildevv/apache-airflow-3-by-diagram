"""X18.3 solution: ch18_my_alerts fails on purpose, runs late on purpose, and still cleans up.

tell_me is load's on_failure_callback, so its line is in the log of load. The Deadline Alert
(experimental in Airflow 3.3.2) calls report_is_late in the triggerer once, 30 seconds after the
run is queued, while load is still sleeping. open_scratch is a setup task and remove_scratch its
teardown, so remove_scratch is success after load has failed.
"""

import time
from datetime import timedelta

from airflow.sdk import AsyncCallback, DeadlineAlert, DeadlineReference, dag, setup, task, teardown

from ch18_alerts import report_is_late
from include.bakery.config import DATA_DIR

SCRATCH = DATA_DIR / "scratch" / "ch18_my_alerts.txt"  # a file that exists only while the load runs


def tell_me(context):
    print(f"MY LOAD FAILED: {context['ti'].task_id}")


@dag(
    schedule=None,
    deadline=DeadlineAlert(
        reference=DeadlineReference.DAGRUN_QUEUED_AT,
        interval=timedelta(seconds=30),
        callback=AsyncCallback(report_is_late),
    ),
    tags=["ch18"],
)
def ch18_my_alerts():
    @setup
    def open_scratch() -> None:
        SCRATCH.parent.mkdir(parents=True, exist_ok=True)
        SCRATCH.write_text("loading\n", encoding="utf-8")

    @task(on_failure_callback=tell_me)
    def load() -> None:
        time.sleep(45)  # later than the 30 seconds the alert allows
        raise ValueError("planned failure")

    @teardown
    def remove_scratch() -> None:
        SCRATCH.unlink(missing_ok=True)
        print("Removed the scratch file")

    opened = open_scratch()
    opened >> load() >> remove_scratch().as_teardown(setups=opened)


ch18_my_alerts()

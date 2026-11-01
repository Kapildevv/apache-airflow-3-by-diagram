"""Chapter 18: ch18_report_deadline writes the weekly report and raises a Deadline Alert if it is late.

Deadline Alerts are experimental in Airflow 3.3.2. The alert measures from the moment the run is
queued; 30 seconds is a value you can watch, and Maren's real limit would be minutes or hours.
The report task waits `extra_wait_seconds` first (0 by default), so a run is on time unless you
make it late on purpose. The callback is the async function report_is_late in
plugins/ch18_alerts.py, which the triggerer runs. Figure 39 and Plate 7.
"""

import time
from datetime import timedelta

from airflow.sdk import AsyncCallback, DeadlineAlert, DeadlineReference, dag, task

from ch18_alerts import report_is_late
from include.bakery.reports import write_weekly_report


@dag(
    schedule=None,
    params={"week_start": "2026-09-28", "extra_wait_seconds": 0},
    deadline=DeadlineAlert(
        reference=DeadlineReference.DAGRUN_QUEUED_AT,
        interval=timedelta(seconds=30),
        callback=AsyncCallback(report_is_late),
    ),
    tags=["ch18"],
)
def ch18_report_deadline():
    @task
    def write_report(params) -> None:
        time.sleep(params["extra_wait_seconds"])  # a late run, made on purpose
        path, total = write_weekly_report(params["week_start"])
        print(f"Week of {params['week_start']}: {total:,.2f} written to {path.name}")

    write_report()


ch18_report_deadline()

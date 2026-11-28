"""Capstone, milestones 2 and 5: capstone_weekly_report writes Maren's weekly total when sales_daily has a new event.

schedule=[Asset("sales_daily")] makes this DAG a consumer (chapter 14): each Sunday run of
capstone_load_daily, and the late-file DAG of milestone 3, emits an event whose extra names the
week's first day. The run has no logical date, so write_report reads week_start from each event
(triggering_asset_events) and writes <report_dir>/weekly_sales_<day>.csv. Two settings live in Airflow
Variables (chapter 16) and are read inside the task, never at the top of the file: report_dir
(a folder, filled in by a template) and bakery_shops (a JSON list of the shops to add up).
Milestone 5 adds the failure callback and retries through default_args, and a Deadline Alert
(experimental in Airflow 3.4.0, chapter 18): a run still unfinished 30 seconds after it was queued
makes the triggerer call plugins/capstone_alerts.py. A run started by hand has no events, so it
writes the week in the param week_start, and the param extra_wait_seconds slows it on purpose, to
see the alert. Figure 42 and Plate 8.
"""

import time
from datetime import timedelta

from airflow.sdk import AsyncCallback, Asset, DeadlineAlert, DeadlineReference, Variable, dag, task
from capstone_alerts import report_is_late

from include.bakery.capstone import tell_sam, write_week_total

SALES_DAILY = Asset("sales_daily")  # spelled exactly as in capstone_load_daily


@dag(
    schedule=[SALES_DAILY],
    params={"week_start": "2026-09-28", "extra_wait_seconds": 0},
    deadline=DeadlineAlert(
        reference=DeadlineReference.DAGRUN_QUEUED_AT,
        interval=timedelta(seconds=30),  # a value you can watch; Maren's real limit would be hours
        callback=AsyncCallback(report_is_late),
    ),
    default_args={"retries": 2, "retry_delay": timedelta(seconds=10), "on_failure_callback": tell_sam},
    tags=["ch20"],
)
def capstone_weekly_report():
    @task
    def write_report(triggering_asset_events, params, folder: str) -> None:
        time.sleep(params["extra_wait_seconds"])  # a late report, made on purpose
        shops = Variable.get("bakery_shops", deserialize_json=True)  # a list: ["riverside", ...]
        weeks = [event.extra["week_start"] for event in triggering_asset_events.get(SALES_DAILY, [])]
        for week_start in weeks or [params["week_start"]]:  # no events: a run started by hand
            path, shop_days, revenue = write_week_total(week_start, shops, folder)
            print(f"Week of {week_start}: {revenue:,.2f} from {shop_days} shop-days written to {path.name}")

    write_report(folder="{{ var.value.report_dir }}")  # filled in just before the task runs


capstone_weekly_report()

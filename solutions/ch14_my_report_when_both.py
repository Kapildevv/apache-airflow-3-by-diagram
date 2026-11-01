"""X14.3 solution: ch14_my_report_when_both waits for two assets, then (after one edit) for either.

The schedule is an asset condition: SALES_DAILY & BAKERY_PRICES starts a run only when both
assets have a new event since the last run. Change & to | and each new event starts a run.
The task writes the weekly report for every sales_daily event that started the run.
"""

from airflow.sdk import Asset, dag, task

from include.bakery.reports import write_weekly_report

SALES_DAILY = Asset("sales_daily")
BAKERY_PRICES = Asset("bakery_prices")


@dag(schedule=(SALES_DAILY & BAKERY_PRICES), tags=["ch14"])
def ch14_my_report_when_both():
    @task
    def report(triggering_asset_events) -> None:
        for event in triggering_asset_events[SALES_DAILY]:  # no events: the loop does nothing
            week_start = event.extra["week_start"]
            path, total = write_weekly_report(week_start)
            print(f"Week of {week_start}: {total:,.2f} written to {path.name}")

    report()


ch14_my_report_when_both()

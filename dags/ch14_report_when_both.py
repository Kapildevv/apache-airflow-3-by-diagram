"""Chapter 14: ch14_report_when_both waits for two assets, and one character changes the rule.

schedule=(SALES_DAILY & BAKERY_PRICES) starts a run only after BOTH assets have a new event
since the last run. Change the & to | and either asset starts a run by itself. The task lists
the events that started the run, then writes a weekly report for each sales_daily event among them.
Figure 33 and Plate 5.
"""

from airflow.sdk import Asset, dag, task

from include.bakery.reports import write_weekly_report

SALES_DAILY = Asset("sales_daily")
BAKERY_PRICES = Asset("bakery_prices")


@dag(schedule=(SALES_DAILY & BAKERY_PRICES), tags=["ch14"])
def ch14_report_when_both():
    @task
    def report(triggering_asset_events) -> None:
        for asset, events in sorted(triggering_asset_events.items(), key=lambda pair: pair[0].name):
            print(f"{asset.name}: {len(events)} event(s)")
        for event in triggering_asset_events[SALES_DAILY]:  # no events: the loop does nothing
            path, total = write_weekly_report(event.extra["week_start"])
            print(f"Week of {event.extra['week_start']}: {total:,.2f} written to {path.name}")

    report()


ch14_report_when_both()

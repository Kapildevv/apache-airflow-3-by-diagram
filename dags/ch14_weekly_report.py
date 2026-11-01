"""Chapter 14: ch14_weekly_report runs when sales_daily has a new event, not at a time.

schedule=[Asset("sales_daily")] makes this DAG a consumer: the scheduler starts a run each
time ch14_load_and_publish emits an event for that asset. The run has no logical date and no
data interval, so write_report cannot ask for a date; it reads week_start from the extra of
each event that started it (triggering_asset_events) and writes data/reports/weekly_<day>.csv.
Figure 32 and Plate 5.
"""

from airflow.sdk import Asset, dag, task

from include.bakery.reports import write_weekly_report

SALES_DAILY = Asset("sales_daily")  # spelled exactly as in ch14_load_and_publish


@dag(schedule=[SALES_DAILY], tags=["ch14"])
def ch14_weekly_report():
    @task
    def write_report(triggering_asset_events) -> None:
        for event in triggering_asset_events[SALES_DAILY]:  # one event for each week published
            week_start = event.extra["week_start"]
            path, total = write_weekly_report(week_start)
            print(f"Week of {week_start}: {total:,.2f} written to {path.name}")

    write_report()


ch14_weekly_report()

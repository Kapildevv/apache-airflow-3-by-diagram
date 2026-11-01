"""X14.3 starter: make the weekly report wait for two assets, then for either.

Copy this file into dags/ and keep its name: the file name is the dag_id. Fill in the two
TODOs, unpause the DAG, and then:

  1. Publish the first week by backfilling ch14_load_and_publish for 2026-09-07 to 2026-09-13
     (one day at a time). ch14_weekly_report writes weekly_2026-09-07.csv. This DAG must
     NOT run yet: it needs both assets.
  2. Run ch14_update_prices. Now this DAG runs once.
  3. Change & to | in the schedule, wait for Airflow to read the file, and run
     ch14_update_prices again. Change it back to & when you have looked.
"""

from airflow.sdk import Asset, dag, task

from include.bakery.reports import write_weekly_report  # noqa: F401  (TODO 2 needs it)

SALES_DAILY = Asset("sales_daily")
BAKERY_PRICES = Asset("bakery_prices")  # noqa: F841  (TODO 1 needs it)


@dag(
    # TODO 1: start a run only when SALES_DAILY and BAKERY_PRICES both have a new event.
    schedule=None,
    tags=["ch14"],
)
def ch14_my_report_when_both():
    @task
    def report(triggering_asset_events) -> None:
        for event in triggering_asset_events[SALES_DAILY]:
            # TODO 2: read week_start from this event's extra, write that week's report with
            #         write_weekly_report(week_start) and print its total.
            pass

    report()


ch14_my_report_when_both()

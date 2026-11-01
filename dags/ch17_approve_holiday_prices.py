"""Chapter 17: ch17_approve_holiday_prices asks Tobi to approve the Halloween prices before they go live.

list_changes reads the proposed prices from data/reference/holiday_prices.csv and returns them
as Markdown. approve_prices is an ApprovalOperator, a human-in-the-loop task: it writes a
request (subject and body) to the metadata database and waits in the state awaiting_input
until someone answers "Approve" or "Reject", in the web page (Required Actions) or through
the REST API. While it waits it holds no worker slot and no pool slot, and the triggerer
is not involved. If nobody answers within response_timeout, the answer in defaults is taken:
"Reject" succeeds the task and skips publish. publish stands for the step that would change
the prices at the tills; here it logs them. Trigger with: dags trigger ch17_approve_holiday_prices
(no date needed). Figures 37 and 38 and Plate 6.
"""

from datetime import timedelta

from airflow.providers.standard.operators.hitl import ApprovalOperator
from airflow.sdk import dag, task

from include.bakery.holidays import price_changes_text

HOLIDAY = "2026-10-31"  # Halloween, from data/reference/holidays.csv
WAIT = timedelta(minutes=3)  # a bakery would wait hours; three minutes lets you watch a timeout


@dag(schedule=None, tags=["ch17"])
def ch17_approve_holiday_prices():
    @task
    def list_changes() -> str:
        return price_changes_text(HOLIDAY)

    @task
    def publish(changes: str) -> None:
        print(f"Published the Halloween prices:\n{changes}")

    changes = list_changes()
    approve_prices = ApprovalOperator(
        task_id="approve_prices",
        subject="Approve the Halloween prices?",
        body=changes,  # the Markdown the person reads
        defaults="Reject",  # taken if nobody answers within response_timeout
        response_timeout=WAIT,
    )
    approve_prices >> publish(changes)


ch17_approve_holiday_prices()

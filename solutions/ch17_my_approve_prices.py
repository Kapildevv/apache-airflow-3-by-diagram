"""X17.2 solution: ch17_my_approve_prices waits for a person before it publishes the prices.

approve_prices is an ApprovalOperator: it writes the subject and body for the Required Actions
page and waits in awaiting_input, which holds no worker slot, no pool slot and no triggerer.
"Approve" lets publish run. If nobody answers within response_timeout, the answer in defaults,
"Reject", is taken: the task is success and publish is skipped.
"""

from datetime import timedelta

from airflow.providers.standard.operators.hitl import ApprovalOperator
from airflow.sdk import dag, task

from include.bakery.holidays import price_changes_text

HOLIDAY = "2026-10-31"  # Halloween, from data/reference/holidays.csv


@dag(schedule=None, tags=["ch17"])
def ch17_my_approve_prices():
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
        body=changes,
        defaults="Reject",
        response_timeout=timedelta(seconds=90),
    )
    approve_prices >> publish(changes)


ch17_my_approve_prices()

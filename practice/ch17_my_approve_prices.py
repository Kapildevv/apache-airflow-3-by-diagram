"""X17.2 starter: ask for approval before the Halloween prices are published.

Copy this file into dags/ and keep its name: the file name is the dag_id. Fill in the TODOs
(both go in the same call). Then:

  1. Unpause and start the DAG:
       tasks airflow dags unpause ch17_my_approve_prices
       tasks airflow dags trigger ch17_my_approve_prices
     approve_prices waits in awaiting_input. Open Browse, Required Actions (or the task's
     Required Actions tab), read the three prices and answer Approve before the timeout.
  2. Read the states: publish is success.
  3. Start the DAG again and do not answer. After the timeout approve_prices is success and
     publish is skipped.
"""

from airflow.providers.standard.operators.empty import EmptyOperator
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
    # TODO 1: replace this placeholder with an ApprovalOperator named approve_prices, with the
    #         subject "Approve the Halloween prices?", the changes as its body, and "Reject" as
    #         the answer taken if nobody replies. (from airflow.providers.standard.operators.hitl
    #         import ApprovalOperator)
    # TODO 2: give it a response_timeout of 90 seconds (a timedelta), so that you can watch the
    #         timeout.
    approve_prices = EmptyOperator(task_id="approve_prices")
    approve_prices >> publish(changes)


ch17_my_approve_prices()

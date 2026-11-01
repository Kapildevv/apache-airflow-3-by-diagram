"""Capstone, milestones 4 and 5: capstone_holiday_prices asks Tobi to approve each holiday's prices before they go live.

The schedule is chapter 13's list of event dates: 06:00 New York time, three days before each
holiday in data/reference/holidays.csv (tests/test_capstone.py checks the list against the
file). Each run's logical date is its event. list_changes finds the holiday three days after the
logical date and returns the proposed price changes as Markdown; a date with no holiday three
days on skips the run. approve_prices is an ApprovalOperator (chapter 17): it waits as
awaiting_input, holding no worker slot, until a person answers Approve or Reject in Required
Actions or through the REST API. If nobody answers within response_timeout, the answer in
defaults is taken, and it is Reject, so a forgotten request never changes a price. publish stands
for the step that would change the prices at the tills; here it logs them. The events may be past
for you, so start a run by hand with an event date: `tasks airflow dags trigger
capstone_holiday_prices -l 2026-10-28T10:00:00+00:00`. Milestone 5 gives every task retries and the
failure callback tell_sam through default_args. Figure 42 and Plate 8.
"""

from datetime import timedelta

import pendulum
from airflow.providers.standard.operators.hitl import ApprovalOperator
from airflow.sdk import dag, task
from airflow.sdk.exceptions import AirflowSkipException
from airflow.timetables.events import EventsTimetable

from include.bakery.capstone import tell_sam
from include.bakery.config import TIMEZONE
from include.bakery.holidays import holiday_after, price_changes_text

# 06:00 in New York, three days before each holiday in data/reference/holidays.csv (chapter 13).
EVENT_DATES = [
    pendulum.datetime(2026, 10, 28, 6, tz=TIMEZONE),  # Halloween, 31 October
    pendulum.datetime(2026, 11, 23, 6, tz=TIMEZONE),  # Thanksgiving, 26 November
    pendulum.datetime(2026, 12, 21, 6, tz=TIMEZONE),  # Christmas Eve, 24 December
    pendulum.datetime(2026, 12, 28, 6, tz=TIMEZONE),  # New Year's Eve, 31 December
    pendulum.datetime(2027, 2, 11, 6, tz=TIMEZONE),  # Valentine's Day, 14 February
]


@dag(
    schedule=EventsTimetable(EVENT_DATES),
    catchup=False,
    default_args={"retries": 2, "retry_delay": timedelta(seconds=10), "on_failure_callback": tell_sam},
    tags=["ch20"],
)
def capstone_holiday_prices():
    @task
    def list_changes(logical_date) -> str:
        holiday = holiday_after(logical_date, days=3)
        if holiday is None:
            raise AirflowSkipException("No holiday three days after this run.")
        date, name = holiday
        return f"**{name}, {date}**\n\n{price_changes_text(date)}"

    @task
    def publish(changes: str) -> None:
        print(f"Published the prices:\n{changes}")

    changes = list_changes()
    approve_prices = ApprovalOperator(
        task_id="approve_prices",
        subject="Approve the holiday prices?",
        body=changes,  # the Markdown the person reads
        defaults="Reject",  # taken if nobody answers within response_timeout
        response_timeout=timedelta(days=2),
    )
    approve_prices >> publish(changes)


capstone_holiday_prices()

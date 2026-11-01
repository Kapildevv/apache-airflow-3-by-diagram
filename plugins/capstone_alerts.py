"""Chapter 20: the function a Deadline Alert calls when the weekly report is late.

An asynchronous deadline callback runs in the triggerer, which imports it by name, so it must be
a top-level function in a module the triggerer can import: this folder is on its path. What it
prints goes to the triggerer's log. The Airflow docs ask for a triggerer restart after such a file
changes (docker compose restart airflow-triggerer).
"""


async def report_is_late(**kwargs):
    """Say which run missed its deadline. Airflow passes `context` with `dag_run` and `deadline`."""
    run = kwargs["context"]["dag_run"]
    due = kwargs["context"]["deadline"]["deadline_time"]
    print(f"CAPSTONE REPORT LATE: {run['dag_id']} run {run['dag_run_id']} was due at {due:%H:%M:%S} UTC and is not finished")

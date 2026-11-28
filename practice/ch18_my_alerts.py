"""X18.3 starter: a failure callback, a Deadline Alert and a teardown on a load that fails and runs late on purpose.

Copy this file into dags/ and keep its name: the file name is the dag_id. Fill in the three TODOs.
Then start the DAG once and let it finish (about a minute):
  tasks airflow dags unpause ch18_my_alerts
  tasks airflow dags trigger ch18_my_alerts
Read the states of its three tasks (tasks airflow tasks states-for-dag-run ch18_my_alerts <run_id>),
the callback's line in the log of load, and the triggerer's log (tasks logs airflow-triggerer, then
Ctrl+C) for one REPORT LATE line. Deadline Alerts are experimental in Airflow 3.4.0.
"""

import time

from airflow.sdk import dag, task

from include.bakery.config import DATA_DIR

SCRATCH = DATA_DIR / "scratch" / "ch18_my_alerts.txt"  # a file that exists only while the load runs


# TODO 1: write a function tell_me(context) that prints one line starting with MY LOAD FAILED and
#         naming the task (context["ti"].task_id), and pass it to load as on_failure_callback.
#
# TODO 2: give the DAG a Deadline Alert: 30 seconds after the run is queued, call report_is_late from
#         plugins/ch18_alerts.py as an AsyncCallback. (from airflow.sdk import AsyncCallback,
#         DeadlineAlert, DeadlineReference; from ch18_alerts import report_is_late; timedelta)
@dag(schedule=None, tags=["ch18"])
def ch18_my_alerts():
    # TODO 3: make open_scratch a setup task and remove_scratch its teardown, so the file is
    #         removed even though load fails.
    @task
    def open_scratch() -> None:
        SCRATCH.parent.mkdir(parents=True, exist_ok=True)
        SCRATCH.write_text("loading\n", encoding="utf-8")

    @task
    def load() -> None:
        time.sleep(45)  # later than the 30 seconds the alert allows
        raise ValueError("planned failure")

    @task
    def remove_scratch() -> None:
        SCRATCH.unlink(missing_ok=True)
        print("Removed the scratch file")

    open_scratch() >> load() >> remove_scratch()


ch18_my_alerts()

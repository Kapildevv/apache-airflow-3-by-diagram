"""X8.1 starter: write ch08_my_shop_revenue, a DAG that passes three paths and a total.

Copy this file into dags/ and keep its name: the file name is the dag_id.
Fill in the TODOs, save, and run it with

    tasks airflow dags test ch08_my_shop_revenue 2026-09-08

The run should end in state=success. add_up prints riverside: 583.05,
market_street: 733.70 and old_mill: 332.85, and report prints 1,649.60. The
starter already loads, so Airflow lists it (with no tasks) while you work.
Then trigger the DAG from the web page and find its XComs.
"""

from decimal import Decimal  # noqa: F401

from airflow.sdk import dag, task  # noqa: F401

# TODO 1: import PythonOperator from the provider that holds it.
from include.bakery.tills import file_revenue, till_files  # noqa: F401

DAY = "2026-09-08"  # chapters 6 to 8 use this one date


# TODO 2: write print_revenue(ti). It pulls the total that add_up returned with
#         ti.xcom_pull(task_ids=...) and prints "Revenue for <DAY>: 1,649.60"
#         (Decimal(total) formatted with a thousands separator and two decimals).


@dag(schedule=None, tags=["ch08"])
def ch08_my_shop_revenue():
    # TODO 3: find_till_files, a @task with multiple_outputs=True that returns a
    #         dict of the shop's name (path.stem) to the path of its till file,
    #         as text, for every file till_files(DAY) lists.
    # TODO 4: add_up(riverside, market_street, old_mill), a @task that gives each
    #         path to file_revenue, prints "<shop>: <revenue with two decimals>"
    #         and returns the total as text with two decimals.
    # TODO 5: call find_till_files(), then add_up with files["riverside"],
    #         files["market_street"] and files["old_mill"].
    # TODO 6: report, a PythonOperator that calls print_revenue, and the arrow
    #         from add_up to it (pulling a value draws no arrow by itself).
    pass


ch08_my_shop_revenue()

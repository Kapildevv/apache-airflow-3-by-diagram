"""X10.1 starter: turn the loop in ch10_my_map_shop_files into one mapped task.

Copy this file into dags/ and keep its name: the file name is the dag_id.
As written it already works: load_all is one task that opens every file in a
for loop, so you always get one task instance, whatever came in. Fill in the
TODOs so the load is written for a single file and Airflow makes one task
instance for each path, then run

    tasks airflow dags test ch10_my_map_shop_files 2026-09-08
    tasks airflow dags test ch10_my_map_shop_files 2026-09-23

The first run should end with three load_file instances (map index 0 to 2) and
"Revenue for 2026-09-08 from 3 till files: 1,649.60". The second should end
with two instances and "from 2 till files: 1,398.90". Then switch the DAG on,
trigger it from the web page and find the instances' map indexes in the Grid view.
"""

from decimal import Decimal
from pathlib import Path

from airflow.sdk import dag, task

from include.bakery.tills import file_revenue, till_files


@dag(schedule=None, tags=["ch10"])
def ch10_my_map_shop_files():
    @task
    def find_files(logical_date) -> list[str]:
        day = f"{logical_date:%Y-%m-%d}"
        paths = [str(path) for path in till_files(day)]
        print(f"{len(paths)} till files for {day}")
        return paths

    # TODO 1: rewrite this task as load_file(path: str, places: int) -> str. It
    #         loads ONE file: it gives path to file_revenue, prints
    #         "<shop>: <revenue with places decimals>" (the shop is Path(path).stem)
    #         and returns the revenue as text with places decimals.
    @task
    def load_all(paths: list[str]) -> list[str]:
        amounts = []
        for path in paths:
            revenue = file_revenue(path)
            print(f"{Path(path).stem}: {revenue:.2f}")
            amounts.append(f"{revenue:.2f}")
        return amounts

    @task
    def add_up(amounts, logical_date) -> None:
        amounts = list(amounts)
        total = sum((Decimal(amount) for amount in amounts), Decimal(0))
        print(f"Revenue for {logical_date:%Y-%m-%d} from {len(amounts)} till files: {total:,.2f}")

    files = find_files()
    # TODO 2: call load_file with .partial(places=2).expand(path=files) instead.
    amounts = load_all(files)
    add_up(amounts)


ch10_my_map_shop_files()

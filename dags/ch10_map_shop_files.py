"""Chapter 10: one load task for each till file that arrived, decided when the run gets there.

Maren wants the revenue of whatever files came in overnight. find_files lists the
run's date folder and returns the paths (a logical_date parameter, as in chapter 9).
load_file is written once and mapped over that list: .expand(path=...) makes one
task instance per path, with map index 0, 1, 2 ... in the order of the list, and
.partial(places=2) fixes the argument every instance shares. add_up receives the
instances' results as one lazy sequence and prints the total with the number of
files behind it. An empty list makes the mapped task skipped, and so add_up.
Run it with `airflow dags test ch10_map_shop_files <date>`. Figure 23.
"""

from decimal import Decimal
from pathlib import Path

from airflow.sdk import dag, task

from include.bakery.tills import file_revenue, till_files


@dag(schedule=None, tags=["ch10"])
def ch10_map_shop_files():
    @task
    def find_files(logical_date) -> list[str]:
        day = f"{logical_date:%Y-%m-%d}"
        paths = [str(path) for path in till_files(day)]
        print(f"{len(paths)} till files for {day}")
        return paths

    @task
    def load_file(path: str, places: int) -> str:
        revenue = file_revenue(path)
        print(f"{Path(path).stem}: {revenue:.{places}f}")
        return f"{revenue:.{places}f}"

    @task
    def add_up(amounts, logical_date) -> None:
        amounts = list(amounts)
        total = sum((Decimal(amount) for amount in amounts), Decimal(0))
        print(f"Revenue for {logical_date:%Y-%m-%d} from {len(amounts)} till files: {total:,.2f}")

    files = find_files()
    amounts = load_file.partial(places=2).expand(path=files)
    add_up(amounts)


ch10_map_shop_files()

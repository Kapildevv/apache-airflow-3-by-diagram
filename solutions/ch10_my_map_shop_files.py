"""X10.1 solution: ch10_my_map_shop_files maps one load over the files that arrived.

Run it with

    tasks airflow dags test ch10_my_map_shop_files 2026-09-08

load_file is written for one file. .expand(path=files) makes one task instance for
each path in the list find_files returned, with map index 0, 1, 2 in the order of
that list (the file names sorted: market_street, old_mill, riverside), and
.partial(places=2) gives every instance the same places. The list is read when the
run reaches load_file, so 2026-09-08 gives three instances and 2026-09-23, with Old
Mill's file late, gives two. add_up receives the results as a lazy sequence, so it
turns it into a list before it counts. The totals are 1,649.60 and 1,398.90.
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


ch10_my_map_shop_files()

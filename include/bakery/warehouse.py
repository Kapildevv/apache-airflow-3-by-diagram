"""Write to and read from the bakery's warehouse through the bakery_warehouse connection."""

from decimal import Decimal

from airflow.providers.postgres.hooks.postgres import PostgresHook

from include.bakery.config import WAREHOUSE_CONN_ID

INSERT_SALES_LINE = """
INSERT INTO sales_lines (sale_id, sold_at, shop_id, product_id, quantity, unit_price)
VALUES (%s, %s, %s, %s, %s, %s)
ON CONFLICT (sale_id) DO NOTHING
"""


def insert_sales_lines(lines: list[tuple]) -> int:
    """Insert sales lines; a line whose sale_id is already stored is skipped.

    Returns how many lines were new.
    """
    hook = PostgresHook(postgres_conn_id=WAREHOUSE_CONN_ID)
    connection = hook.get_conn()
    try:
        with connection, connection.cursor() as cursor:  # saved together, or not at all
            cursor.executemany(INSERT_SALES_LINE, lines)
            return cursor.rowcount
    finally:
        connection.close()


def count_warehouse_lines(day: str) -> int:
    """How many sales lines the warehouse holds for one day, as 'YYYY-MM-DD'."""
    hook = PostgresHook(postgres_conn_id=WAREHOUSE_CONN_ID)
    sql = "SELECT count(*) FROM sales_lines WHERE DATE(sold_at) = %s"
    return hook.get_first(sql, parameters=(day,))[0]


REBUILD_DAY = [
    "DELETE FROM sales_daily WHERE sale_date = %(day)s",
    """
    INSERT INTO sales_daily (sale_date, shop_id, lines, revenue)
    SELECT DATE(sold_at), shop_id, count(*), sum(quantity * unit_price)
    FROM sales_lines
    WHERE DATE(sold_at) = %(day)s
    GROUP BY DATE(sold_at), shop_id
    """,
]


def rebuild_sales_daily(day: str) -> None:
    """Rebuild one day of sales_daily ('YYYY-MM-DD') from sales_lines: delete it, then insert it.

    Both statements are saved together, and running it again gives the same rows.
    """
    PostgresHook(postgres_conn_id=WAREHOUSE_CONN_ID).run(REBUILD_DAY, parameters={"day": day})


def day_totals(day: str) -> tuple[int, Decimal]:
    """How many shops sales_daily holds for one day ('YYYY-MM-DD'), and their revenue."""
    sql = "SELECT count(*), coalesce(sum(revenue), 0) FROM sales_daily WHERE sale_date = %s"
    shops, revenue = PostgresHook(postgres_conn_id=WAREHOUSE_CONN_ID).get_first(sql, parameters=(day,))
    return int(shops), revenue

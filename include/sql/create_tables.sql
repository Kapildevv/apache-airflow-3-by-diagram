-- The bakery's two warehouse tables. Safe to run twice: each statement
-- creates its table only when the table does not exist yet.

CREATE TABLE IF NOT EXISTS sales_lines (
    sale_id    TEXT PRIMARY KEY,
    sold_at    TIMESTAMP     NOT NULL,
    shop_id    TEXT          NOT NULL,
    product_id TEXT          NOT NULL,
    quantity   INTEGER       NOT NULL,
    unit_price NUMERIC(6, 2) NOT NULL
);

CREATE TABLE IF NOT EXISTS sales_daily (
    sale_date DATE           NOT NULL,
    shop_id   TEXT           NOT NULL,
    lines     INTEGER        NOT NULL,
    revenue   NUMERIC(10, 2) NOT NULL,
    PRIMARY KEY (sale_date, shop_id)
);

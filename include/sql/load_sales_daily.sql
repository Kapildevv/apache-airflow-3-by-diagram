-- Rebuild one day of sales_daily from sales_lines.
-- The run's data interval names the day, and the first statement deletes that day's
-- rows, so running the file again gives the same rows (delete-then-insert).

DELETE FROM sales_daily
WHERE sale_date = '{{ data_interval_start | ds }}';

INSERT INTO sales_daily (sale_date, shop_id, lines, revenue)
SELECT DATE(sold_at), shop_id, count(*), sum(quantity * unit_price)
FROM sales_lines
WHERE sold_at >= '{{ data_interval_start | ds }}'
  AND sold_at <  '{{ data_interval_end | ds }}'
GROUP BY DATE(sold_at), shop_id;

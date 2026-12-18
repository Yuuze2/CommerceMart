WITH totals AS (
  SELECT shop_id, pay_month AS period, product_id, product_name, SUM(paid_amount) AS sales
  FROM dwd_pay GROUP BY shop_id, pay_month, product_id, product_name
)
SELECT *, ROW_NUMBER() OVER (PARTITION BY shop_id,period ORDER BY sales DESC, product_name, product_id) AS position
FROM totals

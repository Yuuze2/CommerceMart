WITH base AS (
  SELECT m.*, s.name AS shop_name,
         LAG(m.sales) OVER (PARTITION BY m.shop_id,m.category ORDER BY m.period) AS previous_sales
  FROM dws_month m JOIN ods_shops s ON m.shop_id=s.id
)
SELECT *, CAST(sales-refund_amount AS DECIMAL(24,2)) AS net_sales,
       CAST(sales/NULLIF(paid_orders,0) AS DECIMAL(24,2)) AS average_order,
       CAST(CAST(refunded_orders AS DECIMAL(18,6))/NULLIF(paid_orders,0) AS DECIMAL(16,6)) AS refund_rate,
       CAST((sales-previous_sales)/NULLIF(previous_sales,0) AS DECIMAL(20,6)) AS growth_rate
FROM base

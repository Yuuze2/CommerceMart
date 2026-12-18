-- A payment belongs to exactly one cohort. Multiple refunds are collapsed for the flag only.
WITH flags AS (
  SELECT DISTINCT shop_id, item_id FROM dwd_refund WHERE pay_month IN (SELECT period FROM dirty)
), paid AS (
  SELECT p.shop_id, p.pay_month AS period, p.category, SUM(p.paid_amount) AS sales,
         COUNT(DISTINCT p.order_id) AS paid_orders, SUM(p.quantity) AS units,
         COUNT(DISTINCT CASE WHEN f.item_id IS NOT NULL THEN p.order_id END) AS refunded_orders
  FROM dwd_pay p LEFT JOIN flags f ON p.shop_id=f.shop_id AND p.item_id=f.item_id
  WHERE p.pay_month IN (SELECT period FROM dirty)
  GROUP BY p.shop_id, p.pay_month, GROUPING SETS ((p.category),())
), cash AS (
  SELECT shop_id, refund_month AS period, category, SUM(amount) AS refund_amount,
         COUNT(DISTINCT refund_no) AS refund_count
  FROM dwd_refund WHERE refund_month IN (SELECT period FROM dirty)
  GROUP BY shop_id, refund_month, GROUPING SETS ((category),())
), dims AS (
  SELECT DISTINCT shop_id, category FROM ods_products
  UNION ALL SELECT id AS shop_id, CAST(NULL AS STRING) AS category FROM ods_shops
)
SELECT d.shop_id, d.category, t.period, COALESCE(p.sales, 0.00) AS sales,
       COALESCE(p.paid_orders,0) AS paid_orders, COALESCE(p.units,0) AS units,
       COALESCE(p.refunded_orders,0) AS refunded_orders,
       COALESCE(c.refund_amount,0.00) AS refund_amount, COALESCE(c.refund_count,0) AS refund_count
FROM dims d CROSS JOIN dirty t
LEFT JOIN paid p ON d.shop_id=p.shop_id AND d.category <=> p.category AND t.period=p.period
LEFT JOIN cash c ON d.shop_id=c.shop_id AND d.category <=> c.category AND t.period=c.period

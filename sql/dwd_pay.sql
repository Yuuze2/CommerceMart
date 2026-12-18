-- One row per paid item. paid_amount is already the line total.
SELECT i.shop_id, o.id AS order_id, i.id AS item_id, i.product_id, p.name AS product_name,
       p.category, o.paid_at, i.quantity, i.paid_amount, date_format(o.paid_at,'yyyy-MM') AS pay_month
FROM ods_order_items i
JOIN ods_orders o ON o.shop_id=i.shop_id AND o.id=i.order_id
JOIN ods_products p ON p.shop_id=i.shop_id AND p.id=i.product_id
WHERE o.status='PAID' AND o.paid_at < TIMESTAMP '2026-11-14 00:00:00'

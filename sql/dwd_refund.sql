-- One row per successful refund per item. Keep both time axes for backfills.
SELECT r.shop_id, r.refund_no, p.item_id, p.order_id, p.category, p.pay_month,
       r.amount, r.succeeded_at, date_format(r.succeeded_at,'yyyy-MM') AS refund_month
FROM valid_refunds r
JOIN dwd_pay p ON p.shop_id=r.shop_id AND p.item_id=r.order_item_id

"""Independent Spark queries run against marts, compared with stored MySQL outputs."""

import json
from decimal import Decimal

from src.warehouse import ROOT

OCT = " FROM ads_kpi WHERE shop_id=1 AND period='2026-10' AND category IS NULL"
CAT = " FROM ads_kpi WHERE shop_id=1 AND period='2026-10' AND category IS NOT NULL"
HISTORY = " FROM ads_kpi WHERE shop_id=1 AND category IS NULL AND period BETWEEN '2026-05' AND '2026-10'"
NOV = " FROM dwd_pay WHERE shop_id=1 AND paid_at>='2026-11-01' AND paid_at<'2026-11-13'"
QUERIES = {
    "Q01": "SELECT sales" + OCT,
    "Q02": "SELECT paid_orders" + OCT,
    "Q03": "SELECT average_order" + OCT,
    "Q04": "SELECT category,sales" + CAT,
    "Q05": "SELECT refund_amount" + OCT,
    "Q06": "SELECT refund_rate" + OCT,
    "Q07": "SELECT period AS month,sales" + HISTORY,
    "Q08": "SELECT period AS month,paid_orders" + HISTORY,
    "Q09": "SELECT product_name,sales FROM ads_product WHERE shop_id=1 AND period='2026-10' AND position<=5 ORDER BY position",
    "Q10": "SELECT category,paid_orders" + CAT + " AND paid_orders>0",
    "Q11": "SELECT net_sales" + OCT,
    "Q12": "SELECT period AS month,sales" + HISTORY + " AND period>='2026-09'",
    "Q13": "SELECT COUNT(DISTINCT order_id) AS paid_orders" + NOV,
    "Q14": "SELECT ROUND(SUM(paid_amount)/NULLIF(COUNT(DISTINCT order_id),0),2) AS average_order" + NOV,
    "Q15": "SELECT category,refund_amount" + CAT + " AND refund_count>0",
    "Q16": "SELECT refund_count" + OCT,
    "Q17": "SELECT category,units" + CAT + " AND paid_orders>0",
    "Q18": "SELECT growth_rate" + OCT,
    "Q19": "SELECT sales" + CAT + " AND category='新品'",
    "Q20": "SELECT category,refund_rate" + CAT + " AND paid_orders>0",
}


def canon(rows, ordered):
    def value(k, v):
        if v is None or k in ("month", "category", "product_name"):
            return v
        return Decimal(str(v))

    result = [tuple((k, value(k, v)) for k, v in sorted(row.items())) for row in rows]
    return result if ordered else sorted(result, key=repr)


def validate(spark, output):
    cases = json.loads((ROOT / "data/expected.json").read_text(encoding="utf-8"))
    if len(cases) != 20 or {r["id"] for r in cases} != set(QUERIES):
        raise ValueError("expected 20 unique queries")
    for row in cases:
        qid = row["id"]
        query = QUERIES[qid]
        row["query"] = query
        row["actual"] = [r.asDict() for r in spark.sql(query).toLocalIterator()]
        row["matched"] = canon(row["actual"], qid == "Q09") == canon(row["expected"], qid == "Q09")
        if not row["matched"]:
            print("Mismatch:", row, flush=True)
    output.write_text(json.dumps(cases, ensure_ascii=False, indent=2, default=str) + "\n", encoding="utf-8")
    count = sum(r["matched"] for r in cases)
    print(f"{count}/20 queries matched")
    if count != len(cases):
        raise AssertionError("see checks.json")

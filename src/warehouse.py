"""Build a versioned local warehouse. All dates use the fixed teaching snapshot."""

import json
import time
from hashlib import sha256
from pathlib import Path
from uuid import uuid4

from pyspark.sql import functions as F
from pyspark.sql.types import StructType

from src.readers.csv_reader import read_csv
from src.transformations.bronze import prepare_bronze

ROOT = Path(__file__).resolve().parents[1]
SCHEMAS = {
    "shops": "id INT, name STRING",
    "products": "id BIGINT, shop_id INT, name STRING, category STRING, price DECIMAL(12,2)",
    "orders": "id BIGINT, shop_id INT, status STRING, created_at TIMESTAMP, paid_at TIMESTAMP",
    "order_items": "id BIGINT, shop_id INT, order_id BIGINT, product_id BIGINT, quantity INT, paid_amount DECIMAL(12,2)",
    "refunds": "id BIGINT, refund_no STRING, shop_id INT, order_item_id BIGINT, status STRING, amount DECIMAL(12,2), succeeded_at TIMESTAMP",
}
PERIODS = [f"2026-{i:02d}" for i in range(5, 12)]
CUT = "2026-11-14 00:00:00"


def sql(spark, name):
    return spark.sql((ROOT / "sql" / f"{name}.sql").read_text(encoding="utf-8"))


def persist(spark, df, dest, table, partition=None):
    """Publish only into a fresh run directory. Read back to avoid repeated computation."""
    path = str(dest / table)
    writer = df.write.mode("errorifexists")
    if partition:
        writer = writer.partitionBy(partition)
    writer.parquet(path)
    saved = spark.read.parquet(path)
    saved.createOrReplaceTempView(table)
    return saved


def expand(spark, df, name, copies):
    if name in ("shops", "products") or copies == 1:
        return df
    # Duplicate complete transactions, never dimension members. ids in this fixture are < 1e6.
    numbers = spark.range(copies).selectExpr("id as replica")
    df = numbers.crossJoin(F.broadcast(df))
    for key in ("id", "order_id", "order_item_id"):
        if key in df.columns:
            df = df.withColumn(key, F.col(key) + F.col("replica") * 1000000)
    if name == "refunds":
        df = df.withColumn("refund_no", F.concat_ws("-", "replica", "refund_no"))
    return df.drop("replica")


def require_empty(spark, query, error):
    if spark.sql(query).limit(1).count():
        raise ValueError(error)


def check_ods(spark):
    for name, schema in SCHEMAS.items():
        required = [
            k.split()[0] for k in schema.split(", ") if k.split()[0] not in ("paid_at", "succeeded_at")
        ]
        invalid = " OR ".join(k + " IS NULL" for k in required)
        require_empty(spark, f"SELECT 1 FROM ods_{name} WHERE {invalid}", f"null in {name}")
        require_empty(
            spark, f"SELECT id FROM ods_{name} GROUP BY id HAVING COUNT(*)>1", f"duplicate id in {name}"
        )
    checks = [
        ("SELECT 1 FROM ods_products p LEFT ANTI JOIN ods_shops s ON p.shop_id=s.id", "product shop"),
        ("SELECT 1 FROM ods_orders o LEFT ANTI JOIN ods_shops s ON o.shop_id=s.id", "order shop"),
        (
            "SELECT 1 FROM ods_order_items i LEFT ANTI JOIN ods_orders o ON i.shop_id=o.shop_id AND i.order_id=o.id",
            "item order",
        ),
        (
            "SELECT 1 FROM ods_order_items i LEFT ANTI JOIN ods_products p ON i.shop_id=p.shop_id AND i.product_id=p.id",
            "item product",
        ),
        ("SELECT 1 FROM ods_order_items WHERE paid_amount<0 OR quantity<=0", "invalid item"),
        (
            "SELECT 1 FROM ods_orders WHERE status='PAID' AND (paid_at IS NULL OR paid_at < '2026-05-01')",
            "paid_at",
        ),
        (
            "SELECT 1 FROM ods_refunds WHERE status='SUCCESS' AND (succeeded_at IS NULL OR amount<=0)",
            "refund input",
        ),
    ]
    for query, msg in checks:
        require_empty(spark, query, msg)


def dirty_months(spark, old, dim_hash):
    """Compare old and new facts in both directions, including deletes."""
    if old is None or json.loads((old / "manifest.json").read_text())["dim_hash"] != dim_hash:
        return PERIODS.copy()
    changed = set()
    for name, fields in [("dwd_pay", ["pay_month"]), ("dwd_refund", ["pay_month", "refund_month"])]:
        current = spark.table(name)
        prior = spark.read.parquet(str(old / name)).select(*current.columns)
        delta = current.exceptAll(prior).unionByName(prior.exceptAll(current))
        touched = delta.select(F.explode(F.array(*fields)).alias("period")).distinct()
        changed.update(r.period for r in touched.toLocalIterator())
    return sorted(changed)


def build(spark, out, data=ROOT / "data", copies=1, incremental=False, check=False):
    start = time.monotonic()
    if copies < 1:
        raise ValueError("copies must be positive")
    out, data = Path(out).resolve(), Path(data).resolve()
    pointer = out / "CURRENT"
    prev = out / pointer.read_text().strip() if incremental and pointer.is_file() else None
    dest = out / ("run-" + uuid4().hex)
    dest.mkdir(parents=True)
    counts = {}
    for name, schema in SCHEMAS.items():
        frame = read_csv(
            spark,
            data / f"{name}.csv",
            StructType.fromDDL(schema),
            {"timestampFormat": "yyyy-MM-dd HH:mm:ss", "multiLine": "false"},
        )
        counts[name] = persist(spark, expand(spark, frame, name, copies), dest, "ods_" + name).count()
    check_ods(spark)
    pay = persist(spark, sql(spark, "dwd_pay"), dest, "dwd_pay")
    valid = spark.table("ods_refunds").where((F.col("status") == "SUCCESS") & (F.col("succeeded_at") < CUT))
    valid_count = valid.count()
    latest = prepare_bronze(valid, keys=["shop_id", "order_item_id", "refund_no"], sequence_by=["id"])
    latest.createOrReplaceTempView("valid_refunds")
    require_empty(
        spark,
        """SELECT 1 FROM valid_refunds r LEFT JOIN dwd_pay p
        ON r.shop_id=p.shop_id AND r.order_item_id=p.item_id
        WHERE p.item_id IS NULL OR r.succeeded_at < p.paid_at""",
        "unmatched or early refund",
    )
    refunds = persist(spark, sql(spark, "dwd_refund"), dest, "dwd_refund")
    require_empty(
        spark,
        """SELECT r.item_id FROM dwd_refund r JOIN dwd_pay p
        ON p.item_id=r.item_id AND p.shop_id=r.shop_id
        GROUP BY r.item_id,r.shop_id HAVING SUM(r.amount)>MAX(p.paid_amount)""",
        "over-refund",
    )
    dim_hash = sha256((data / "shops.csv").read_bytes() + (data / "products.csv").read_bytes()).hexdigest()
    dirty = dirty_months(spark, prev, dim_hash)
    if dirty:
        spark.sql(
            "SELECT explode(array(" + ",".join(f"'{p}'" for p in dirty) + ")) period"
        ).createOrReplaceTempView("dirty")
        dws = sql(spark, "dws_month")
    if prev and dirty != PERIODS:
        old = spark.read.parquet(str(prev / "dws_month"))
        dws = old.where(~F.col("period").isin(dirty)).unionByName(dws) if dirty else old
    persist(spark, dws, dest, "dws_month", "period")
    # ADS is recomputed to propagate changes to the following month's growth rate.
    kpi = persist(spark, sql(spark, "ads_kpi"), dest, "ads_kpi", "period")
    persist(spark, sql(spark, "ads_product"), dest, "ads_product", "period")
    require_empty(
        spark,
        """SELECT 1 FROM ads_kpi WHERE refunded_orders > paid_orders OR
          (paid_orders=0 AND (average_order IS NOT NULL OR refund_rate IS NOT NULL))""",
        "KPI invariant",
    )
    require_empty(
        spark,
        """SELECT shop_id FROM ads_kpi GROUP BY shop_id,period HAVING
        SUM(IF(category IS NULL,sales,-sales)) <> 0 OR
        SUM(IF(category IS NULL,refund_amount,-refund_amount)) <> 0""",
        "shop totals mismatch",
    )
    totals = (
        kpi.where("category IS NULL")
        .agg(F.sum("sales"), F.sum("refund_amount"), F.sum("paid_orders"))
        .first()
    )
    if (
        totals[0] != (pay.agg(F.sum("paid_amount")).first()[0] or 0)
        or totals[1] != (refunds.agg(F.sum("amount")).first()[0] or 0)
        or totals[2] != pay.select("shop_id", "order_id").distinct().count()
    ):
        raise ValueError("DWD / ADS reconciliation failed")
    n_refunds = refunds.count()
    stats = dict(
        spark=spark.version,
        copies=copies,
        input_rows=counts,
        paid_items=pay.count(),
        paid_orders=totals[2],
        sales=str(totals[0]),
        refund_amount=str(totals[1]),
        successful_inputs=valid_count,
        refund_facts=n_refunds,
        duplicates_removed=valid_count - n_refunds,
        dws_recomputed=dirty,
        dim_hash=dim_hash,
        elapsed_seconds=round(time.monotonic() - start, 2),
    )
    (dest / "manifest.json").write_text(json.dumps(stats, indent=2) + "\n")
    if check:
        from src.validate import validate

        validate(spark, dest / "checks.json")
    tmp = out / (dest.name + ".tmp")
    tmp.write_text(dest.name + "\n")
    tmp.replace(pointer)
    return stats

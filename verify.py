"""Run the reproducible SQL, backfill and rollback checks in an isolated directory."""

import argparse
import json
import shutil
import tempfile
from decimal import Decimal
from pathlib import Path

from report import render
from src.spark.session import create_spark_session
from src.warehouse import ROOT, build


def snapshot(spark):
    """Only read the small monthly result tables, never the raw transaction data."""
    return {
        t: [row.asDict() for row in spark.table(t).orderBy(*spark.table(t).columns).toLocalIterator()]
        for t in ("dws_month", "ads_kpi", "ads_product")
    }


def summary(rows, period):
    return next(
        r for r in rows["ads_kpi"] if r["shop_id"] == 1 and r["category"] is None and r["period"] == period
    )


def expect(condition, label):
    if not condition:
        raise AssertionError(label)
    print("PASS", label, flush=True)


def verify(spark, temp, reports, copies):
    data, out = temp / "data", temp / "warehouse"
    shutil.copytree(ROOT / "data", data)
    reports.mkdir(exist_ok=True, parents=True)
    first = build(spark, out, data, check=True)
    baseline = snapshot(spark)
    current = out / (out / "CURRENT").read_text().strip()
    shutil.copyfile(current / "checks.json", reports / "checks.json")
    expect(
        (first["successful_inputs"], first["refund_facts"], first["duplicates_removed"]) == (156, 120, 36),
        "refund deduplication",
    )
    # Item 3 was paid on May 2. Refund it twice in June and resend the first event.
    with (data / "refunds.csv").open("a", encoding="utf-8") as f:
        f.write(
            "205,LATE-A,1,3,SUCCESS,3.25,2026-06-01 09:00:00\n"
            "206,LATE-A,1,3,SUCCESS,3.25,2026-06-01 09:00:00\n"
            "207,LATE-B,1,3,SUCCESS,2.00,2026-06-02 09:00:00\n"
        )
    late = build(spark, out, data, incremental=True)
    after = snapshot(spark)
    may_before, may_after = [summary(r, "2026-05") for r in (baseline, after)]
    june_before, june_after = [summary(r, "2026-06") for r in (baseline, after)]
    expect(late["dws_recomputed"] == ["2026-05", "2026-06"], "only May and June recomputed in DWS")
    expect(
        may_after["refunded_orders"] == may_before["refunded_orders"] + 1
        and may_before["sales"] == may_after["sales"]
        and may_before["refund_amount"] == may_after["refund_amount"],
        "one more May order refunded, unchanged May sales and cash refunds",
    )
    expect(
        june_after["refund_amount"] - june_before["refund_amount"] == Decimal("5.25")
        and june_after["refund_count"] == june_before["refund_count"] + 2
        and june_after["refunded_orders"] == june_before["refunded_orders"],
        "June cash increases only once per refund number",
    )
    full = build(spark, temp / "full", data)
    expect(after == snapshot(spark), "incremental and full DWS and ADS results identical")
    repeat = build(spark, out, data, incremental=True)
    expect(not repeat["dws_recomputed"] and after == snapshot(spark), "no duplicate results on rerun")
    shutil.copyfile(ROOT / "data" / "refunds.csv", data / "refunds.csv")
    reverted = build(spark, out, data, incremental=True)
    expect(
        reverted["dws_recomputed"] == ["2026-05", "2026-06"] and baseline == snapshot(spark),
        "deleted refunds reconciled",
    )
    before = (out / "CURRENT").read_text()
    with (data / "refunds.csv").open("a", encoding="utf-8") as f:
        f.write("205,OVER,1,3,SUCCESS,25.00,2026-06-01 09:00:00\n")
    try:
        build(spark, out, data, incremental=True)
    except ValueError as exc:
        expect(
            str(exc) == "over-refund" and before == (out / "CURRENT").read_text(),
            "over-refund rejected before publish",
        )
    else:
        raise AssertionError("expected over-refund rejection")
    report = {
        "baseline": first,
        "late": late,
        "full": full,
        "repeat": repeat,
        "reverted": reverted,
        "comparison": {
            "may_before": may_before,
            "may_after": may_after,
            "june_before": june_before,
            "june_after": june_after,
        },
        "incremental_equals_full": True,
        "rerun_stable": True,
        "deletion_restores_baseline": True,
        "over_refund_blocked": True,
    }
    if copies > 1:
        scale = build(spark, temp / "scale", ROOT / "data", copies=copies)
        for metric in (
            "paid_items",
            "paid_orders",
            "sales",
            "refund_amount",
            "duplicates_removed",
            "refund_facts",
        ):
            expect(Decimal(scale[metric]) == copies * Decimal(first[metric]), f"{metric} scales by {copies}")
        report["scaled"] = scale
    (reports / "verification.json").write_text(
        json.dumps(report, indent=2, ensure_ascii=False, default=str) + "\n", encoding="utf-8"
    )
    (reports / "sample_kpi.json").write_text(
        json.dumps(baseline["ads_kpi"], indent=2, ensure_ascii=False, default=str) + "\n", encoding="utf-8"
    )
    render(reports)
    print("All checks passed.", flush=True)


if __name__ == "__main__":
    parser = argparse.ArgumentParser()
    parser.add_argument("--copies", type=int, default=1)
    parser.add_argument("--reports", type=Path, default=ROOT / "reports")
    args = parser.parse_args()
    if args.copies < 1:
        parser.error("--copies must be positive")
    spark = create_spark_session()
    try:
        with tempfile.TemporaryDirectory(dir=ROOT) as tmp:
            verify(spark, Path(tmp), args.reports, args.copies)
    finally:
        spark.stop()

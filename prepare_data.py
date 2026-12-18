"""Convert the five synthetic tables and stored SQL expectations from CommerceInsight."""

import csv
import json
import re
import sys
from decimal import ROUND_HALF_UP, Decimal
from pathlib import Path

HEADERS = {
    "shops": "id,name",
    "products": "id,shop_id,name,category,price",
    "orders": "id,shop_id,status,created_at,paid_at",
    "order_items": "id,shop_id,order_id,product_id,quantity,paid_amount",
    "refunds": "id,refund_no,shop_id,order_item_id,status,amount,succeeded_at",
}


def export(source, out):
    out.mkdir(exist_ok=True, parents=True)
    rows = {name: [] for name in HEADERS}
    for line in (source / "database/02-seed.sql").read_text(encoding="utf-8").splitlines():
        if not line.startswith("INSERT"):
            continue
        # Parse seed literals only. Never execute downloaded SQL.
        match = re.fullmatch(r"INSERT INTO (\w+) VALUES \((.+)\);", line)
        if not match:
            raise ValueError(line[:80])
        name, values = match.groups()
        fields = next(csv.reader([values], quotechar="'"))
        header = HEADERS[name].split(",")
        if len(header) != len(fields):
            raise ValueError(name)
        for i, key in enumerate(header):
            if fields[i] == "NULL":
                fields[i] = ""
            elif key in ("paid_amount", "amount", "price"):
                fields[i] = str(Decimal(fields[i]).quantize(Decimal("0.01"), rounding=ROUND_HALF_UP))
        rows[name].append(fields)
    for table, records in rows.items():
        with (out / f"{table}.csv").open("w", newline="", encoding="utf-8") as f:
            writer = csv.writer(f, lineterminator="\n")
            writer.writerow(HEADERS[table].split(","))
            writer.writerows(records)
        print(table, len(records))
    results = json.loads((source / "evaluation/final-results.json").read_text(encoding="utf-8"))
    cases = [{k: row[k] for k in ("id", "question", "expected")} for row in results["cases"]]
    (out / "expected.json").write_text(
        json.dumps(cases, ensure_ascii=False, indent=2) + "\n", encoding="utf-8"
    )


if __name__ == "__main__":
    export(Path(sys.argv[1]), Path(sys.argv[2]) if len(sys.argv) > 2 else Path("data"))

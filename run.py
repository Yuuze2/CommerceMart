import argparse
import json
from pathlib import Path

from src.spark.session import create_spark_session
from src.warehouse import ROOT, build


def main():
    parser = argparse.ArgumentParser(description="Build the CommerceInsight teaching warehouse")
    parser.add_argument("--out", type=Path, default=ROOT / "warehouse")
    parser.add_argument("--data", type=Path, default=ROOT / "data")
    parser.add_argument("--copies", type=int, default=1)
    parser.add_argument("--incremental", action="store_true")
    parser.add_argument(
        "--check", action="store_true", help="compare original fixture with 20 stored MySQL results"
    )
    args = parser.parse_args()
    if args.check and args.copies != 1:
        parser.error("--check uses the original fixture only")
    spark = create_spark_session()
    try:
        stats = build(spark, args.out, args.data, args.copies, args.incremental, args.check)
        print(json.dumps(stats, indent=2), flush=True)
    finally:
        spark.stop()


if __name__ == "__main__":
    main()

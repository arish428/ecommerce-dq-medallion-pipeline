"""Command-line entry point used locally and by the Airflow DAG.

python -m medallion.run --layer all
python -m medallion.run --layer bronze|silver|gold|dq_gate
"""

import argparse
import json
import logging
import sys
import uuid
from pathlib import Path

from .bronze import run_bronze
from .dq_engine import load_rules
from .gold import run_gold
from .paths import Paths
from .silver import run_silver
from .spark import get_spark

log = logging.getLogger("medallion")


def dq_gate(paths: Paths, max_error_rate: float) -> None:
    """Fail the run if any error-severity rule exceeds the allowed failure rate."""
    metrics = json.loads((paths.dq_results / "latest.json").read_text())
    breaches = [m for m in metrics if m["severity"] == "error" and m["fail_rate"] > max_error_rate]
    for m in metrics:
        if m["rows_failed"]:
            log.info(
                "DQ %-12s %-24s %-5s failed=%d (%.1f%%)",
                m["table"],
                m["rule"],
                m["severity"],
                m["rows_failed"],
                m["fail_rate"] * 100,
            )
    if breaches:
        names = ", ".join(f"{m['table']}.{m['rule']}" for m in breaches)
        raise SystemExit(f"DQ gate failed (> {max_error_rate:.0%} error rate): {names}")
    log.info("DQ gate passed (threshold %.0f%%)", max_error_rate * 100)


def main(argv: list[str] | None = None) -> None:
    parser = argparse.ArgumentParser(description="E-commerce medallion pipeline")
    parser.add_argument("--layer", default="all", choices=["all", "bronze", "silver", "gold", "dq_gate"])
    parser.add_argument("--data-dir", default="data")
    parser.add_argument("--rules", default="config/dq_rules.yaml")
    parser.add_argument("--run-id", default=None)
    parser.add_argument("--max-error-rate", type=float, default=0.10)
    args = parser.parse_args(argv)

    logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(message)s", stream=sys.stdout)
    paths = Paths(Path(args.data_dir))
    run_id = args.run_id or uuid.uuid4().hex[:12]

    if args.layer == "dq_gate":
        dq_gate(paths, args.max_error_rate)
        return

    spark = get_spark()
    spark.sparkContext.setLogLevel("WARN")
    try:
        if args.layer in ("all", "bronze"):
            log.info("Bronze rows: %s", run_bronze(spark, paths, batch_id=run_id))
        if args.layer in ("all", "silver"):
            metrics = run_silver(spark, paths, load_rules(args.rules), run_id)
            log.info("Silver done, %d DQ rules evaluated", len(metrics))
        if args.layer == "all":
            dq_gate(paths, args.max_error_rate)
        if args.layer in ("all", "gold"):
            log.info("Gold rows: %s", run_gold(spark, paths))
    finally:
        spark.stop()


if __name__ == "__main__":
    main()

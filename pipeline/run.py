"""Command-line entry point.

    python -m pipeline.run --step all
    python -m pipeline.run --step silver --data-dir /mnt/lake
"""
import argparse
import json
import logging

from pipeline import bronze, gold, silver
from pipeline.generate_data import generate
from pipeline.spark import get_spark

logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(message)s")
log = logging.getLogger("pipeline")

STEPS = ["generate", "bronze", "silver", "gold"]


def main() -> None:
    parser = argparse.ArgumentParser(description="Run the e-commerce medallion pipeline")
    parser.add_argument("--step", choices=STEPS + ["all"], default="all")
    parser.add_argument("--data-dir", default="data")
    args = parser.parse_args()

    steps = STEPS if args.step == "all" else [args.step]
    spark = get_spark() if steps != ["generate"] else None
    spark and spark.sparkContext.setLogLevel("WARN")

    for step in steps:
        if step == "generate":
            result = str(generate(args.data_dir))
        elif step == "bronze":
            result = bronze.ingest(spark, args.data_dir)
        elif step == "silver":
            result = silver.transform(spark, args.data_dir)
        else:
            result = gold.build(spark, args.data_dir)
        log.info("%s done: %s", step, json.dumps(result, default=str))

    if spark:
        spark.stop()


if __name__ == "__main__":
    main()

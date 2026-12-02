"""Commit a delivery-hour batch through the existing Bronze and Silver writers."""

import argparse

from pyspark.sql import SparkSession

from nordic_grid.silver import merge_history
from nordic_grid.streaming.bronze import batch, namespace_name


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("input")
    parser.add_argument("bronze", type=namespace_name)
    parser.add_argument("silver", type=namespace_name)
    args = parser.parse_args()
    spark = SparkSession.builder.appName("grid-delivery-hour").getOrCreate()
    try:
        batch(spark, args.input, args.bronze)
        merge_history(spark, args.bronze, args.silver)
    finally:
        spark.stop()


if __name__ == "__main__":
    main()

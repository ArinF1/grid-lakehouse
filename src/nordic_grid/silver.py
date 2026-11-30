"""Merge the assertion history from the local Bronze Iceberg tables into Silver."""

import argparse

from pyspark.sql import SparkSession

from nordic_grid.streaming.bronze import SCHEMA, namespace_name, writer_lock


def merge_history(spark: SparkSession, bronze: str, silver: str) -> None:
    bronze, silver = namespace_name(bronze), namespace_name(silver)
    if bronze == silver:
        raise ValueError("Bronze and Silver require distinct namespaces")
    target = f"grid.{silver}.assertions"
    with writer_lock():
        spark.sql(f"CREATE NAMESPACE IF NOT EXISTS grid.{silver}")
        spark.sql(f"""
            CREATE TABLE IF NOT EXISTS {target} ({SCHEMA}) USING iceberg
            TBLPROPERTIES ('format-version'='2')
        """)
        sources = [
            f"SELECT * FROM grid.{bronze}.{source}"
            for source in ("entsoe", "smhi", "svk")
            if spark.catalog.tableExists(f"grid.{bronze}.{source}")
        ]
        if sources:
            spark.sql(f"""
                MERGE INTO {target} t USING ({" UNION ALL ".join(sources)}) s
                ON t.record_hash = s.record_hash
                WHEN NOT MATCHED THEN INSERT *
            """)


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--bronze-namespace", type=namespace_name, default="bronze")
    parser.add_argument("--silver-namespace", type=namespace_name, default="silver")
    args = parser.parse_args()
    spark = SparkSession.builder.appName("grid-silver").getOrCreate()
    try:
        merge_history(spark, args.bronze_namespace, args.silver_namespace)
    finally:
        spark.stop()


if __name__ == "__main__":
    main()

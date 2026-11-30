"""Replay the late SE3 settlement through the jobs and check each commit over JDBC."""

import json
import subprocess
from decimal import Decimal
from pathlib import Path
from tempfile import TemporaryDirectory
from uuid import uuid4

from nordic_grid.contracts import GridRecord
from nordic_grid.ingestion.replay_fixtures import replay_records

ROOT = Path(__file__).resolve().parents[1]
JDBC = "jdbc:hive2://localhost:10000/default"
RANKED = (ROOT / "sql/silver_revisions.sql").read_text(encoding="utf-8")
CLOCKS = {
    "history": "TRUE",
    "current": "TRUE",
    "source": "asserted_at_utc <= TIMESTAMP '2025-10-27 00:00:00'",
    "receipt_same_time": "ingested_at_utc <= TIMESTAMP '2025-10-27 00:00:00'",
    "receipt_before_preliminary": "ingested_at_utc <= TIMESTAMP '2025-10-28 02:00:00'",
}


def thrift(sql: str) -> list[str]:
    result = subprocess.run(
        [
            "docker",
            "compose",
            "exec",
            "-T",
            "spark-iceberg",
            "/opt/spark/bin/beeline",
            "-u",
            JDBC,
            "--silent=true",
            "--showHeader=false",
            "--outputformat=tsv2",
            "-e",
            sql,
        ],
        cwd=ROOT,
        check=True,
        stdout=subprocess.PIPE,
        text=True,
        encoding="utf-8",
        timeout=180,
    )
    return result.stdout.removeprefix(f"0: {JDBC}> ").splitlines()


def read_settlements(table: str) -> dict[str, list[GridRecord]]:
    statements = []
    for label, predicate in CLOCKS.items():
        # Inspect every eligible receipt to catch a leaked but lower-ranked preliminary.
        latest = "WHERE revision_rank = 1" if label in ("current", "source") else ""
        statements.append(f"""
            WITH eligible AS (SELECT * FROM {table} WHERE {predicate}), ranked AS ({RANKED})
            SELECT '{label}', to_json(struct(ranked.*)) FROM ranked {latest}
            ORDER BY revision_rank, record_hash
        """)
    results: dict[str, list[GridRecord]] = {label: [] for label in CLOCKS}
    for line in thrift(";".join(statements)):
        label, payload = line.split("\t")
        data = json.loads(payload, parse_float=Decimal)
        assert not data.pop("ordering_conflict")
        data.pop("revision_rank")
        results[label].append(GridRecord.model_validate(data))
    return results


def job(*args: str) -> None:
    subprocess.run(
        ["docker", "compose", "run", "--rm", "--no-deps", "-T", *args],
        cwd=ROOT,
        check=True,
        timeout=240,
    )


def main() -> None:
    run_id = uuid4().hex
    bronze, silver = f"bronze_e2e_{run_id}", f"silver_e2e_{run_id}"
    final, preliminary = [
        r for r in replay_records() if r.metric == "imbalance_price" and r.bidding_zone == "SE3"
    ]
    assert final.value == Decimal("63.82") and preliminary.value == Decimal("66.36")

    def merge() -> None:
        job(
            "silver",
            "src/nordic_grid/silver.py",
            "--bronze-namespace",
            bronze,
            "--silver-namespace",
            silver,
        )

    table = f"grid.{silver}.assertions"
    try:
        with TemporaryDirectory() as directory:
            path = Path(directory) / "settlement.jsonl"
            for record in (final, preliminary):
                path.write_text(record.model_dump_json() + "\n", encoding="utf-8")
                job(
                    "-v",
                    f"{path}:/tmp/settlement.jsonl:ro",
                    "bronze",
                    "src/nordic_grid/streaming/bronze.py",
                    "batch",
                    "--namespace",
                    bronze,
                    "--input",
                    "/tmp/settlement.jsonl",
                )
                merge()
                results = read_settlements(table)
                assert results == {
                    "history": [final] if record == final else [final, preliminary],
                    "current": [final],
                    "source": [] if record == final else [preliminary],
                    "receipt_same_time": [],
                    "receipt_before_preliminary": [final],
                }, results
        merge()
        assert read_settlements(table) == results
        for label, rows in results.items():
            print(label, [(r.revision_type.value, str(r.value), r.unit) for r in rows], flush=True)
        for r in results["history"]:
            print(r.revision_type.value, r.asserted_at_utc, r.ingested_at_utc, flush=True)
        print("PASS Spark Thrift returned identical history and as-of answers after rerun")
    finally:
        for namespace, name in ((silver, "assertions"), (bronze, "entsoe")):
            thrift(
                f"DROP TABLE IF EXISTS grid.{namespace}.{name} PURGE; "
                f"DROP NAMESPACE IF EXISTS grid.{namespace}"
            )


if __name__ == "__main__":
    main()

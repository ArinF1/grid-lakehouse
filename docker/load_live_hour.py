"""Load one hour of live SE3 market data and the SE4 comparison price into Bronze/Silver."""

import argparse
import subprocess
from datetime import datetime
from pathlib import Path
from tempfile import TemporaryDirectory

from nordic_grid.ingestion.market_hour import AFTER_DELIVERY, FORECAST, live_records

ROOT = Path(__file__).resolve().parents[1]


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("start", type=datetime.fromisoformat, help="ISO timestamp with UTC offset")
    start = parser.parse_args().start
    with TemporaryDirectory() as work:
        path = Path(work) / "market.jsonl"
        with path.open("w", encoding="utf-8") as output:
            for record in live_records(start, FORECAST + AFTER_DELIVERY):
                print(record.model_dump_json(), file=output)
        if not path.stat().st_size:
            raise SystemExit("No live assertions in the requested hour")
        run = ["docker", "compose", "run", "--rm", "--no-deps", "-T"]
        subprocess.run(
            [
                *run,
                "-v",
                f"{path}:/tmp/market.jsonl:ro",
                "bronze",
                "src/nordic_grid/streaming/bronze.py",
                "batch",
                "--namespace",
                "bronze_live",
                "--input",
                "/tmp/market.jsonl",
            ],
            cwd=ROOT,
            timeout=300,
            check=True,
        )
        subprocess.run(
            [
                *run,
                "silver",
                "src/nordic_grid/silver.py",
                "--bronze-namespace",
                "bronze_live",
                "--silver-namespace",
                "silver_live",
            ],
            cwd=ROOT,
            timeout=300,
            check=True,
        )


if __name__ == "__main__":
    main()

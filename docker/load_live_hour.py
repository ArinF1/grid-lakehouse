"""Load one hour of live SE3 market data and the SE4 comparison price into Bronze/Silver."""

import argparse
import subprocess
from datetime import datetime, timedelta
from pathlib import Path
from tempfile import TemporaryDirectory

import httpx

from nordic_grid.config import Settings
from nordic_grid.contracts import Zone, as_utc
from nordic_grid.ingestion.entsoe_client import Product, fetch

ROOT = Path(__file__).resolve().parents[1]


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("start", type=datetime.fromisoformat, help="ISO timestamp with UTC offset")
    start = as_utc(parser.parse_args().start)
    if start.minute or start.second or start.microsecond:
        parser.error("start must be on an hour boundary")
    end = start + timedelta(hours=1)
    settings = Settings.from_env()
    if settings.replay_mode or not settings.entsoe_api_key:
        parser.error("set REPLAY_MODE=false and ENTSOE_API_KEY for the live load")
    requests: list[tuple[Product, Zone]] = [(product, "SE3") for product in Product]
    requests.append((Product.DAY_AHEAD, "SE4"))
    with TemporaryDirectory() as work:
        path = Path(work) / "market.jsonl"
        with httpx.Client() as client, path.open("w", encoding="utf-8") as output:
            for product, zone in requests:
                records = fetch(
                    client,
                    product,
                    zone,
                    start,
                    end,
                    peer="SE4" if product == Product.FLOW else None,
                    settings=settings,
                )
                for record in records:
                    print(record.model_dump_json(), file=output)
                print(f"{zone} {product.value}: {len(records)} assertions", flush=True)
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

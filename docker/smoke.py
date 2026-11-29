"""Read-only readiness checks. Run after docker compose up -d --build."""

import json
import subprocess
import time
from collections.abc import Callable
from pathlib import Path
from urllib.error import URLError
from urllib.request import urlopen

ROOT = Path(__file__).resolve().parents[1]


def compose(*args: str) -> None:
    result = subprocess.run(
        ["docker", "compose", *args],
        cwd=ROOT,
        timeout=30,
        capture_output=True,
        text=True,
    )
    if result.returncode:
        raise RuntimeError((result.stderr or result.stdout).strip()[-1500:])


def http_ready(port: int, path: str, required_key: str | None = None) -> None:
    with urlopen(f"http://127.0.0.1:{port}{path}", timeout=4) as reply:
        if required_key and required_key not in json.load(reply):
            raise RuntimeError(f"{path} missing {required_key}")


def check(name: str, probe: Callable[[], None]) -> None:
    until = time.monotonic() + 120
    while True:
        try:
            probe()
        except (OSError, URLError, ValueError, RuntimeError, subprocess.TimeoutExpired) as exc:
            if time.monotonic() >= until:
                raise SystemExit(f"FAIL {name}: {exc}") from exc
            time.sleep(2)
        else:
            print(f"PASS {name}", flush=True)
            return


def main() -> None:
    check("MinIO readiness", lambda: http_ready(9000, "/minio/health/ready"))
    check(
        "warehouse bucket",
        lambda: compose(
            "run",
            "--rm",
            "--no-deps",
            "-T",
            "--entrypoint",
            "/bin/sh",
            "minio-init",
            "-ec",
            'mc alias set grid http://minio:9000 "$AWS_ACCESS_KEY_ID" "$AWS_SECRET_ACCESS_KEY" '
            ">/dev/null && mc stat grid/warehouse",
        ),
    )
    check(
        "Redpanda Kafka metadata",
        lambda: compose(
            "exec",
            "-T",
            "redpanda",
            "rpk",
            "cluster",
            "info",
            "-X",
            "brokers=redpanda:9092",
        ),
    )
    check("Iceberg REST catalog", lambda: http_ready(8181, "/v1/config", "defaults"))
    check(
        "Spark Thrift / Iceberg namespaces",
        lambda: compose(
            "exec",
            "-T",
            "spark-iceberg",
            "/opt/spark/bin/beeline",
            "-u",
            "jdbc:hive2://localhost:10000/default",
            "-e",
            "SHOW NAMESPACES IN grid",
        ),
    )


if __name__ == "__main__":
    main()

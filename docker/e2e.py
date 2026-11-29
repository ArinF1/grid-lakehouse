"""Run the Bronze integration check against a ready local Compose stack."""

import subprocess
from uuid import uuid4

from nordic_grid.ingestion.replay_fixtures import replay_records
from nordic_grid.streaming.producer import publish


def main() -> None:
    topic = f"bronze_e2e_{uuid4().hex}"
    rows = replay_records()
    try:
        publish(rows + rows, topic)
        subprocess.run(
            [
                "docker",
                "compose",
                "run",
                "--rm",
                "--no-deps",
                "-T",
                "bronze",
                "docker/verify_bronze.py",
                topic,
            ],
            check=True,
            timeout=600,
        )
    finally:
        subprocess.run(
            ["docker", "compose", "exec", "-T", "redpanda", "rpk", "topic", "delete", topic],
            check=True,
            timeout=30,
        )


if __name__ == "__main__":
    main()

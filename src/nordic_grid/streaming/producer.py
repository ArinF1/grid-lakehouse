"""Publish the fixture in receipt order using the Compose broker's Kafka client."""

import subprocess
from collections.abc import Iterable

from nordic_grid.contracts import GridRecord
from nordic_grid.ingestion.replay_fixtures import replay_records
from nordic_grid.streaming import TOPIC


def publish(records: Iterable[GridRecord], topic: str = TOPIC) -> None:
    payload = "".join(f"{r.record_hash}\t{r.model_dump_json()}\n" for r in records)
    subprocess.run(
        [
            "docker",
            "compose",
            "exec",
            "-T",
            "redpanda",
            "rpk",
            "topic",
            "produce",
            "--allow-auto-topic-creation",
            "--partition",
            "0",
            "--acks",
            "-1",
            "--delivery-timeout",
            "30s",
            "--format",
            r"%k\t%v\n",
            "--",
            topic,
        ],
        input=payload.encode("utf-8"),
        check=True,
        timeout=60,
    )


if __name__ == "__main__":
    publish(replay_records())

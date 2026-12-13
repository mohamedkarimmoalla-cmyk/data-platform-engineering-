"""Crash-recovery test against the running platform (marker: ``recovery``).

Needs the Compose stack running and the Docker socket (run it in the ``benchmark``
service)::

    docker compose --profile bench run --rm benchmark pytest -m recovery tests/recovery

It SIGKILLs the ingest driver and the Spark worker under load, waits for the pipeline to
catch up and asserts that Silver holds every valid event exactly once and Bronze every
Kafka record exactly once (see ``scripts/recovery_test.py``).
"""

from __future__ import annotations

import os
from pathlib import Path

import pytest

pytestmark = [pytest.mark.recovery, pytest.mark.timeout(1500)]


@pytest.mark.skipif(
    not Path("/var/run/docker.sock").exists(), reason="needs the Docker socket and the stack"
)
def test_hard_kills_lose_and_duplicate_nothing(tmp_path: Path) -> None:
    from scripts.recovery_test import main

    rate = os.environ.get("RECOVERY_RATE", "1500")
    code = main(
        [
            "--rate", rate, "--duration", "90",
            "--kill-ingest-at", "30", "--kill-worker-at", "60",
            "--output", str(tmp_path),
        ]
    )  # fmt: skip
    assert code == 0, (tmp_path / "result.json").read_text()

"""Two-process crash/recovery demo, used by the test-suite:

    python3 -m mqsim.crash_demo write  <dir>   # phase 1: run, then "crash"
    python3 -m mqsim.crash_demo verify <dir>   # phase 2: recover and check

Phase 1 enqueues a deterministic mix, lets some batches spill, then calls
``crash()`` and exits *without* any cleanup.  Phase 2 runs in a fresh
process, recovers purely from the files on disk and verifies that every
enqueue-confirmed message comes back in original order.
"""

from __future__ import annotations

import json
import os
import sys

from .broker import Broker
from .wal import read_wal

MEM_LIMIT = 256 * 1024
RESERVATIONS = {"a": 64 * 1024, "b": 64 * 1024}
SMALL_RESERVE = 32 * 1024
DISK_CAPACITY = 4 * 1024 * 1024

N_SMALL = 300
N_LARGE = 40
SMALL_SIZE = 700
LARGE_SIZE = 16 * 1024


def _payload(tag: str, i: int, size: int) -> bytes:
    base = f"{tag}-{i}:".encode()
    reps = size // len(base) + 1
    return (base * reps)[:size]


def phase_write(directory: str) -> None:
    broker = Broker(
        directory,
        MEM_LIMIT,
        dict(RESERVATIONS),
        SMALL_RESERVE,
        DISK_CAPACITY,
        strategy="proactive",
    )
    now = 0.0
    confirmed = 0
    for i in range(N_SMALL + N_LARGE):
        if i % 10 == 5:  # interleave large messages
            tenant, size = "b", LARGE_SIZE
        else:
            tenant, size = "a", SMALL_SIZE
        payload = _payload("m", i, size)
        # retry until confirmed (throttling is expected under pressure)
        for attempt in range(10000):
            result = broker.enqueue(f"m-{i}", tenant, payload, now)
            if result.__class__.__name__ == "Confirmed":
                confirmed += 1
                break
            now += 0.5
            broker.tick(now)
        else:  # pragma: no cover
            raise RuntimeError(f"message {i} never confirmed")
        now += 0.1
        broker.tick(now)
    # leave some messages pending, then "crash" with no cleanup
    broker.crash()
    with open(os.path.join(directory, "expected.json"), "w") as fh:
        json.dump({"confirmed": confirmed}, fh)
    print(f"phase1: confirmed={confirmed} crashed; dir={directory}")


def phase_verify(directory: str) -> None:
    with open(os.path.join(directory, "expected.json")) as fh:
        expected = json.load(fh)
    broker = Broker.recover(
        directory,
        MEM_LIMIT,
        dict(RESERVATIONS),
        SMALL_RESERVE,
        DISK_CAPACITY,
        strategy="proactive",
    )
    # every enqueue-confirmed message must come back, in original order
    expected_ids = [f"m-{i}" for i in range(expected["confirmed"])]
    got: list[str] = []
    now = 100000.0
    while True:
        delivery = broker.poll(now)
        if delivery is None:
            break
        got.append(delivery.msg_id)
        i = int(delivery.msg_id.split("-")[1])
        size = SMALL_SIZE if i % 10 != 5 else LARGE_SIZE
        assert delivery.payload == _payload("m", i, size), "payload corrupted"
        broker.ack(delivery.seq)
        now += 0.1
        broker.tick(now)
    assert got == expected_ids, (
        f"order/content mismatch: got {len(got)} of {len(expected_ids)}"
    )
    assert broker.ledger.used_total == 0
    print(f"phase2: recovered and redelivered {len(got)} messages in order — OK")


def main(argv: list[str]) -> None:
    if len(argv) != 3:
        print(__doc__)
        raise SystemExit(2)
    _, phase, directory = argv
    if phase == "write":
        phase_write(directory)
    elif phase == "verify":
        phase_verify(directory)
    else:
        raise SystemExit(f"unknown phase {phase!r}")


if __name__ == "__main__":
    main(sys.argv)

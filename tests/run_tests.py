"""Invariant tests for mqsim.  Run with:  python3 tests/run_tests.py

No pytest dependency — plain asserts, each test prints its name.
"""

from __future__ import annotations

import os
import subprocess
import sys
import tempfile

sys.path.insert(0, os.path.join(os.path.dirname(__file__), ".."))

from mqsim.broker import Broker, Confirmed, Throttled  # noqa: E402
from mqsim.ledger import MemoryLedger  # noqa: E402


def test_inflight_not_counted_as_reclaimable():
    """落盘中的批次不能被算作可释放."""
    ledger = MemoryLedger(limit=1000, reservations={}, small_reserve=0)
    ledger.charge("t", 600)
    ledger.charge("t", 400)
    assert ledger.reclaimable() == 1000
    ledger.start_spill(600)          # batch of 600B starts its disk write
    assert ledger.reclaimable() == 400, "in-flight bytes leaked into reclaimable"
    # admission must not over-commit while the write is in flight:
    ok, reason, _need = ledger.admission("t", 500)
    assert not ok, "admission counted in-flight bytes as free"
    ledger.complete_spill({"t": 600})
    assert ledger.reclaimable() == 400
    ok, _reason, _need = ledger.admission("t", 500)
    assert ok
    print("ok - inflight batches are not reclaimable")


def test_small_messages_not_starved():
    """大消息不能把小消息挤到无法确认."""
    ledger = MemoryLedger(
        limit=1000, reservations={"s": 200}, small_reserve=300
    )
    # a large-message tenant eats everything it can
    ledger.charge("big", 1000 - 300)  # large may not touch the small reserve
    ok, reason, _ = ledger.admission("big", 400)
    assert not ok, "large message reached into the small reserve"
    # the small tenant still gets its messages in
    ok, reason, _ = ledger.admission("s", 100)
    assert ok, f"small message starved: {reason}"
    print("ok - small messages survive a large-message flood")


def test_broker_flood_fairness():
    """Broker-level: a gamma-style large flood must not block alpha's smalls."""
    directory = tempfile.mkdtemp(prefix="mqsim-test-fair-")
    broker = Broker(
        directory,
        mem_limit=128 * 1024,
        reservations={"alpha": 16 * 1024, "gamma": 16 * 1024},
        small_reserve=16 * 1024,
        disk_capacity=8 * 1024 * 1024,
        strategy="reactive",
    )
    now = 0.0
    # flood with 64KiB messages until gamma is throttled hard
    gamma_confirmed = 0
    for i in range(200):
        result = broker.enqueue(f"g-{i}", "gamma", b"g" * (64 * 1024), now)
        if isinstance(result, Confirmed):
            gamma_confirmed += 1
        now += 0.2
        broker.tick(now)
    # alpha's small messages must still confirm, with bounded waiting
    alpha_confirmed = 0
    for i in range(50):
        for attempt in range(2000):
            result = broker.enqueue(f"a-{i}", "alpha", b"a" * 500, now)
            now += 0.1
            broker.tick(now)
            if isinstance(result, Confirmed):
                alpha_confirmed += 1
                break
        else:
            raise AssertionError(f"alpha message {i} starved by the flood")
    assert alpha_confirmed == 50
    assert broker.ledger.used_total <= broker.ledger.limit
    print(f"ok - flood fairness (gamma confirmed={gamma_confirmed}, alpha=50/50)")


def test_disk_full_and_disconnect_then_ordered_recovery():
    """磁盘写满 + 消费者断开同时发生;重开后按原顺序交付."""
    directory = tempfile.mkdtemp(prefix="mqsim-test-rec-")
    config = dict(
        mem_limit=64 * 1024,
        reservations={"t": 16 * 1024},
        small_reserve=8 * 1024,
        disk_capacity=256 * 1024,
        strategy="proactive",
    )
    broker = Broker(directory, **config)
    now = 0.0
    confirmed: list[str] = []
    for i in range(120):
        payload = f"payload-{i}".encode() * 100
        for _attempt in range(10000):
            result = broker.enqueue(f"m-{i}", "t", payload, now)
            if isinstance(result, Confirmed):
                confirmed.append(f"m-{i}")
                break
            assert isinstance(result, Throttled)
            now += 0.5
            broker.tick(now)
        now += 0.1
        broker.tick(now)
    # consume a few, keep one delivered-but-unacked
    for _ in range(5):
        delivery = broker.poll(now)
        broker.ack(delivery.seq)
    outstanding = broker.poll(now)
    assert outstanding is not None
    # simultaneous fault: disk full + consumer disconnect
    broker.spills.set_capacity(broker.spills.used)
    broker.disconnect()
    # memory that can still be freed without the disk: whatever is
    # already inside an in-flight spill batch (its temp file was written
    # before the disk filled, so the commit needs no extra space).
    mem_available = broker.ledger.free + broker.ledger.inflight
    # producers keep trying while the disk is full: new messages can only
    # occupy memory that is already free or freed by in-flight commits —
    # no new reclaim can happen, because the disk is full.
    post_fault_confirmed = 0
    for i in range(200, 400):
        result = broker.enqueue(f"x-{i}", "t", b"x" * 900, now)
        if isinstance(result, Confirmed):
            post_fault_confirmed += 1
            confirmed.append(f"x-{i}")
        now += 0.5
        broker.tick(now)
    assert post_fault_confirmed * 900 <= mem_available, (
        f"confirmed {post_fault_confirmed * 900}B with only "
        f"{mem_available}B of disk-free reclaim available"
    )
    assert post_fault_confirmed < 200, "never throttled on a full disk"
    broker.crash()

    recovered = Broker.recover(directory, **config)
    got: list[str] = []
    now += 1000.0
    while True:
        delivery = recovered.poll(now)
        if delivery is None:
            break
        got.append(delivery.msg_id)
        recovered.ack(delivery.seq)
        now += 0.1
        recovered.tick(now)
    expected = confirmed[5:]  # first five were acked pre-crash
    assert got == expected, (
        f"recovered stream mismatch: {len(got)} vs {len(expected)} messages"
    )
    assert outstanding.msg_id in got, "unacked delivery was not requeued"
    assert recovered.ledger.used_total == 0
    print(f"ok - ordered recovery after disk-full + disconnect "
          f"({len(got)} messages)")


def test_cross_process_recovery():
    """Recovery must work from files alone, in a fresh process."""
    directory = tempfile.mkdtemp(prefix="mqsim-test-xproc-")
    env = dict(os.environ)
    root = os.path.join(os.path.dirname(__file__), "..")
    env["PYTHONPATH"] = os.path.abspath(root)
    write = subprocess.run(
        [sys.executable, "-m", "mqsim.crash_demo", "write", directory],
        capture_output=True, text=True, env=env,
    )
    assert write.returncode == 0, write.stderr
    verify = subprocess.run(
        [sys.executable, "-m", "mqsim.crash_demo", "verify", directory],
        capture_output=True, text=True, env=env,
    )
    assert verify.returncode == 0, verify.stderr
    assert "OK" in verify.stdout
    print("ok - cross-process crash recovery")


def test_accounting_balance():
    """回收账: charged == spilled + consumed + resident, always."""
    ledger = MemoryLedger(limit=4096, reservations={"a": 1024})
    ledger.charge("a", 1000)
    ledger.charge("b", 2000)
    ledger.start_spill(1500)
    ledger.complete_spill({"a": 500, "b": 1000})
    ledger.mark_unacked("b", 500)
    ledger.release_acked("b", 500, was_unacked=True)
    report = ledger.accounting_report()
    assert report["balance"] == 0, report
    assert report["reclaimed_by_spill"] == 1500
    assert report["freed_by_consume"] == 500
    assert ledger.used_total == 1000
    print("ok - reclamation accounting balances")


def test_delivery_during_inflight_spill():
    """A message whose batch is mid-spill must not be delivered from
    memory (its bytes are already accounted as leaving); the consumer
    waits for the commit and is then served from the segment."""
    directory = tempfile.mkdtemp(prefix="mqsim-test-inflight-")
    broker = Broker(
        directory,
        mem_limit=128 * 1024,
        reservations={},
        small_reserve=0,
        disk_capacity=4 * 1024 * 1024,
        strategy="reactive",
    )
    now = 0.0
    # fill memory with pending messages until the broker throttles
    confirmed = 0
    result = None
    for i in range(200):
        result = broker.enqueue(f"m-{i}", "t", b"x" * 6000, now)
        if isinstance(result, Throttled):
            break
        confirmed += 1
    assert isinstance(result, Throttled), "memory never filled up"
    assert broker.ledger.inflight > 0, "no spill in flight"
    # the head message is inside the in-flight batch: poll must wait
    assert broker.poll(now) is None, "delivered a message mid-spill"
    # let the write commit, then delivery resumes in order
    now += 1000.0
    broker.tick(now)
    got = []
    while True:
        delivery = broker.poll(now)
        if delivery is None:
            break
        got.append(delivery.msg_id)
        broker.ack(delivery.seq)
    assert got[0] == "m-0", got[:3]
    assert broker.ledger.unacked == 0
    print("ok - delivery waits for in-flight spill batches")


def main():
    tests = [
        test_inflight_not_counted_as_reclaimable,
        test_small_messages_not_starved,
        test_accounting_balance,
        test_delivery_during_inflight_spill,
        test_broker_flood_fairness,
        test_disk_full_and_disconnect_then_ordered_recovery,
        test_cross_process_recovery,
    ]
    failed = 0
    for test in tests:
        try:
            test()
        except Exception as exc:  # noqa: BLE001
            failed += 1
            print(f"FAIL - {test.__name__}: {exc}")
    if failed:
        print(f"\n{failed} test(s) failed")
        raise SystemExit(1)
    print(f"\nall {len(tests)} tests passed")


if __name__ == "__main__":
    main()

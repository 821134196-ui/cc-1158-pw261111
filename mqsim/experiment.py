"""The comparison experiment: 入口限流 (reactive ingress throttling) vs
主动溢写 (proactive spill) under one fixed workload and one fault script.

Timeline (virtual ms, see workload.py):

* 10..2600   producers offer the fixed message script;
* 1800       FAULT: the spill disk fills up *and* the consumer
             disconnects at the same instant;
* 2400       CRASH: the broker process dies (no courtesy flush);
* 2500       RECOVER: a fresh broker object rebuilds state from the WAL
             and the committed spill segments; the consumer reconnects;
* afterwards producers retry until their deadlines and the consumer
             drains the queue.

The harness verifies, for each strategy, that every enqueue-confirmed
message is delivered exactly once and in original enqueue order, and
reports latency, the number of confirmed messages and the reclamation
ledger (回收账).
"""

from __future__ import annotations

import heapq
import os
import shutil
import tempfile
from dataclasses import dataclass, field

from . import workload
from .broker import Broker, Confirmed, Rejected, Throttled
from .ledger import SMALL_MAX

TICK_INTERVAL = 0.5
IDLE_POLL_INTERVAL = 0.5
WASTED_SPILL_WINDOW = 50.0  # ms: acked this soon after spilling => low-value IO


# ----------------------------------------------------------------------
@dataclass
class ProducerState:
    tenant: str
    offers: list[workload.Offer]
    idx: int = 0
    backoff: float = workload.PRODUCER_BACKOFF0


@dataclass
class RunResult:
    strategy: str
    confirmed: list = field(default_factory=list)   # (seq, offer, confirmed_at)
    expired: list = field(default_factory=list)     # offers never confirmed
    delivered: list = field(default_factory=list)   # (seq, ack_at)
    broker_stats: dict = field(default_factory=dict)
    wasted_spill_bytes: int = 0
    checks: dict = field(default_factory=dict)


class Experiment:
    def __init__(self, strategy: str, base_dir: str | None = None):
        self.strategy = strategy
        self.base_dir = base_dir or tempfile.mkdtemp(prefix=f"mqsim-{strategy}-")
        self.dir = os.path.join(self.base_dir, "broker")
        self.offers = workload.build_workload()
        self.result = RunResult(strategy=strategy)
        self.events: list[tuple[float, int, str, object]] = []
        self._event_seq = 0
        self.broker: Broker | None = None
        self.consumer_connected = False
        self.consumer_busy = False
        self.consumer_gen = 0
        self.current_delivery = None
        self.producers = {
            tenant: ProducerState(
                tenant, [o for o in self.offers if o.tenant == tenant]
            )
            for tenant in workload.TENANTS
        }
        # counters carried across the crash boundary
        self._pre_crash_stats: dict | None = None
        self._pre_crash_spilled_at: dict[int, float] = {}
        self._used_at_crash = 0

    # ------------------------------------------------------------------
    def _schedule(self, at: float, kind: str, payload=None):
        self._event_seq += 1
        heapq.heappush(self.events, (at, self._event_seq, kind, payload))

    def _new_broker(self, recover: bool) -> Broker:
        cls = Broker
        kwargs = dict(
            directory=self.dir,
            mem_limit=workload.MEM_LIMIT,
            reservations=workload.RESERVATIONS,
            small_reserve=workload.SMALL_RESERVE,
            disk_capacity=workload.DISK_CAPACITY,
            strategy=self.strategy,
            max_msg_size=workload.MAX_MSG,
        )
        return cls.recover(**kwargs) if recover else cls(**kwargs)

    # ------------------------------------------------------------------
    def run(self) -> RunResult:
        self.broker = self._new_broker(recover=False)
        self.consumer_connected = True
        for tenant in workload.TENANTS:
            self._schedule(self.producers[tenant].offers[0].offer_at, "produce", tenant)
        self._schedule(0.0, "tick")
        self._schedule(0.0, "poll")
        self._schedule(workload.T_FAULT, "fault")
        self._schedule(workload.T_CRASH, "crash")
        self._schedule(workload.T_RECOVER, "recover")

        while self.events:
            now, _n, kind, payload = heapq.heappop(self.events)
            if now > workload.T_END:
                break
            handler = getattr(self, f"_on_{kind}")
            handler(now, payload)
            if self._done():
                break
        self._finalize()
        return self.result

    def _done(self) -> bool:
        if self.broker is None:
            return False
        producers_done = all(
            p.idx >= len(p.offers) for p in self.producers.values()
        )
        return (
            producers_done
            and self.broker.pending_count() == 0
            and not self.consumer_busy
        )

    # ------------------------------------------------------------------
    # event handlers
    # ------------------------------------------------------------------
    def _on_tick(self, now: float, _payload):
        if self.broker is not None:
            self.broker.tick(now)
            self._schedule(now + TICK_INTERVAL, "tick")

    def _on_produce(self, now: float, tenant: str):
        producer = self.producers[tenant]
        if producer.idx >= len(producer.offers):
            return
        offer = producer.offers[producer.idx]
        if now < offer.offer_at:
            self._schedule(offer.offer_at, "produce", tenant)
            return
        if self.broker is None:  # broker is down; wait for recovery
            self._schedule(workload.T_RECOVER + 5.0, "produce", tenant)
            return
        if now - offer.offer_at > workload.PRODUCER_DEADLINE:
            # The offer has been waiting (queued locally or throttled by
            # the broker) longer than the producer is willing to wait.
            self.result.expired.append(offer)
            self._advance_producer(producer, now)
            return

        result = self.broker.enqueue(
            offer.msg_id, tenant, workload.payload_of(offer), now
        )
        if isinstance(result, Confirmed):
            self.result.confirmed.append((result.seq, offer, now))
            self._advance_producer(producer, now)
        elif isinstance(result, Throttled):
            retry = max(result.retry_at, now + producer.backoff)
            producer.backoff = min(
                producer.backoff * 2, workload.PRODUCER_BACKOFF_MAX
            )
            self._schedule(retry, "produce", tenant)
        elif isinstance(result, Rejected):
            self.result.expired.append(offer)
            self._advance_producer(producer, now)

    def _advance_producer(self, producer: ProducerState, now: float):
        producer.idx += 1
        producer.backoff = workload.PRODUCER_BACKOFF0
        if producer.idx < len(producer.offers):
            next_offer = producer.offers[producer.idx]
            self._schedule(max(next_offer.offer_at, now), "produce", producer.tenant)

    def _on_poll(self, now: float, _payload):
        if (
            self.broker is None
            or not self.consumer_connected
            or self.consumer_busy
        ):
            return
        delivery = self.broker.poll(now)
        if delivery is None:
            self._schedule(now + IDLE_POLL_INTERVAL, "poll")
            return
        # integrity: payload must match the deterministic offer content
        expected = workload._payload(delivery.msg_id, len(delivery.payload))
        assert expected == delivery.payload, f"payload mismatch at seq {delivery.seq}"
        self.consumer_busy = True
        self.current_delivery = delivery
        proc = workload.CONSUMER_PROC_MS + len(delivery.payload) / workload.CONSUMER_BYTE_MS
        self.consumer_gen += 1
        self._schedule(now + delivery.fetch_cost + proc, "ack", self.consumer_gen)

    def _on_ack(self, now: float, gen: int):
        if gen != self.consumer_gen or self.broker is None:
            return  # stale: consumer was disconnected mid-processing
        delivery = self.current_delivery
        self.broker.ack(delivery.seq)
        self.result.delivered.append((delivery.seq, now))
        self.consumer_busy = False
        self.current_delivery = None
        self._schedule(now, "poll")

    def _on_fault(self, now: float, _payload):
        """Disk fills up and the consumer disconnects — simultaneously."""
        assert self.broker is not None
        self.broker.spills.set_capacity(self.broker.spills.used)  # disk full
        self.broker.disconnect()
        self.consumer_connected = False
        self.consumer_busy = False
        self.current_delivery = None
        self.consumer_gen += 1  # invalidate any in-flight ack

    def _on_crash(self, now: float, _payload):
        assert self.broker is not None
        # snapshot the dying broker's counters: the recovered broker
        # starts its own from zero, and the run report sums both lives
        self._pre_crash_stats = self.broker.stats()
        self._pre_crash_spilled_at = dict(self.broker.spilled_at)
        # bytes the WAL replay will re-charge to the recovered ledger —
        # they must not be double-counted in the run-level 回收账
        self._used_at_crash = self.broker.ledger.used_total
        self.broker.crash()
        self.broker = None

    def _on_recover(self, now: float, _payload):
        self.broker = self._new_broker(recover=True)
        self.consumer_connected = True
        self._schedule(now, "poll")
        self._schedule(now + TICK_INTERVAL, "tick")
        for tenant in workload.TENANTS:
            producer = self.producers[tenant]
            if producer.idx < len(producer.offers):
                self._schedule(now + 5.0, "produce", tenant)

    # ------------------------------------------------------------------
    # verification & metrics
    # ------------------------------------------------------------------
    def _finalize(self):
        broker = self.broker
        assert broker is not None, "simulation ended while broker was down"

        confirmed_seqs = [seq for seq, _o, _t in self.result.confirmed]
        delivered_seqs = [seq for seq, _t in self.result.delivered]

        checks = {}
        checks["no_duplicate_delivery"] = len(set(delivered_seqs)) == len(delivered_seqs)
        checks["in_order_delivery"] = delivered_seqs == sorted(delivered_seqs)
        checks["all_confirmed_delivered"] = delivered_seqs == sorted(confirmed_seqs)
        ledger = broker.ledger
        checks["ledger_clean_at_end"] = (
            ledger.used_total == 0 and ledger.inflight == 0 and ledger.unacked == 0
        )
        checks["no_ledger_violations"] = not ledger.violations
        self.result.checks = checks

        # wasted spill: messages consumed almost immediately after the
        # spill completed — the memory would have freed itself.
        ack_at = dict(self.result.delivered)
        spilled_at = {**self._pre_crash_spilled_at, **broker.spilled_at}
        self.result.wasted_spill_bytes = 0
        for seq, offer, _t in self.result.confirmed:
            at = spilled_at.get(seq)
            if at is None:
                continue
            if ack_at.get(seq, float("inf")) - at <= WASTED_SPILL_WINDOW:
                self.result.wasted_spill_bytes += offer.size

        self.result.broker_stats = self._merged_stats(broker.stats())
        self.result.checks["reclaim_account_balanced"] = (
            self.result.broker_stats["ledger"]["balance"] == 0
        )

    def _merged_stats(self, post: dict) -> dict:
        """Run-level counters = the crashed broker's life + the recovered
        broker's life."""
        pre = self._pre_crash_stats
        if pre is None:
            return post
        merged = {"ledger": {}, "spill": {}}
        for key in ("reclaimed_by_spill", "freed_by_consume",
                    "spill_failures", "violations"):
            merged["ledger"][key] = pre["ledger"][key] + post["ledger"][key]
        # the WAL replay re-charged the crash-time resident set to the
        # recovered ledger; count those bytes once
        merged["ledger"]["total_charged"] = (
            pre["ledger"]["total_charged"]
            + post["ledger"]["total_charged"]
            - self._used_at_crash
        )
        for key in ("peak_inflight",):
            merged["ledger"][key] = max(pre["ledger"][key], post["ledger"][key])
        merged["ledger"]["balance"] = (
            merged["ledger"]["total_charged"]
            - merged["ledger"]["reclaimed_by_spill"]
            - merged["ledger"]["freed_by_consume"]
            - self.broker.ledger.used_total
        )
        for key in ("segments_committed", "bytes_written", "disk_full_events",
                    "wasted_temp_bytes"):
            merged["spill"][key] = pre["spill"][key] + post["spill"][key]
        merged["spill"]["disk_peak"] = max(
            pre["spill"]["disk_peak"], post["spill"]["disk_peak"]
        )
        merged["spill"]["disk_used"] = post["spill"]["disk_used"]
        merged["spill"]["disk_capacity"] = post["spill"]["disk_capacity"]
        merged["throttle_events"] = pre["throttle_events"] + post["throttle_events"]
        merged["pending"] = post["pending"]
        return merged

    # ------------------------------------------------------------------
    def latencies(self, tenant: str | None = None, small: bool | None = None,
                  phase: str | None = None):
        values = []
        for _seq, offer, confirmed_at in self.result.confirmed:
            if tenant and offer.tenant != tenant:
                continue
            if small is not None and (offer.size <= SMALL_MAX) != small:
                continue
            if phase == "pre" and not confirmed_at < workload.T_FAULT:
                continue
            if phase == "fault" and not (
                workload.T_FAULT <= confirmed_at < workload.T_RECOVER
            ):
                continue
            if phase == "post" and not confirmed_at >= workload.T_RECOVER:
                continue
            values.append(confirmed_at - offer.offer_at)
        return values


def percentiles(values: list[float]) -> dict:
    if not values:
        return {"p50": 0.0, "p95": 0.0, "p99": 0.0, "max": 0.0, "n": 0}
    ordered = sorted(values)

    def pick(q: float) -> float:
        idx = min(len(ordered) - 1, int(q * len(ordered)))
        return ordered[idx]

    return {
        "p50": pick(0.50),
        "p95": pick(0.95),
        "p99": pick(0.99),
        "max": ordered[-1],
        "n": len(ordered),
    }


def run_strategy(strategy: str, base_dir: str | None = None) -> "Experiment":
    experiment = Experiment(strategy, base_dir=base_dir)
    experiment.run()
    return experiment


def main():
    base = tempfile.mkdtemp(prefix="mqsim-runs-")
    results = {}
    for strategy in ("reactive", "proactive"):
        print(f"running strategy: {strategy} ...", flush=True)
        results[strategy] = run_strategy(strategy, base_dir=os.path.join(base, strategy))
    print_report(results)
    shutil.rmtree(base, ignore_errors=True)


def print_report(results: dict[str, "Experiment"]):
    names = {"reactive": "入口限流 (reactive)", "proactive": "主动溢写 (proactive)"}
    print("\n" + "=" * 78)
    print("固定负载下的策略对比 (fixed workload, identical fault script)")
    print("=" * 78)

    for strategy, exp in results.items():
        res = exp.result
        stats = res.broker_stats
        ledger = stats["ledger"]
        spill = stats["spill"]
        print(f"\n--- {names[strategy]} ---")
        per_tenant = {t: 0 for t in workload.TENANTS}
        in_fault_window = 0
        for seq, offer, confirmed_at in res.confirmed:
            per_tenant[offer.tenant] += 1
            if workload.T_FAULT <= confirmed_at <= workload.T_CRASH:
                in_fault_window += 1
        expired_per_tenant = {t: 0 for t in workload.TENANTS}
        for offer in res.expired:
            expired_per_tenant[offer.tenant] += 1
        print(f"  可确认数量 confirmed : {len(res.confirmed)} "
              f"(expired/unconfirmed: {len(res.expired)})")
        print(f"    per tenant        : "
              + "  ".join(f"{t}={per_tenant[t]}(-{expired_per_tenant[t]})"
                          for t in workload.TENANTS))
        print(f"    故障窗口内确认     : {in_fault_window} "
              f"(fault at {workload.T_FAULT:.0f}ms, crash at {workload.T_CRASH:.0f}ms)")
        print("  延迟 latency ms     : phase        class     p50      p95      p99       max      n")
        for phase, pname in ((None, "all   "), ("pre", "pre-fault"),
                             ("fault", "fault-win"), ("post", "post-rec ")):
            for cls, cname in ((True, "small"), (False, "large")):
                p = percentiles(exp.latencies(small=cls, phase=phase))
                print(f"                      {pname:12s} {cname:6s} "
                      f"{p['p50']:8.2f} {p['p95']:8.2f} {p['p99']:8.2f} "
                      f"{p['max']:8.2f} {p['n']:7d}")
        print(f"  回收账 ledger       : charged={ledger['total_charged']:>10}  "
              f"spilled={ledger['reclaimed_by_spill']:>10}  "
              f"consumed={ledger['freed_by_consume']:>10}  "
              f"balance={ledger['balance']}")
        print(f"                      : peak_inflight={ledger['peak_inflight']:>9}  "
              f"spill_failures={ledger['spill_failures']}  "
              f"throttles={stats['throttle_events']}")
        print(f"  磁盘 disk           : peak={spill['disk_peak']:>10}  "
              f"cap={spill['disk_capacity']:>10}  segments={spill['segments_committed']}  "
              f"disk_full_events={spill['disk_full_events']}  "
              f"wasted_temp={spill['wasted_temp_bytes']}")
        print(f"  无效溢写 wasted spill bytes (acked ≤{WASTED_SPILL_WINDOW:.0f}ms after spill): "
              f"{res.wasted_spill_bytes}")
        failed = [k for k, ok in res.checks.items() if not ok]
        status = "PASS" if not failed else f"FAIL: {failed}"
        print(f"  校验 checks         : {status}")
        for key, ok in res.checks.items():
            print(f"      {'✓' if ok else '✗'} {key}")


if __name__ == "__main__":
    main()

"""The broker: admission, spill management, pointwise delivery, recovery.

Time is virtual: every public method takes ``now`` (milliseconds) and the
experiment's event loop advances the clock.  Disk writes are real files
(durability is genuine), but their *completion* is modelled at
``now + bytes / WRITE_BW`` so that the in-flight spill window — during
which a batch is still resident yet not reclaimable — actually exists.

Delivery is pointwise and strictly in enqueue order: the consumer polls
one message, processes it, acks it; only then is the next one handed
out.  A disconnect returns every delivered-but-unacked message to the
pending set.  A crash followed by :meth:`Broker.recover` rebuilds the
same pending set from the WAL and the committed spill segments, so every
enqueue-confirmed message is delivered exactly once, in original order.
"""

from __future__ import annotations

import base64
import heapq
import os
from dataclasses import dataclass

from .diskstore import DiskFull, SpillStore
from .ledger import MemoryLedger
from .wal import WAL, read_wal

# Virtual device rates (bytes per millisecond).
WRITE_BW = 16 * 1024   # spill volume write bandwidth: 16 KiB/ms ~ 16 MiB/s
READ_BW = 128 * 1024   # spill volume read bandwidth

WAL_NAME = "wal.jsonl"
SPILL_DIR = "spill"


# ----------------------------------------------------------------------
# results handed back to the experiment
# ----------------------------------------------------------------------
@dataclass
class Confirmed:
    seq: int


@dataclass
class Throttled:
    retry_at: float
    reason: str


@dataclass
class Rejected:
    reason: str


@dataclass
class Delivery:
    seq: int
    msg_id: str
    tenant: str
    payload: bytes
    fetch_cost: float  # virtual ms to make the payload ready (hydration)


@dataclass
class _SpillJob:
    seqs: list[int]
    tenant_sizes: dict[str, int]
    total: int
    temp_name: str
    completion: float


class Broker:
    def __init__(
        self,
        directory: str,
        mem_limit: int,
        reservations: dict[str, int],
        small_reserve: int,
        disk_capacity: int,
        strategy: str = "reactive",
        max_msg_size: int = 1 << 20,
        high_water: float = 0.70,
        low_water: float = 0.50,
        spill_target: int = 128 * 1024,
        proactive_batch: int = 256 * 1024,
    ):
        assert strategy in ("reactive", "proactive")
        self.dir = directory
        os.makedirs(directory, exist_ok=True)
        self.strategy = strategy
        self.max_msg_size = max_msg_size
        self.high_water = high_water
        self.low_water = low_water
        self.spill_target = spill_target
        self.proactive_batch = proactive_batch

        self.ledger = MemoryLedger(mem_limit, reservations, small_reserve)
        self.wal = WAL(os.path.join(directory, WAL_NAME))
        self.spills = SpillStore(os.path.join(directory, SPILL_DIR), disk_capacity)

        self.next_seq = 0
        self._resident: dict[int, bytes] = {}
        self._where: dict[int, str] = {}          # seq -> "mem" | segment name
        self._meta: dict[int, tuple[str, str, int]] = {}  # seq -> (id, tenant, size)
        self._state: dict[int, str] = {}          # seq -> pending|unacked|acked
        self._heap: list[int] = []                # min-heap of live seqs
        self._seg_live: dict[str, set[int]] = {}  # segment -> live seqs
        self._jobs: list[_SpillJob] = []
        self._spilling: set[int] = set()          # seqs inside an active job
        self._seg_cache: tuple[str, dict[int, bytes]] | None = None

        self.consumer_connected = True
        self.spill_events: list[tuple[float, int]] = []   # (completion, bytes)
        self.spilled_at: dict[int, float] = {}            # seq -> spill completion
        self.throttle_events = 0
        self._spill_backoff_until = 0.0  # pause spill attempts after DiskFull

    # ------------------------------------------------------------------
    # enqueue path
    # ------------------------------------------------------------------
    def enqueue(self, msg_id: str, tenant: str, payload: bytes, now: float):
        size = len(payload)
        if size > self.max_msg_size:
            return Rejected("message too large")

        ok, reason, need = self.ledger.admission(tenant, size)
        if not ok:
            self.throttle_events += 1
            if reason.startswith("policy"):
                # The shared pool is full of (partly our own) borrowed
                # bytes.  Spilling the oldest clean batch relieves the
                # pool, so kick off a reclaim and ask the producer to
                # come back when the write completes.
                job = self._start_spill(now, max(size, self.spill_target))
                if job is not None:
                    return Throttled(job.completion, "reclaiming-shared")
            return Throttled(self._retry_hint(now), reason)
        if need > 0:
            # Reactive reclaim: spill exactly what this enqueue needs and
            # ask the producer to come back when the write completes.
            job = self._start_spill(now, need)
            if job is None:
                self.throttle_events += 1
                return Throttled(self._retry_hint(now), "no reclaimable memory")
            self.throttle_events += 1
            return Throttled(job.completion, "reclaiming")

        seq = self.next_seq
        self.next_seq += 1
        self.wal.log_enqueue(seq, msg_id, tenant, payload)   # durable first
        self.ledger.charge(tenant, size)
        self._resident[seq] = payload
        self._where[seq] = "mem"
        self._meta[seq] = (msg_id, tenant, size)
        self._state[seq] = "pending"
        heapq.heappush(self._heap, seq)
        return Confirmed(seq)

    def _retry_hint(self, now: float) -> float:
        if self._jobs:
            return min(job.completion for job in self._jobs)
        return now + 1.0

    # ------------------------------------------------------------------
    # spill management
    # ------------------------------------------------------------------
    def _start_spill(self, now: float, target_bytes: int) -> _SpillJob | None:
        """Gather the oldest clean resident messages and spill them.

        The batch is marked in-flight *before* the disk write begins, so
        the ledger never offers these bytes as reclaimable while the
        write is ongoing, and a second job cannot pick the same messages.
        """
        if now < self._spill_backoff_until:
            return None  # the disk recently told us it is full
        target = max(target_bytes, 1)
        # Victim selection: prefer tenants currently borrowing from the
        # shared pool (usage above their reservation); fall back to the
        # oldest clean batch overall.  In-flight and delivered-but-
        # unacked messages are never eligible.
        over_reserved = {
            t
            for t, used in self.ledger.used.items()
            if used > self.ledger.reservations.get(t, 0)
        }
        chosen: list[int] = []
        total = 0
        for prefer_borrowers in (True, False):
            for seq in sorted(self._resident):
                if total >= target:
                    break
                if seq in self._spilling or seq in chosen:
                    continue
                if self._state[seq] != "pending":
                    continue  # never spill delivered-but-unacked messages
                if prefer_borrowers and self._meta[seq][1] not in over_reserved:
                    continue
                chosen.append(seq)
                total += self._meta[seq][2]
            if total >= target:
                break
        if not chosen:
            return None

        tenant_sizes: dict[str, int] = {}
        for seq in chosen:
            _, tenant, size = self._meta[seq]
            tenant_sizes[tenant] = tenant_sizes.get(tenant, 0) + size

        self.ledger.start_spill(total)  # bytes now in-flight, not reclaimable
        entries = [(seq, self._resident[seq]) for seq in chosen]
        try:
            temp_name, _ = self.spills.write_temp(entries)
        except DiskFull:
            self.ledger.fail_spill(total)
            self._spill_backoff_until = now + 50.0
            return None
        self._spilling.update(chosen)
        job = _SpillJob(
            seqs=chosen,
            tenant_sizes=tenant_sizes,
            total=total,
            temp_name=temp_name,
            completion=now + total / WRITE_BW,
        )
        self._jobs.append(job)
        return job

    def _complete_jobs(self, now: float) -> None:
        still: list[_SpillJob] = []
        for job in self._jobs:
            if job.completion > now:
                still.append(job)
                continue
            # Commit the segment first, then log it: a crash in between
            # leaves an unreferenced segment that recovery deletes, and
            # every message is still replayed from the WAL as resident.
            final = self.spills.commit(job.temp_name)
            entries = [
                (seq, self._meta[seq][1], self._meta[seq][2]) for seq in job.seqs
            ]
            self.wal.log_spill(final, entries)
            self.ledger.complete_spill(job.tenant_sizes)
            live = self._seg_live.setdefault(final, set())
            for seq in job.seqs:
                del self._resident[seq]
                self._where[seq] = final
                live.add(seq)
            self._spilling.difference_update(job.seqs)
            for seq in job.seqs:
                self.spilled_at[seq] = now
            self.spill_events.append((now, job.total))
        self._jobs = still

    def tick(self, now: float) -> None:
        """Advance background work: spill completions and proactive spill."""
        self._complete_jobs(now)
        if self.strategy != "proactive":
            return
        if self._jobs:
            return  # one background write at a time
        ledger = self.ledger
        # Fire when physical memory crosses the high-water mark, or when
        # the shared pool — the actual admission bottleneck for borrowing
        # tenants — is more than 60% consumed.
        physical_pressure = ledger.used_total > self.high_water * ledger.limit
        shared_pressure = (
            ledger.shared_used() > 0.6 * ledger.shared_cap_total
        )
        if not (physical_pressure or shared_pressure):
            return
        need = int(ledger.used_total - self.low_water * ledger.limit)
        # Background reclaim works in bounded batches so the in-flight
        # (not-yet-reclaimable) window stays short.
        self._start_spill(now, min(max(need, self.spill_target), self.proactive_batch))

    # ------------------------------------------------------------------
    # delivery path (pointwise, in enqueue order)
    # ------------------------------------------------------------------
    def poll(self, now: float) -> Delivery | None:
        if not self.consumer_connected:
            return None
        while self._heap:
            seq = self._heap[0]
            state = self._state.get(seq)
            if state == "acked":
                heapq.heappop(self._heap)
                continue
            if state != "pending" or seq in self._spilling:
                # Head-of-line message is out for delivery, or its batch
                # is mid-spill: once the disk write commits, the message
                # is served from the segment.  Strict order means the
                # consumer simply waits those few milliseconds.
                return None
            break
        if not self._heap:
            return None
        seq = self._heap[0]
        msg_id, tenant, size = self._meta[seq]
        where = self._where[seq]
        if where == "mem":
            payload = self._resident[seq]
            fetch = 0.0
            self.ledger.mark_unacked(tenant, size)
        else:
            payload = self._read_spilled(where, seq)
            fetch = size / READ_BW
        self._state[seq] = "unacked"
        return Delivery(seq, msg_id, tenant, payload, fetch)

    def _read_spilled(self, segment: str, seq: int) -> bytes:
        if self._seg_cache is None or self._seg_cache[0] != segment:
            self._seg_cache = (segment, self.spills.read_segment(segment))
        return self._seg_cache[1][seq]

    def ack(self, seq: int) -> None:
        if self._state.get(seq) != "unacked":
            raise RuntimeError(f"ack of non-unacked seq {seq}")
        _msg_id, tenant, size = self._meta[seq]
        self.wal.log_ack(seq)
        self._state[seq] = "acked"
        if self._where[seq] == "mem":
            self.ledger.release_acked(tenant, size, was_unacked=True)
        else:
            segment = self._where[seq]
            live = self._seg_live[segment]
            live.discard(seq)
            if not live:
                del self._seg_live[segment]
                self.spills.drop_segment(segment)
                if self._seg_cache and self._seg_cache[0] == segment:
                    self._seg_cache = None

    def disconnect(self) -> None:
        """Consumer went away: delivered-but-unacked messages requeue."""
        for seq, state in list(self._state.items()):
            if state != "unacked":
                continue
            self._state[seq] = "pending"
            if self._where[seq] == "mem":
                _, tenant, size = self._meta[seq]
                self.ledger.unmark_unacked(tenant, size)
        self.consumer_connected = False

    def reconnect_consumer(self) -> None:
        self.consumer_connected = True

    # ------------------------------------------------------------------
    # crash & recovery
    # ------------------------------------------------------------------
    def crash(self) -> None:
        """Simulate power loss.  Nothing is flushed beyond what was fsynced."""
        self.wal.crash()
        self._jobs.clear()  # in-flight writes die with the process
        self._spilling.clear()

    @classmethod
    def recover(
        cls,
        directory: str,
        mem_limit: int,
        reservations: dict[str, int],
        small_reserve: int,
        disk_capacity: int,
        strategy: str = "reactive",
        **kwargs,
    ) -> "Broker":
        records = read_wal(os.path.join(directory, WAL_NAME))
        pending: dict[int, dict] = {}
        spilled: dict[int, str] = {}
        seg_live: dict[str, set[int]] = {}
        max_seq = -1
        for rec in records:
            op = rec["op"]
            if op == "enq":
                seq = rec["seq"]
                pending[seq] = rec
                max_seq = max(max_seq, seq)
            elif op == "spill":
                for seq, _tenant, _size in rec["entries"]:
                    if seq in pending:
                        spilled[seq] = rec["segment"]
                        seg_live.setdefault(rec["segment"], set()).add(seq)
            elif op == "ack":
                seq = rec["seq"]
                pending.pop(seq, None)
                segment = spilled.pop(seq, None)
                if segment is not None:
                    seg_live[segment].discard(seq)

        broker = cls(
            directory,
            mem_limit,
            reservations,
            small_reserve,
            disk_capacity,
            strategy,
            **kwargs,
        )
        broker.next_seq = max_seq + 1
        live_segments = {seg for seg, seqs in seg_live.items() if seqs}
        broker.spills.cleanup_after_crash(live_segments)

        for seq in sorted(pending):
            rec = pending[seq]
            tenant = rec["tenant"]
            payload = base64.b64decode(rec["payload"])
            broker._meta[seq] = (rec["id"], tenant, len(payload))
            broker._state[seq] = "pending"
            heapq.heappush(broker._heap, seq)
            segment = spilled.get(seq)
            if segment is None:
                broker._resident[seq] = payload
                broker._where[seq] = "mem"
                broker.ledger.charge(tenant, len(payload))
            else:
                broker._where[seq] = segment
                broker._seg_live.setdefault(segment, set()).add(seq)
        # The resident set replayed from the WAL is exactly the set that
        # was resident at crash time, so it fits in the memory budget.
        assert broker.ledger.used_total <= broker.ledger.limit
        return broker

    # ------------------------------------------------------------------
    def pending_count(self) -> int:
        return sum(1 for s in self._state.values() if s != "acked")

    def stats(self) -> dict:
        return {
            "ledger": self.ledger.accounting_report(),
            "spill": self.spills.stats(),
            "throttle_events": self.throttle_events,
            "pending": self.pending_count(),
        }

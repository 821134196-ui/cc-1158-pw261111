"""Memory ledger: tenant reservations, size-class reserve and spill accounting.

The ledger is the single source of truth for *who owns which byte of
broker memory*.  It tracks three disjoint classes of resident bytes:

* ``clean``    — pending messages that a reclaim pass may spill to disk,
* ``inflight`` — bytes of batches whose disk write has started but not
                 completed (still resident, **never** counted as
                 reclaimable),
* ``unacked``  — delivered-but-unacked messages (still resident; the
                 spiller skips them so a slow consumer cannot be
                 destabilised by its own in-flight deliveries).

Invariants, checked after every mutation:

* ``used_total <= limit``
* ``inflight + unacked <= used_total``
* ``reclaimable() == used_total - inflight - unacked`` and is never
  negative.

Admission combines a *policy* layer (tenant reservations + small-message
reserve) with a *physical* layer (enough clean bytes to reclaim).
"""

from __future__ import annotations

from collections import defaultdict

#: Messages of at most this many bytes belong to the protected small
#: size class.
SMALL_MAX = 4096


class LedgerViolation(AssertionError):
    """Raised when a memory-accounting invariant is broken."""


class MemoryLedger:
    def __init__(self, limit: int, reservations: dict[str, int], small_reserve: int = 0):
        if limit <= 0:
            raise ValueError("limit must be positive")
        if sum(reservations.values()) > limit:
            raise ValueError("tenant reservations exceed the memory limit")
        if small_reserve > limit - sum(reservations.values()):
            raise ValueError("small reserve does not fit in the shared pool")
        self.limit = limit
        self.reservations = dict(reservations)
        self.small_reserve = small_reserve

        self.used: dict[str, int] = defaultdict(int)  # tenant -> resident bytes
        self.inflight = 0   # bytes of batches currently being written to disk
        self.unacked = 0    # bytes delivered to a consumer but not yet acked

        # ---- 回收账 (reclamation accounting) ----
        self.total_charged = 0        # sum of all charge() calls
        self.reclaimed_by_spill = 0   # bytes handed to the disk spill path
        self.freed_by_consume = 0     # bytes released by consumer acks
        self.peak_inflight = 0
        self.spill_failures = 0       # spill attempts rejected by a full disk
        self.violations: list[str] = []

        self.check()

    # ------------------------------------------------------------------
    # derived quantities
    # ------------------------------------------------------------------
    @property
    def used_total(self) -> int:
        return sum(self.used.values())

    @property
    def free(self) -> int:
        return self.limit - self.used_total

    @property
    def shared_cap_total(self) -> int:
        """Size of the shared pool (limit minus all reservations)."""
        return self.limit - sum(self.reservations.values())

    def shared_used(self) -> int:
        """Bytes tenants occupy beyond their own reservation."""
        return sum(
            max(0, used - self.reservations.get(t, 0))
            for t, used in self.used.items()
        )

    def reclaimable(self) -> int:
        """Bytes a reclaim pass could free *right now*.

        In-flight spill batches are deliberately excluded: their memory
        is still occupied until the disk write completes, so counting
        them would double-book the same bytes.
        """
        value = self.used_total - self.inflight - self.unacked
        return max(0, value)

    # ------------------------------------------------------------------
    # admission
    # ------------------------------------------------------------------
    def admission(self, tenant: str, size: int) -> tuple[bool, str, int]:
        """Decide whether ``size`` bytes from ``tenant`` may be admitted.

        Returns ``(ok, reason, reclaim_needed)``.  ``reclaim_needed`` is
        how many *clean* bytes must be spilled before the admission can
        physically proceed (0 when it fits right away).
        """
        small = size <= SMALL_MAX
        reserved = self.reservations.get(tenant, 0)

        within_reservation = self.used[tenant] + size <= reserved
        if not within_reservation:
            # Borrowing from the shared pool.  Large messages may not
            # touch the small-message reserve, so a flood of large
            # messages can never starve small ones out of confirmation.
            shared_cap = self.shared_cap_total
            if not small:
                shared_cap -= self.small_reserve
            if self.shared_used() + size > shared_cap:
                return False, "policy: shared pool exhausted for this size class", 0

        need = self.used_total + size - self.limit
        if need <= 0:
            return True, "ok", 0
        if self.reclaimable() >= need:
            return True, "ok-after-reclaim", need
        return False, "physical: not enough reclaimable memory", need

    # ------------------------------------------------------------------
    # mutations
    # ------------------------------------------------------------------
    def charge(self, tenant: str, size: int) -> None:
        """A message became resident."""
        self.used[tenant] += size
        self.total_charged += size
        self.check()

    def release_acked(self, tenant: str, size: int, was_unacked: bool) -> None:
        """A resident message was consumed and acked."""
        self.used[tenant] -= size
        if was_unacked:
            self.unacked -= size
        self.freed_by_consume += size
        self.check()

    def mark_unacked(self, tenant: str, size: int) -> None:
        """A resident message was delivered to a consumer."""
        self.unacked += size
        self.check()

    def unmark_unacked(self, tenant: str, size: int) -> None:
        """A delivered message returned to the pending set (disconnect)."""
        self.unacked -= size
        self.check()

    def start_spill(self, size: int) -> None:
        """A batch of ``size`` bytes started its disk write.

        The bytes stay charged to the tenant and merely move from the
        clean class to the in-flight class; they are *not* reclaimable.
        """
        if size > self.reclaimable():
            raise LedgerViolation(
                f"spill of {size}B exceeds reclaimable {self.reclaimable()}B"
            )
        self.inflight += size
        self.peak_inflight = max(self.peak_inflight, self.inflight)
        self.check()

    def complete_spill(self, tenant_sizes: dict[str, int]) -> None:
        """The disk write finished; the bytes leave memory."""
        total = sum(tenant_sizes.values())
        self.inflight -= total
        for tenant, size in tenant_sizes.items():
            self.used[tenant] -= size
        self.reclaimed_by_spill += total
        self.check()

    def fail_spill(self, size: int) -> None:
        """The disk write failed (e.g. disk full); bytes become clean again."""
        self.inflight -= size
        self.spill_failures += 1
        self.check()

    # ------------------------------------------------------------------
    # invariant checking
    # ------------------------------------------------------------------
    def check(self) -> None:
        problems = []
        if self.used_total > self.limit:
            problems.append(
                f"used {self.used_total} exceeds limit {self.limit}"
            )
        if self.inflight < 0 or self.unacked < 0:
            problems.append("negative inflight/unacked")
        if self.inflight + self.unacked > self.used_total:
            problems.append(
                f"inflight {self.inflight} + unacked {self.unacked} "
                f"> used {self.used_total}"
            )
        if any(v < 0 for v in self.used.values()):
            problems.append("negative per-tenant usage")
        if problems:
            self.violations.extend(problems)
            raise LedgerViolation("; ".join(problems))

    def accounting_report(self) -> dict:
        """The reclamation ledger (回收账) for the run."""
        return {
            "total_charged": self.total_charged,
            "reclaimed_by_spill": self.reclaimed_by_spill,
            "freed_by_consume": self.freed_by_consume,
            "balance": (
                self.total_charged
                - self.reclaimed_by_spill
                - self.freed_by_consume
                - self.used_total
            ),
            "peak_inflight": self.peak_inflight,
            "spill_failures": self.spill_failures,
            "violations": len(self.violations),
        }

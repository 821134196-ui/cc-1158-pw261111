"""The fixed workload: one deterministic offer script, replayed verbatim
against every admission strategy.

Three tenants share the broker:

* ``alpha`` — small interactive messages (0.5–2 KiB), one every 2 ms;
* ``beta``  — mostly small messages plus a 64 KiB message every 90 ms;
* ``gamma`` — a *bursty* bulk sender: 64 KiB every 4 ms for 200 ms, then
  silent for 500 ms, repeating.

Average offered bytes (~6.4 KiB/ms) stay below the consumer's drain rate
(10 KiB/ms), so quiet periods let the queue drain; each gamma burst
(~17.8 KiB/ms peak) overruns it and forces memory reclamation.  That
burst/lull alternation is exactly where 入口限流 and 主动溢写 behave
differently.  Message contents are derived from a fixed seed, so both
strategies see byte-identical offers at identical virtual times.
"""

from __future__ import annotations

import hashlib
import random

SEED = 20261204

TENANTS = ("alpha", "beta", "gamma")

# Timeline (virtual milliseconds).
T_START = 10.0
T_OFFER_END = 2600.0     # producers stop offering new messages
T_FAULT = 1400.0         # spill disk fills AND consumer disconnects,
                         # in the middle of the third gamma burst
T_CRASH = 2400.0         # broker process dies
T_RECOVER = 2500.0       # broker restarted from its files
T_END = 12000.0          # simulation horizon

PRODUCER_DEADLINE = 400.0    # an offer expires this long after offer time
PRODUCER_BACKOFF0 = 1.0
PRODUCER_BACKOFF_MAX = 25.0

CONSUMER_PROC_MS = 0.15          # fixed per-message processing cost
CONSUMER_BYTE_MS = 10 * 1024     # consumer drains 10 KiB/ms of payload

# Broker configuration shared by all strategies.
MEM_LIMIT = 2 * 1024 * 1024            # 2 MiB
# gamma is the bulk tenant and holds a larger reservation; alpha/beta are
# interactive.  The shared pool (limit minus reservations) is where the
# bulk tenants' large messages compete; the small-message reserve inside
# it is off-limits to large messages.
RESERVATIONS = {"alpha": 256 * 1024, "beta": 256 * 1024, "gamma": 512 * 1024}
SMALL_RESERVE = 256 * 1024
# The spill volume is sized so it never fills on its own before the
# injected fault; the fault then models an external tenant filling it.
DISK_CAPACITY = 64 * 1024 * 1024
MAX_MSG = 1 * 1024 * 1024

SMALL_LO, SMALL_HI = 512, 2048
LARGE = 64 * 1024

# gamma burst shape: ON for BURST_ON ms every BURST_PERIOD ms.  The
# average offered rate (~12.5 KiB/ms) exceeds the consumer's 10 KiB/ms,
# so the backlog trends upward all run long and every strategy must
# keep reclaiming; the bursts decide *when* the pressure peaks.
BURST_ON = 300.0
BURST_PERIOD = 600.0
GAMMA_EVERY = 3.0


def _payload(msg_id: str, size: int) -> bytes:
    """Deterministic pseudo-random payload of exactly ``size`` bytes."""
    out = bytearray()
    counter = 0
    while len(out) < size:
        out += hashlib.sha256(f"{msg_id}:{counter}".encode()).digest()
        counter += 1
    return bytes(out[:size])


class Offer:
    __slots__ = ("msg_id", "tenant", "size", "offer_at")

    def __init__(self, msg_id: str, tenant: str, size: int, offer_at: float):
        self.msg_id = msg_id
        self.tenant = tenant
        self.size = size
        self.offer_at = offer_at


def build_workload() -> list[Offer]:
    """The fixed offer script: identical for every strategy run."""
    rng = random.Random(SEED)
    offers: list[Offer] = []

    def small() -> int:
        return rng.randint(SMALL_LO, SMALL_HI)

    t = T_START
    while t <= T_OFFER_END:  # alpha: small, every 2 ms
        offers.append(Offer(f"alpha-{len(offers)}", "alpha", small(), t))
        t += 2.0

    t = T_START + 0.7
    while t <= T_OFFER_END:  # beta: small every 3 ms
        offers.append(Offer(f"beta-{len(offers)}", "beta", small(), t))
        t += 3.0

    t = T_START + 1.3
    n = 0
    while t <= T_OFFER_END:  # beta bulk lane
        offers.append(Offer(f"betaL-{n}", "beta", LARGE, t))
        t += 90.0
        n += 1

    n = 0
    window = T_START
    while window <= T_OFFER_END:  # gamma: bursts of large messages
        t = window + 0.4
        while t < window + BURST_ON and t <= T_OFFER_END:
            offers.append(Offer(f"gamma-{n}", "gamma", LARGE, t))
            n += 1
            t += GAMMA_EVERY
        window += BURST_PERIOD

    offers.sort(key=lambda o: o.offer_at)
    return offers


def payload_of(offer: Offer) -> bytes:
    return _payload(offer.msg_id, offer.size)

"""mqsim — a message-queue simulator with memory limits, disk spill and tenant reservations.

The package models a single-queue broker with:

* a global memory budget shared by tenants,
* per-tenant memory reservations plus a small-message reserve,
* disk spill (a separate spill volume that can fill up),
* a write-ahead log so that enqueue-confirmed messages survive a crash,
* pointwise delivery: per-message delivery and per-message acks, in
  original enqueue order.

Two admission strategies can be compared under an identical fixed
workload:

* ``reactive``  — 入口限流: throttle producers at the ingress and spill
  only when an enqueue actually needs the room;
* ``proactive`` — 主动溢写: a background spiller keeps free memory above
  a low-water mark so enqueues rarely wait.
"""

__all__ = ["ledger", "wal", "diskstore", "broker", "workload", "experiment"]

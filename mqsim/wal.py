"""Write-ahead log: the durability anchor for enqueue-confirmed messages.

Every enqueue that the broker confirms is first appended to the WAL and
fsynced; every consumer ack is likewise logged.  Spill commits are
logged so recovery knows which confirmed messages live in a spill
segment instead of the WAL payload.

The WAL lives on its own volume (its own directory and byte budget),
separate from the spill data volume — mirroring the standard practice of
keeping the journal away from the data files.  The fault injection in
the experiment fills the *spill* volume only.

Record format: one JSON object per line.
"""

from __future__ import annotations

import base64
import json
import os


class WAL:
    def __init__(self, path: str):
        self.path = path
        # O_DSYNC would be ideal; open in binary append and fsync
        # explicitly so the durability points are visible in the code.
        self._fh = open(path, "ab", buffering=0)

    # ------------------------------------------------------------------
    def _append(self, record: dict) -> None:
        line = json.dumps(record, separators=(",", ":")).encode("utf-8") + b"\n"
        self._fh.write(line)
        self._fh.flush()
        os.fsync(self._fh.fileno())

    # ------------------------------------------------------------------
    def log_enqueue(self, seq: int, msg_id: str, tenant: str, payload: bytes) -> None:
        self._append(
            {
                "op": "enq",
                "seq": seq,
                "id": msg_id,
                "tenant": tenant,
                "payload": base64.b64encode(payload).decode("ascii"),
            }
        )

    def log_ack(self, seq: int) -> None:
        self._append({"op": "ack", "seq": seq})

    def log_spill(self, segment: str, entries: list[tuple[int, str, int]]) -> None:
        """A spill batch committed to ``segment``.

        ``entries`` is a list of ``(seq, tenant, size)`` triples.
        """
        self._append(
            {
                "op": "spill",
                "segment": segment,
                "entries": [[seq, tenant, size] for seq, tenant, size in entries],
            }
        )

    # ------------------------------------------------------------------
    def close(self) -> None:
        self._fh.close()

    def crash(self) -> None:
        """Simulate power loss: drop the handle without any courtesy flush.

        Everything we ever wrote was fsynced at append time, so nothing
        durable is lost; this merely abandons the file object.
        """
        try:
            self._fh.close()
        except OSError:
            pass


def read_wal(path: str) -> list[dict]:
    """Replay the WAL, tolerating a torn tail record from a crash."""
    records: list[dict] = []
    if not os.path.exists(path):
        return records
    with open(path, "rb") as fh:
        for line in fh:
            line = line.strip()
            if not line:
                continue
            try:
                records.append(json.loads(line))
            except json.JSONDecodeError:
                # Torn final write after a crash: stop replay here.
                break
    return records

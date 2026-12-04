"""Spill segment store with a hard capacity budget (the "spill volume").

Segments are immutable files holding one spill batch each.  A spill
write goes to a ``*.tmp`` file first and is renamed to its final name
when the (virtual-time) write completes; a crash in between leaves a
stale ``*.tmp`` that recovery simply deletes — the WAL never referenced
it, so no confirmed message is lost.

The store enforces ``capacity``: writes that would exceed it raise
:class:`DiskFull`.  The experiment can shrink the capacity at runtime to
inject "the disk filled up" at a chosen instant.
"""

from __future__ import annotations

import os
import struct

_HEADER = struct.Struct("<QI")  # seq (u64), payload length (u32)


class DiskFull(OSError):
    pass


class SpillStore:
    def __init__(self, directory: str, capacity: int):
        self.dir = directory
        self.capacity = capacity
        os.makedirs(directory, exist_ok=True)
        self.used = 0
        self._counter = 0
        self._scan_existing()
        self.peak_used = self.used
        self.writes = 0          # committed segments
        self.bytes_written = 0   # committed payload bytes
        self.disk_full_events = 0  # writes rejected by the volume budget
        self.wasted_temp_bytes = 0  # temp bytes abandoned (failed/crashed writes)

    # ------------------------------------------------------------------
    def _scan_existing(self) -> None:
        """Size the volume and restore the segment counter.

        The counter must continue past any segment already on disk —
        reusing a name would let a later commit silently overwrite a
        segment that still holds live messages.
        """
        if not os.path.isdir(self.dir):
            return
        for name in os.listdir(self.dir):
            self.used += os.path.getsize(os.path.join(self.dir, name))
            if name.startswith("seg-"):
                number = name[4:].split(".")[0]
                if number.isdigit():
                    self._counter = max(self._counter, int(number))

    def set_capacity(self, capacity: int) -> None:
        self.capacity = capacity

    # ------------------------------------------------------------------
    def write_temp(self, entries: list[tuple[int, bytes]]) -> tuple[str, int]:
        """Write a temp segment; returns (temp_name, on-disk size).

        Raises :class:`DiskFull` when the volume has no room.
        """
        blob = bytearray()
        for seq, payload in entries:
            blob += _HEADER.pack(seq, len(payload))
            blob += payload
        size = len(blob)
        if self.used + size > self.capacity:
            self.disk_full_events += 1
            raise DiskFull(
                f"spill of {size}B exceeds volume budget "
                f"(used={self.used} cap={self.capacity})"
            )
        self._counter += 1
        name = f"seg-{self._counter:06d}.tmp"
        path = os.path.join(self.dir, name)
        with open(path, "wb") as fh:
            fh.write(bytes(blob))
            fh.flush()
            os.fsync(fh.fileno())
        self.used += size
        self.peak_used = max(self.peak_used, self.used)
        return name, size

    def commit(self, temp_name: str) -> str:
        """Atomically promote a temp segment to its final name."""
        final = temp_name[: -len(".tmp")] + ".seg"
        final_path = os.path.join(self.dir, final)
        if os.path.exists(final_path):
            raise RuntimeError(f"segment name collision: {final}")
        os.replace(os.path.join(self.dir, temp_name), final_path)
        size = os.path.getsize(final_path)
        self.writes += 1
        self.bytes_written += size
        return final

    def fail_temp(self, temp_name: str) -> None:
        """Abandon a temp segment whose (virtual) write did not commit."""
        path = os.path.join(self.dir, temp_name)
        if os.path.exists(path):
            size = os.path.getsize(path)
            os.unlink(path)
            self.used -= size
            self.wasted_temp_bytes += size

    # ------------------------------------------------------------------
    def read_segment(self, segment: str) -> dict[int, bytes]:
        """Load a committed segment: seq -> payload."""
        out: dict[int, bytes] = {}
        with open(os.path.join(self.dir, segment), "rb") as fh:
            data = fh.read()
        pos = 0
        while pos < len(data):
            seq, length = _HEADER.unpack_from(data, pos)
            pos += _HEADER.size
            out[seq] = data[pos : pos + length]
            pos += length
        return out

    def drop_segment(self, segment: str) -> None:
        path = os.path.join(self.dir, segment)
        if os.path.exists(path):
            size = os.path.getsize(path)
            os.unlink(path)
            self.used -= size

    # ------------------------------------------------------------------
    def cleanup_after_crash(self, live_segments: set[str]) -> None:
        """Recovery helper: delete temp files and unreferenced segments."""
        for name in list(os.listdir(self.dir)):
            path = os.path.join(self.dir, name)
            if name.endswith(".tmp"):
                size = os.path.getsize(path)
                os.unlink(path)
                self.used -= size
                self.wasted_temp_bytes += size
            elif name.endswith(".seg") and name not in live_segments:
                size = os.path.getsize(path)
                os.unlink(path)
                self.used -= size

    def stats(self) -> dict:
        return {
            "disk_used": self.used,
            "disk_peak": self.peak_used,
            "disk_capacity": self.capacity,
            "segments_committed": self.writes,
            "bytes_written": self.bytes_written,
            "disk_full_events": self.disk_full_events,
            "wasted_temp_bytes": self.wasted_temp_bytes,
        }

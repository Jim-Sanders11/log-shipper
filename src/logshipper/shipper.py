"""The shipper: tail a file, batch lines, ship them, checkpoint on success.

The loop is intentionally simple and the ordering is the whole point:

    read from last checkpoint  ->  batch  ->  sink.send()  ->  commit offset

The offset is committed only *after* the sink acknowledges the batch. Combined
with reading from the committed offset on startup, that yields **at-least-once**
delivery: a crash anywhere before the commit means the batch is re-shipped, so
lines are never lost (though they may be duplicated — downstream should dedupe if
it needs exactly-once).
"""

from __future__ import annotations

import asyncio
import logging
from dataclasses import dataclass

from .checkpoint import Checkpoint
from .sinks import Sink

log = logging.getLogger("logshipper")


@dataclass
class ShipperConfig:
    file_path: str
    batch_max_lines: int = 500
    poll_interval: float = 0.5


class Shipper:
    """Tails one file and ships its new lines to a sink, resumably."""

    def __init__(self, config: ShipperConfig, sink: Sink, checkpoint: Checkpoint) -> None:
        self._cfg = config
        self._sink = sink
        self._cp = checkpoint
        self._offset = checkpoint.offset(config.file_path)

    async def run(self, stop: asyncio.Event | None = None) -> None:
        """Ship until ``stop`` is set (or forever if ``stop`` is None)."""
        stop = stop or asyncio.Event()
        log.info("shipping %s from offset %d", self._cfg.file_path, self._offset)
        while not stop.is_set():
            shipped = await self._ship_available()
            if shipped == 0:
                # Nothing new; wait before polling again. This is the backpressure
                # release valve — we don't spin when the file is idle.
                try:
                    await asyncio.wait_for(stop.wait(), timeout=self._cfg.poll_interval)
                except asyncio.TimeoutError:
                    pass

    async def _ship_available(self) -> int:
        """Read, batch, and ship whatever is currently past the offset.

        Returns the number of lines shipped this call.
        """
        lines, new_offset = self._read_batch()
        if not lines:
            return 0

        # Ship first; only advance the durable offset once the sink has it.
        await self._sink.send(lines)
        self._cp.commit(self._cfg.file_path, new_offset)
        self._offset = new_offset
        log.debug("shipped %d lines, offset now %d", len(lines), new_offset)
        return len(lines)

    def _read_batch(self) -> tuple[list[str], int]:
        """Read up to ``batch_max_lines`` complete lines starting at the offset.

        Only whole lines (terminated by ``\\n``) are shipped; a trailing partial
        line is left for the next read so we never ship half a record. The
        returned offset points just past the last complete line consumed.
        """
        lines: list[str] = []
        offset = self._offset
        try:
            with open(self._cfg.file_path, "rb") as fh:
                fh.seek(self._offset)
                while len(lines) < self._cfg.batch_max_lines:
                    raw = fh.readline()
                    if not raw or not raw.endswith(b"\n"):
                        # EOF or a partial final line: stop, leave it for later.
                        break
                    lines.append(raw.decode("utf-8", errors="replace").rstrip("\n"))
                    offset = fh.tell()
        except FileNotFoundError:
            # File rotated away or not yet created; nothing to do this tick.
            return [], self._offset
        return lines, offset

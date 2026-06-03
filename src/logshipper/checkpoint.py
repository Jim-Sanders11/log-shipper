"""Durable byte-offset checkpointing.

The checkpoint is what makes shipping *resumable*: it records how many bytes of
each file have been successfully shipped, so a restarted shipper picks up exactly
where it left off instead of re-reading from the top (duplicates) or skipping the
tail (data loss).

The offset is persisted only *after* a batch is acknowledged by the sink. That
ordering is deliberate and is what gives the pipeline its **at-least-once**
guarantee: if the process dies between "sink accepted the batch" and "offset
written", the batch is re-shipped on restart — a duplicate, never a loss.
"""

from __future__ import annotations

import json
import os
import tempfile
from pathlib import Path


class Checkpoint:
    """A JSON file mapping ``file path -> last shipped byte offset``."""

    def __init__(self, path: str | os.PathLike[str]) -> None:
        self._path = Path(path)
        self._offsets: dict[str, int] = {}
        self._load()

    def _load(self) -> None:
        if self._path.exists():
            self._offsets = json.loads(self._path.read_text())

    def offset(self, file_path: str) -> int:
        """Return the last durably-shipped offset for ``file_path`` (0 if unseen)."""
        return self._offsets.get(file_path, 0)

    def commit(self, file_path: str, offset: int) -> None:
        """Record ``offset`` for ``file_path`` and persist atomically.

        The write goes to a temp file in the same directory and is then renamed
        over the target. ``os.replace`` is atomic on POSIX and Windows, so a
        crash mid-write can never leave a half-written, corrupt checkpoint.
        """
        self._offsets[file_path] = offset
        self._path.parent.mkdir(parents=True, exist_ok=True)
        fd, tmp = tempfile.mkstemp(dir=self._path.parent, suffix=".tmp")
        try:
            with os.fdopen(fd, "w") as fh:
                json.dump(self._offsets, fh)
                fh.flush()
                os.fsync(fh.fileno())
            os.replace(tmp, self._path)
        except BaseException:
            os.unlink(tmp)
            raise

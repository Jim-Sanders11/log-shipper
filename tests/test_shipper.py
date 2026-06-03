"""Tests for the resumable, at-least-once shipping behaviour."""

from __future__ import annotations

import asyncio

import pytest

from logshipper.checkpoint import Checkpoint
from logshipper.shipper import Shipper, ShipperConfig


class CollectingSink:
    """Records every batch it receives; can be told to fail once."""

    def __init__(self) -> None:
        self.batches: list[list[str]] = []
        self.fail_next = False

    async def send(self, lines):
        if self.fail_next:
            self.fail_next = False
            raise RuntimeError("simulated sink failure")
        self.batches.append(list(lines))

    @property
    def all_lines(self) -> list[str]:
        return [line for batch in self.batches for line in batch]


def write_lines(path, lines):
    with open(path, "a") as fh:
        for line in lines:
            fh.write(line + "\n")


def test_ships_only_complete_lines(tmp_path):
    log = tmp_path / "app.log"
    write_lines(log, ["alpha", "beta"])
    # A trailing partial line (no newline) must NOT be shipped yet.
    with open(log, "a") as fh:
        fh.write("partial-no-newline")

    sink = CollectingSink()
    shipper = Shipper(ShipperConfig(str(log)), sink, Checkpoint(tmp_path / "cp.json"))

    asyncio.run(shipper._ship_available())
    assert sink.all_lines == ["alpha", "beta"]


def test_resumes_from_checkpoint_after_restart(tmp_path):
    log = tmp_path / "app.log"
    cp_path = tmp_path / "cp.json"
    write_lines(log, ["one", "two"])

    sink1 = CollectingSink()
    s1 = Shipper(ShipperConfig(str(log)), sink1, Checkpoint(cp_path))
    asyncio.run(s1._ship_available())
    assert sink1.all_lines == ["one", "two"]

    # More lines arrive, then a "restart": brand-new shipper + fresh checkpoint
    # object reading the same persisted file.
    write_lines(log, ["three"])
    sink2 = CollectingSink()
    s2 = Shipper(ShipperConfig(str(log)), sink2, Checkpoint(cp_path))
    asyncio.run(s2._ship_available())

    # The restarted shipper must ship ONLY the new line, not re-ship one/two.
    assert sink2.all_lines == ["three"]


def test_at_least_once_on_sink_failure(tmp_path):
    """If the sink fails, the offset is not advanced, so the batch re-ships."""
    log = tmp_path / "app.log"
    cp_path = tmp_path / "cp.json"
    write_lines(log, ["x", "y"])

    sink = CollectingSink()
    sink.fail_next = True
    shipper = Shipper(ShipperConfig(str(log)), sink, Checkpoint(cp_path))

    # First attempt: sink raises, nothing committed.
    with pytest.raises(RuntimeError):
        asyncio.run(shipper._ship_available())
    assert sink.all_lines == []
    assert Checkpoint(cp_path).offset(str(log)) == 0  # not advanced

    # Retry succeeds and the lines are delivered (at-least-once: never lost).
    asyncio.run(shipper._ship_available())
    assert sink.all_lines == ["x", "y"]

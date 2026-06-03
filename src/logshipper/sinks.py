"""Sinks: where shipped log lines go.

A sink is anything that can durably accept a batch of lines. The shipper only
commits a checkpoint once ``send`` returns without raising, so a sink must raise
on failure (never silently drop) for the at-least-once contract to hold.
"""

from __future__ import annotations

import asyncio
import sys
from typing import Protocol, Sequence


class Sink(Protocol):
    """Accepts a batch of log lines, raising on any delivery failure."""

    async def send(self, lines: Sequence[str]) -> None: ...


class StdoutSink:
    """Writes batches to stdout. Useful for demos and as a smoke test."""

    async def send(self, lines: Sequence[str]) -> None:
        for line in lines:
            sys.stdout.write(line + "\n")
        sys.stdout.flush()


class HTTPSink:
    """POSTs each batch as newline-delimited text to an HTTP endpoint.

    Retries with exponential backoff so a transient 5xx or network blip does not
    fail the batch (which would re-ship it from the last checkpoint anyway, but
    retrying in place avoids needless duplicates). After ``max_retries`` it
    raises, leaving the checkpoint un-advanced so the batch is retried later.
    """

    def __init__(
        self,
        url: str,
        *,
        max_retries: int = 5,
        base_delay: float = 0.5,
        session=None,
    ) -> None:
        self._url = url
        self._max_retries = max_retries
        self._base_delay = base_delay
        self._session = session  # injectable for tests

    async def send(self, lines: Sequence[str]) -> None:
        import aiohttp

        payload = "\n".join(lines).encode("utf-8")
        session = self._session or aiohttp.ClientSession()
        owns_session = self._session is None
        try:
            attempt = 0
            while True:
                try:
                    async with session.post(self._url, data=payload) as resp:
                        if resp.status >= 500:
                            raise RuntimeError(f"sink returned {resp.status}")
                        resp.raise_for_status()
                    return
                except Exception:
                    attempt += 1
                    if attempt > self._max_retries:
                        raise
                    # Exponential backoff: 0.5s, 1s, 2s, 4s, ...
                    await asyncio.sleep(self._base_delay * (2 ** (attempt - 1)))
        finally:
            if owns_session:
                await session.close()

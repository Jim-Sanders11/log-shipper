"""Command-line entry point for log-shipper."""

from __future__ import annotations

import argparse
import asyncio
import logging
import signal

from .checkpoint import Checkpoint
from .shipper import Shipper, ShipperConfig
from .sinks import HTTPSink, StdoutSink


def build_parser() -> argparse.ArgumentParser:
    p = argparse.ArgumentParser(
        prog="log-shipper",
        description="Tail a log file and ship new lines to a sink, resumably.",
    )
    p.add_argument("file", help="path to the log file to tail")
    p.add_argument(
        "--sink",
        choices=["stdout", "http"],
        default="stdout",
        help="where to ship lines (default: stdout)",
    )
    p.add_argument("--url", help="endpoint URL (required for --sink http)")
    p.add_argument(
        "--checkpoint",
        default=".logshipper-checkpoint.json",
        help="path to the durable offset file",
    )
    p.add_argument("--batch", type=int, default=500, help="max lines per batch")
    p.add_argument("--poll", type=float, default=0.5, help="idle poll interval (seconds)")
    p.add_argument("-v", "--verbose", action="store_true")
    return p


async def _run(args: argparse.Namespace) -> None:
    if args.sink == "http":
        if not args.url:
            raise SystemExit("--url is required when --sink http")
        sink = HTTPSink(args.url)
    else:
        sink = StdoutSink()

    config = ShipperConfig(
        file_path=args.file,
        batch_max_lines=args.batch,
        poll_interval=args.poll,
    )
    shipper = Shipper(config, sink, Checkpoint(args.checkpoint))

    stop = asyncio.Event()
    loop = asyncio.get_running_loop()
    for sig in (signal.SIGINT, signal.SIGTERM):
        loop.add_signal_handler(sig, stop.set)

    await shipper.run(stop)


def main() -> None:
    args = build_parser().parse_args()
    logging.basicConfig(
        level=logging.DEBUG if args.verbose else logging.INFO,
        format="%(asctime)s %(levelname)s %(name)s %(message)s",
    )
    asyncio.run(_run(args))


if __name__ == "__main__":
    main()

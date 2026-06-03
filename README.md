# log-shipper

> Tail log files and **ship** them to a sink — with **batching**, **backpressure**,
> retrying delivery, and **resumable checkpoints** that give it **at-least-once**
> semantics across restarts. A small, readable take on the core of tools like
> Fluent Bit and Vector.

[![License: Apache 2.0](https://img.shields.io/badge/License-Apache_2.0-blue.svg)](./LICENSE)
[![Python 3.10+](https://img.shields.io/badge/python-3.10%2B-blue.svg)](https://www.python.org/)
[![asyncio](https://img.shields.io/badge/asyncio-native-orange.svg)](https://docs.python.org/3/library/asyncio.html)

A log shipper looks trivial — "read lines, send them" — until you ask the
question that defines the whole problem: **what happens when the process
restarts?** If it re-reads from the top you get duplicates and double-counted
metrics; if it skips ahead you silently lose logs. The answer is a **durable
checkpoint** committed in the right order relative to delivery. Get that ordering
right and you have at-least-once delivery; get it wrong and you have a data-loss
bug that only shows up during an incident.

This project is built around that ordering.

> Author: **Jim Sanders** · License: Apache-2.0

---

## How it works

```mermaid
flowchart LR
    F[("log file")] -->|"read from\nlast offset"| T["Shipper\n(batch complete lines)"]
    T -->|"send(batch)"| S["Sink\n(stdout / HTTP)"]
    S -->|"ack (no exception)"| CP[("checkpoint\noffset file")]
    CP -.->|"on restart: resume here"| T
```

The loop, and the one ordering rule that matters:

```
read from committed offset  →  batch complete lines  →  sink.send()  →  commit offset
```

The offset is committed **only after** the sink acknowledges the batch:

- **Crash before `send` returns** → offset not advanced → batch re-ships on
  restart. *Duplicate, never a loss.*
- **Crash after `send`, before commit** → same: batch re-ships. *Duplicate,
  never a loss.*

That is **at-least-once** delivery. Exactly-once would require the sink to
dedupe (e.g. on a line hash or sequence id); this shipper deliberately stops at
at-least-once and documents it, because that's the honest contract a file tailer
can offer.

### Other details that bite in production

- **Only complete lines ship.** A trailing partial line (no `\n`) is left in
  place until the writer finishes it, so a half-written record is never shipped.
- **Atomic checkpoint writes.** The offset file is written to a temp file then
  `os.replace`'d over the target — a crash mid-write can't corrupt it.
- **Backpressure / no busy-spin.** When the file is idle the loop waits
  `poll_interval` rather than hot-looping the CPU.
- **Retrying HTTP sink.** Transient 5xx / network errors retry with exponential
  backoff before the batch is failed back to the checkpoint logic.

## Project layout

```
src/logshipper/
  checkpoint.py   # durable, atomic byte-offset store (the at-least-once anchor)
  shipper.py      # the read → batch → send → commit loop
  sinks.py        # Sink protocol + StdoutSink + retrying HTTPSink
  cli.py          # argparse entry point, graceful SIGINT/SIGTERM shutdown
tests/
  test_shipper.py # complete-lines-only, resume-after-restart, at-least-once
```

## Install & run

```bash
pip install -e ".[dev]"

# Ship a file's new lines to stdout (great for trying it out):
log-shipper /var/log/app.log --sink stdout

# Ship to an HTTP collector, 1000 lines/batch:
log-shipper /var/log/app.log --sink http --url http://collector:8080/ingest --batch 1000
```

Watch the resume behaviour: run it, append lines to the file, stop it with
Ctrl-C, append more, and start it again — it picks up exactly where it left off,
using the `.logshipper-checkpoint.json` it wrote.

## Test

```bash
pytest
```

The tests use a fake collecting sink and a temp directory — no network, no real
sleeping. They assert the three properties that matter:

1. only complete (newline-terminated) lines are shipped,
2. a restarted shipper resumes from the checkpoint and does not re-ship,
3. a sink failure leaves the offset un-advanced, so the batch re-ships
   (at-least-once).

## License

Apache-2.0 — see [LICENSE](./LICENSE).

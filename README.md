# Identity Sync Pipeline

Identity Sync Pipeline synchronizes access changes for service accounts, API keys, OAuth apps, and AI agents from third-party integrations. It exposes each non-human identity's current access over gRPC.

## Overview

The pipeline keeps access state correct under at-least-once delivery, including when events arrive more than once or out of source order.

## Architecture

The Kafka consumer applies integration events to Postgres. Clients query the resulting access state through `AccessService.GetAccess`.

## Design Decisions

- **Transactional deduplication.** The consumer records each event ID in `processed_events` in the same transaction that applies the event. Redelivery is a no-op.
- **Source version checks.** Each event carries the identity's source version. The consumer records events older than the stored version as `stale` and skips them, preventing a delayed admin grant from overwriting newer read-only access.
- **Per-identity ordering.** Kafka events are keyed by identity ID, so all events for an identity go to the same partition. The consumer locks the identity row with `SELECT ... FOR UPDATE` while applying the event.
- **Retries and dead-letter handling.** The consumer retries transient database failures such as lost connections, serialization failures, and deadlocks with exponential backoff. It sends permanent failures such as malformed JSON or an unknown event kind or operation directly to the dead-letter topic, with the reason, detail, and source offset in the headers. Events that exhaust their retries also go to the dead-letter topic.
- **Offset commits after a final outcome.** Auto-commit is disabled. The consumer commits the offset after it applies an event, skips it, or durably writes it to the dead-letter topic. A crash before the commit causes redelivery.

## Getting Started

### Prerequisites

Install Python 3.11+, a JDK 17+, and Postgres binaries on `PATH`, and extract an [Apache Kafka 3.9](https://kafka.apache.org/downloads) release.

### Install, Run, and Test

```sh
python -m venv .venv && .venv/bin/pip install -e ".[dev]"
PATH=.venv/bin:$PATH scripts/gen_proto.sh
KAFKA_HOME=/path/to/kafka_2.13-3.9.1 scripts/dev_up.sh
.venv/bin/pytest -q
.venv/bin/python scripts/bench.py --events 20000 --identities 2000
scripts/dev_down.sh
```

The test suite covers event validation and storage with unit tests and exercises the real Kafka broker and Postgres database. The end-to-end test produces and consumes duplicates, a late event, and two poison messages, then checks the dead-letter topic and queries the result over gRPC.

## Results

The following `scripts/bench.py` results were measured on a 2017 Intel i5 MacBook with a single consumer and 6 partitions.

```
events: 20000 (redelivered 1949, late 1771)
outcomes: {'applied': 16441, 'stale': 1610, 'duplicate': 1949}
consumed 20000 in 53.6s = 373 events/s (single consumer)
identities at wrong version: 0 of 2000
```

This benchmark uses one transaction and one synchronous offset commit per event.

## Roadmap

- Batch commits and run one consumer per partition to improve throughput.
- Add metrics, tracing, and SLO alerting to the existing logging and dead-letter handling.
- Introduce a schema registry for JSON events.
- Run an authenticated, multi-broker Kafka cluster.

## Repository Structure

| Path | What |
|---|---|
| `src/idsync/events.py` | Event schema and validation (`InvalidEvent` = permanent failure) |
| `src/idsync/store.py` | Postgres apply logic: dedupe, version check, full entitlement replace |
| `src/idsync/consumer.py` | Kafka consumer loop, retries with backoff, dead-letter topic |
| `src/idsync/server.py` | gRPC `AccessService.GetAccess` |
| `proto/access.proto` | gRPC contract |
| `scripts/dev_up.sh` | Local Postgres + single-node Kafka (KRaft, no ZooKeeper, no Docker) |
| `scripts/bench.py` | Throughput and correctness run with duplicates and late events |

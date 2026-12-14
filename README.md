# funnelcake

> Self-hostable product analytics in one Go binary: a columnar event store, funnels, retention cohorts and a dashboard builder.

![CI](https://github.com/Striv11/funnelcake/actions/workflows/ci.yml/badge.svg)

**Live demo:** https://striv11.github.io/funnelcake/ (landing page now; interactive WASM demo planned for days 5 to 7)

## Problem
Teams that want to know "where do users drop off?" and "do they come back?" usually choose between sending behavioural data to a third-party SaaS or operating a heavy stack (ClickHouse, Kafka, a BI tool). Small products need something they can run from a single binary, with data staying on their own disk.

## Motivation
Product analytics is a great fit for a column store: events are append-only, queries scan a few columns over many rows, and values repeat heavily. Building it from scratch explores dictionary and delta encoding, checksummed immutable segments, write-ahead logging, and query execution on dictionary ids instead of strings.

## Architecture
```mermaid
flowchart LR
  T[JS tracker] -->|POST /v1/events| I[Ingest API]
  I --> W[WAL]
  I --> M[Memtable]
  M -->|flush| S[(Immutable column segments)]
  S --> Q[Query engine: filters, group-by, funnels, retention]
  Q --> D[Dashboard]
```
Invariants:
- Segments are immutable, sorted by time, and carry a CRC32; corrupt files are rejected, never half-read.
- Columns decode lazily, so a query touches only the columns it references.
- Accepted events are in the WAL (fsynced) before the API acknowledges them. WAL records are length+CRC framed; a torn tail is truncated on replay.
- A flush writes `seg-N.fcs` via tmp+rename, then deletes `wal-N.log`; a crash in between is detected on open and the stale WAL dropped, so no duplicates.

Segment layout: `FCSG1 | rows | ncols | (name, kind, length, data)* | crc32`. Timestamps are zigzag-varint deltas; strings are dictionary encoded.

## Ingest API
`POST /v1/events` with `{"events":[{"name":"signup","user":"u1","time":<unix ms, optional>,"props":{"plan":"pro"}}]}`.
Returns `202 {accepted:n}`, `400` with a `problems` list, `413` for bodies over 1 MiB, `429` (with `Retry-After`) when a per-IP token bucket is empty. Max 500 events per batch.

## Setup
Requires Go 1.22+.
```
bash check.sh      # gofmt check, go vet, go test -race
go test -bench . ./columnar
```

## Demo
**Planned.** Day 1 ships the storage format only. The target demo: open the Pages site, see a seeded dashboard (trend, funnel, retention), build your own funnel in the browser with the engine running as WebAssembly, and nothing leaves your device.

## Design decisions & trade-offs
- Dictionary encoding over general compression: it keeps filters as integer compares and needs no dependencies.
- Properties are string-typed columns (absent = empty string) for simplicity; numeric properties are a stretch goal.
- One CRC for the whole segment favours simple, strict validation over partial recovery.

## Roadmap
- [x] Day 1: columnar segment format
- [x] Day 2: ingest API and WAL
- [ ] Day 3: query engine
- [ ] Day 4: funnels and retention
- [ ] Day 5: tracker and dashboard
- [ ] Day 6: WASM demo and dashboard builder
- [ ] Day 7: polish and release

See [PLAN.md](PLAN.md) for acceptance criteria.

## License
MIT. See [LICENSE](LICENSE).

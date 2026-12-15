# Work log

Newest entries at the bottom. Each entry records what actually changed, what was learned, and what comes next.

## 2026-12-14: Day 1
- Chose funnelcake (Go, product analytics) from the backlog: a different language and domain from the recent TypeScript projects.
- Built the `columnar` package: zigzag-varint delta int columns, dictionary string columns, and a checksummed segment format with lazy per-column decoding.
- Tests cover extreme values, compactness of sorted timestamps, malformed input, every single-byte flip and every truncation of a segment, and a 2,000-event random round trip.
- Added a placeholder landing page and the Pages workflow so the deploy path is proven early.
- Learned: a whole-file CRC makes the corruption test exhaustive and cheap.
- Next: ingest API with WAL and flushing (day 2).

## 2026-12-15: Day 2
- Added `store`: fsynced write-ahead log (length + CRC32 framed JSON batches), memtable, and threshold flush to immutable segment files (tmp + rename).
- Recovery tests: replay after simulated kill -9, torn tail truncation, corrupt record stops replay, crash between segment write and WAL removal (no duplicates), stale tmp cleanup.
- Added `ingest`: `POST /v1/events` with validation (names, sizes, timestamp window, batch and body limits) returning reasons, plus a per-IP token-bucket limiter with an injectable clock for deterministic tests.
- Learned: naming WAL and segment by the same generation number makes crash-recovery a simple "segment exists, so drop WAL" rule.
- Not done yet: the `serve` binary wiring (planned with the dashboard on day 5); the limiter keys on RemoteAddr, so behind a proxy it needs a trusted-header option.
- Next: query engine with dictionary-id filters, group-by and an oracle property test (day 3).

## 2026-12-16: Day 3
- Added `query`: eq/neq/in filters on name, user and props, group-by, time buckets (floor division, so negative timestamps bucket correctly), count and distinct users.
- Filters resolve against each segment's dictionary once into a match table, so rows are tested by id; time range uses binary search on the sorted time column; segments where a filter cannot match are skipped.
- Added `Store.Scan`, which visits flushed segments and the memtable under one lock so a concurrent flush cannot duplicate or drop events in a query.
- Tests: 1,000 random queries over multi-segment data vs a row-based oracle (also asserts the generator yields non-empty results), hand-computed case, validation, store scan. Benchmark: ~19M rows/s over 1M events.
- Learned: my oracle initially disagreed on `From==0`; the spec now states 0 means unbounded on that side.
- Next: ordered funnels with conversion window and retention cohorts (day 4).

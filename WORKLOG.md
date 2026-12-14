# Work log

Newest entries at the bottom. Each entry records what actually changed, what was learned, and what comes next.

## 2026-12-14: Day 1
- Chose funnelcake (Go, product analytics) from the backlog: a different language and domain from the recent TypeScript projects.
- Built the `columnar` package: zigzag-varint delta int columns, dictionary string columns, and a checksummed segment format with lazy per-column decoding.
- Tests cover extreme values, compactness of sorted timestamps, malformed input, every single-byte flip and every truncation of a segment, and a 2,000-event random round trip.
- Added a placeholder landing page and the Pages workflow so the deploy path is proven early.
- Learned: a whole-file CRC makes the corruption test exhaustive and cheap.
- Next: ingest API with WAL and flushing (day 2).

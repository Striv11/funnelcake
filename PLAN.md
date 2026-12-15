# Plan

Seven-day arc. Every milestone has acceptance criteria that can be checked by a test or a command.

| Day | Milestone | Acceptance criteria | Status |
|-----|-----------|---------------------|--------|
| 1 | Columnar segment format | `columnar` package: delta-varint int columns and dictionary string columns round-trip (incl. extreme values); segments are time-sorted, checksummed (any single byte flip or truncation is rejected), and columns decode lazily; `bash check.sh` passes; landing page placeholder deploys via Pages | [x] |
| 2 | Ingest API and durability | `POST /v1/events` accepts batches, validates names, sizes and timestamps (400s with reasons); a write-ahead log makes accepted events survive `kill -9` (test replays WAL); memtable flushes to segment files at a threshold; per-IP token-bucket limit returns 429 | [x] |
| 3 | Query engine | Filter (eq, neq, in) on name and props using dictionary ids, group-by prop, time buckets, count and unique-users; results match a naive row-based oracle on 1,000 random queries (property test); benchmark reports rows/s over 1M events | [x] |
| 4 | Funnels and retention | Ordered funnels with a conversion window (step counts and drop-off) and weekly/daily retention cohorts; hand-computed fixtures pass; funnel computation over 1M events under 1s on CI | [ ] |
| 5 | Tracker and dashboard | A <2 KB JS tracker snippet batches events with `sendBeacon`; `funnelcake serve` serves a responsive dashboard (light/dark, empty state, keyboard shortcuts) with trend, funnel and retention charts; `funnelcake seed` generates demo data | [ ] |
| 6 | WASM demo and dashboard builder | Go engine compiled to WASM powers a Pages demo with built-in sample data and no server; users can add, rearrange and save chart tiles (localStorage); Playwright e2e tests cover empty state, building a funnel and saving a dashboard | [ ] |
| 7 | Polish and release | Performance budgets enforced in CI (bundle size, query benchmarks); screenshots in README; docs for self-hosting (Dockerfile, config flags); error and loading states; tagged v0.1.0 | [ ] |

## Stretch
- Session and path-flow (Sankey) analysis
- Segment compaction and retention-based deletion
- SQL-ish query box

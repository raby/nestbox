# Changelog

All notable changes to nestbox are recorded here. The format follows
[Keep a Changelog](https://keepachangelog.com/en/1.1.0/), and the project uses
[Semantic Versioning](https://semver.org/). Until 1.0, a minor version may change the API.

## [0.3.0] - 2026-12-06

### Added

- Poison events: `WithMaxAttempts(n)` (a `StoreOption` for `NewPostgresStore`) parks an event after
  `n` failed deliveries, so one event its handler can never accept no longer blocks the outbox.
  Parked events stay in the table and are skipped by drains. Off by default: without the option,
  events retry forever, as in 0.2.
- Every failed delivery is now recorded on the row (`attempts`, `last_error`, capped at 2000 bytes),
  and the drain error says when a failure parked the event.
- `PostgresStore.Parked(ctx, limit)` lists parked events with their attempts, last error and parked
  time; `PostgresStore.Requeue(ctx, ids...)` puts them back in line with the count cleared.

### Changed

- `Schema` adds the `attempts`, `last_error` and `parked_at` columns and replaces the
  `idx_outbox_unpublished` index with `idx_outbox_ready`, which also leaves out parked rows.

### Upgrading from 0.2

Run `nestbox.Schema` again (the example worker does this at startup). It is idempotent and upgrades
an existing table in place: `ADD COLUMN IF NOT EXISTS` for the new columns (with a constant default,
so no table rewrite), then the new index is built and the old one dropped. On a very large outbox,
prune first, or build `idx_outbox_ready` yourself with `CREATE INDEX CONCURRENTLY` beforehand; Schema
then skips it. `NewPostgresStore(db)` still compiles unchanged.

## [0.2.0] - 2026-12-01

### Added

- `PostgresStore.Prune(ctx, olderThan)` deletes events published more than `olderThan` ago and
  returns how many it removed. Unpublished events are never touched, and age is measured with the
  database clock.
- `WithMaxBackoff(d)`: consecutive drain errors now back off exponentially (the interval, then
  doubling, up to 30s by default) instead of retrying on every tick. The first successful drain
  resets it, and the log line carries `consecutive_failures` and `retry_in`.
- Runnable examples on pkg.go.dev for `Append`, `NewRelay` and `Prune`.
- CI: gofmt, vet and race-enabled tests on Go stable and oldstable, plus the Postgres integration
  and concurrency tests against a real database. A tag now creates a GitHub Release from this file.

### Changed

- Requires Go 1.26 or later (was 1.23, which is past end of life). The demo image builds on
  `golang:1.26`.

## [0.1.0] - 2026-10-05

### Added

- First release: `Append` inside the caller's transaction, a `Relay` that drains with
  `FOR UPDATE SKIP LOCKED`, the Postgres store and schema, and a separate `example` module with the
  worker, the producer and the integration tests.

[0.3.0]: https://github.com/raby/nestbox/compare/v0.2.0...v0.3.0
[0.2.0]: https://github.com/raby/nestbox/compare/v0.1.0...v0.2.0
[0.1.0]: https://github.com/raby/nestbox/releases/tag/v0.1.0

# nestbox

[![CI](https://github.com/raby/nestbox/actions/workflows/ci.yml/badge.svg)](https://github.com/raby/nestbox/actions/workflows/ci.yml)
[![Go Reference](https://pkg.go.dev/badge/github.com/raby/nestbox.svg)](https://pkg.go.dev/github.com/raby/nestbox)

A tiny, **zero-dependency** [transactional outbox](https://microservices.io/patterns/data/transactional-outbox.html) for Postgres, in Go.

Write your event in the **same transaction** as the business change that caused it, and a relay delivers
it **at-least-once** — so you never lose an event to a crash between "commit the row" and "publish the
message", and you never publish one for a transaction that rolled back. The relay claims work with
`SELECT … FOR UPDATE SKIP LOCKED`, so you can run **as many workers as you like**: they share the
backlog without double-delivering or blocking each other.

The library module imports only the Go standard library (`database/sql`), so `go get
github.com/raby/nestbox` pulls in nothing else. A Postgres driver is needed only to open the
connection; the runnable worker and producer that use one live in a separate `example/` module (see
[Project layout](#project-layout)), so the dependency never reaches a consumer of the library.

## The idea

A service that both writes to its database and publishes events has a dual-write problem: commit the
row then crash before publishing, and the event is lost; publish then roll back, and you've announced
something that never happened. The outbox makes the event part of the same transaction:

```go
tx, _ := db.BeginTx(ctx, nil)

// ... your business write(s) on tx ...

_ = nestbox.Append(ctx, tx, nestbox.Event{
    ID:            newUUID(),
    AggregateType: "sighting",
    AggregateID:   sightingID,
    Type:          "SightingRecorded",
    Payload:       []byte(`{"species":"Turdus merula"}`),
    OccurredAt:    time.Now().UTC(),
})

tx.Commit() // the row and the event commit together, or neither does
```

A relay then drains the outbox and delivers each event to your `Handler`:

```go
sink := nestbox.HandlerFunc(func(ctx context.Context, e nestbox.Event) error {
    return publishToKafka(ctx, e) // or SNS, a webhook, anything
})

relay := nestbox.NewRelay(nestbox.NewPostgresStore(db), sink)
relay.Run(ctx) // blocks until ctx is cancelled; run several for throughput
```

## Guarantees

- **At-least-once.** A drain locks a batch, delivers it, and marks it published in one transaction. If
  the handler fails, the transaction rolls back and the batch is retried later — so handlers must be
  **idempotent**.
- **A poison event can be parked, not lost.** With `WithMaxAttempts(n)`, an event whose handler has
  failed `n` times is set aside so the events behind it flow again. It stays in the table, with its
  attempt count and last error, until you requeue it.
- **Safe to run concurrently.** `FOR UPDATE SKIP LOCKED` hands each relay a disjoint set of rows, so
  horizontal scaling is just running more workers. No leader election, no partitioning.
- **Best-effort FIFO, not a total order.** A single drain claims and delivers oldest-first
  (`ORDER BY occurred_at`), but ordering is *not* a guarantee across the whole stream: run several
  relays and each takes a disjoint set with no ordering between them, and even one relay can deliver a
  slow-committing older event after a faster newer one. Don't rely on nestbox for strict ordering; rely
  on it for at-least-once delivery.

## Run the demo

```sh
docker compose up --build -d        # Postgres + the relay worker
docker compose run --rm producer    # enqueue 5 events in one transaction
docker compose logs worker          # watch them get published
docker compose down -v
```

Scale the relay and watch SKIP LOCKED share the work:

```sh
docker compose up --build -d --scale worker=3
```

## Operating

A few things worth knowing before you run this in anger:

- **Handlers run inside the claiming transaction.** A batch holds its rows locked (and a database
  connection, and the VACUUM horizon) for as long as delivery takes, so keep handlers fast and lower
  the batch size if a handler does slow per-event I/O. This is the deliberate trade for the clean
  all-or-nothing rollback.
- **Prune published rows.** nestbox never deletes anything on its own; the partial index keeps the
  claim query fast regardless, but the table grows forever otherwise. Call
  `store.Prune(ctx, 7*24*time.Hour)` periodically (a cron job, or a ticker beside the relay) to delete
  events published more than a week ago. Unpublished events are never touched.
- **Drain errors back off.** A failed drain (a database outage, say) is logged and retried after the
  interval, then twice that, then four times, up to `WithMaxBackoff` (30s by default); the first
  successful drain resets it. The relay never gives up on its own; cancel its context to stop it.
- **Park poison events.** An event the handler can never accept fails its batch on every drain and
  holds up everything behind it. Every failure is counted (`attempts`, `last_error` on the row);
  with `NewPostgresStore(db, nestbox.WithMaxAttempts(5))` the fifth failure parks it, and drains skip
  it from then on. Parking is off by default, so a store without the option retries forever, as
  before. Watch `store.Parked(ctx, 100)` (alert when it isn't empty), fix the cause, then
  `store.Requeue(ctx, ids...)` puts the events back in line with their count cleared. Parked events
  are never pruned.

  Pick the limit with outages in mind: a destination that is down fails every event, so a low limit
  would park healthy events too. Requeue brings them back, but a limit comfortably above a normal
  outage's worth of drains avoids the round trip.

## Payload

`Event.Payload` is stored in a `jsonb` column, so it must be valid, non-empty JSON. jsonb normalizes on
the round-trip (insignificant whitespace dropped, object keys reordered), so the delivered bytes are
JSON-equal to what you appended, not byte-identical. If you need byte-exact payloads, use a `text` or
`bytea` column instead.

## Schema

`nestbox.Schema` holds the DDL (an `outbox` table plus a partial index on rows waiting for delivery).
Apply it with your migration tool, or run it at startup as the example worker does. Every statement is
idempotent, and running it against a 0.1 or 0.2 table upgrades it in place: three columns are added
(`attempts`, `last_error`, `parked_at`) and the old index is replaced by one that also leaves out
parked rows.

## Project layout

```
.            the nestbox library module — stdlib only, no dependencies
example/     a separate module: the worker, the producer, and the Postgres integration tests
```

The driver (pgx) and the integration tests live in `example/` precisely so the library module stays
dependency-free for anyone who imports it.

## Test

```sh
go test ./...                       # library unit tests, no database needed

cd example                          # the Postgres-backed integration + concurrency tests
DATABASE_URL=postgres://nestbox:nestbox@localhost:5432/nestbox?sslmode=disable go test ./...
```

The integration tests skip unless `DATABASE_URL` is set, so both commands stay green without a database.
CI runs both, with a Postgres service, on the two supported Go releases, and fails if the integration
tests were skipped. nestbox needs Go 1.26 or later.

See [CHANGELOG.md](CHANGELOG.md) for what changed in each release.

## License

MIT — see [LICENSE](LICENSE).

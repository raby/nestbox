package nestbox

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
	"strconv"
	"strings"
	"time"
	"unicode/utf8"
)

// Schema is the DDL for the outbox table. Apply it with your migration tool, or run it at startup
// (the example worker does the latter). Every statement is idempotent, so it is safe to run on every
// start, and running it against a nestbox 0.1 or 0.2 table upgrades it in place: the ALTERs add the
// columns 0.3 introduced, and the old index gives way to one matching the new claim query.
//
// published_at IS NULL means "not yet delivered". attempts and last_error record failed deliveries;
// parked_at is set when an event is parked after too many (see WithMaxAttempts), and parked events
// are left out of the claim. The partial index covers exactly the claimable rows, so the claim stays
// fast as delivered and parked rows pile up.
const Schema = `
CREATE TABLE IF NOT EXISTS outbox (
    id             UUID PRIMARY KEY,
    aggregate_type TEXT        NOT NULL,
    aggregate_id   TEXT        NOT NULL,
    event_type     TEXT        NOT NULL,
    payload        JSONB       NOT NULL,
    occurred_at    TIMESTAMPTZ NOT NULL,
    published_at   TIMESTAMPTZ
);
ALTER TABLE outbox ADD COLUMN IF NOT EXISTS attempts   INTEGER NOT NULL DEFAULT 0;
ALTER TABLE outbox ADD COLUMN IF NOT EXISTS last_error TEXT;
ALTER TABLE outbox ADD COLUMN IF NOT EXISTS parked_at  TIMESTAMPTZ;
CREATE INDEX IF NOT EXISTS idx_outbox_ready ON outbox (occurred_at) WHERE published_at IS NULL AND parked_at IS NULL;
DROP INDEX IF EXISTS idx_outbox_unpublished;
`

const (
	// pruneSQL measures age with the database clock, the same clock that stamped published_at.
	pruneSQL = `DELETE FROM outbox WHERE published_at < now() - make_interval(secs => $1)`

	// recordFailureSQL counts a failed delivery and keeps its error. When parking is on ($3 > 0) and
	// this failure reaches the limit, it also parks the event. SET expressions see the row's old
	// values, so attempts + 1 is this failure's count. The published_at guard leaves an event alone if
	// another relay delivered it in the meantime.
	recordFailureSQL = `UPDATE outbox
SET attempts = attempts + 1,
    last_error = $2,
    parked_at = CASE WHEN $3 > 0 AND attempts + 1 >= $3 THEN now() ELSE parked_at END
WHERE id = $1 AND published_at IS NULL
RETURNING parked_at IS NOT NULL`

	parkedSQL = `SELECT id, aggregate_type, aggregate_id, event_type, payload, occurred_at,
       attempts, COALESCE(last_error, ''), parked_at
FROM outbox
WHERE parked_at IS NOT NULL AND published_at IS NULL
ORDER BY parked_at
LIMIT $1`

	// maxErrorLen caps last_error, so one handler returning a huge error can't bloat the table.
	maxErrorLen = 2000

	claimBatchSQL = `SELECT id, aggregate_type, aggregate_id, event_type, payload, occurred_at
FROM outbox
WHERE published_at IS NULL AND parked_at IS NULL
ORDER BY occurred_at
LIMIT $1
FOR UPDATE SKIP LOCKED`
)

// markPublishedSQL builds a single UPDATE that marks every id in one statement, e.g.
// "UPDATE outbox SET published_at = now() WHERE id IN ($1, $2, $3)". An IN-list with one placeholder
// per id (rather than a Postgres array) keeps the statement portable across any database/sql driver —
// the store needs only database/sql, not a driver that can encode a Go slice as an array.
func markPublishedSQL(n int) string {
	placeholders := make([]string, n)
	for i := range placeholders {
		placeholders[i] = "$" + strconv.Itoa(i+1)
	}
	return "UPDATE outbox SET published_at = now() WHERE id IN (" + strings.Join(placeholders, ", ") + ")"
}

// PostgresStore is a Store backed by Postgres. Drain claims rows with FOR UPDATE SKIP LOCKED, so
// concurrent relays never block on or double-claim each other's rows.
type PostgresStore struct {
	db          *sql.DB
	maxAttempts int
}

// A StoreOption configures a PostgresStore.
type StoreOption func(*PostgresStore)

// WithMaxAttempts parks an event after n failed deliveries (default 0: never park, retry forever).
//
// At-least-once delivery retries an event until its handler succeeds, so an event the handler can
// never accept (a poison event: a payload it rejects, a destination that refuses it) would fail its
// batch on every drain and hold up every event behind it. With a limit, the event is parked instead:
// it stays in the table, with its attempt count and last error, but drains skip it, and the rest of
// the outbox flows again. List parked events with Parked and put them back with Requeue once the
// cause is fixed. Failures are counted (attempts, last_error) whether or not parking is on.
func WithMaxAttempts(n int) StoreOption { return func(s *PostgresStore) { s.maxAttempts = n } }

// NewPostgresStore wraps an open *sql.DB (any database/sql driver that speaks Postgres, e.g. pgx).
func NewPostgresStore(db *sql.DB, opts ...StoreOption) *PostgresStore {
	s := &PostgresStore{db: db}
	for _, opt := range opts {
		opt(s)
	}
	if s.maxAttempts < 0 {
		s.maxAttempts = 0
	}
	return s
}

// Drain implements Store. It opens a transaction, locks up to batch unpublished, unparked rows
// (skipping rows locked by other relays), delivers each in order and marks it published, then commits.
// Any handler error rolls the whole transaction back, so the batch is retried later and nothing is
// lost; the failing event's attempt is then recorded, and with WithMaxAttempts it may be parked.
func (s *PostgresStore) Drain(ctx context.Context, batch int, h Handler) (int, error) {
	tx, err := s.db.BeginTx(ctx, nil)
	if err != nil {
		return 0, fmt.Errorf("begin: %w", err)
	}
	defer func() { _ = tx.Rollback() }() // no-op once Commit succeeds

	rows, err := tx.QueryContext(ctx, claimBatchSQL, batch)
	if err != nil {
		return 0, fmt.Errorf("claim batch: %w", err)
	}
	var events []Event
	for rows.Next() {
		var e Event
		if err := rows.Scan(&e.ID, &e.AggregateType, &e.AggregateID, &e.Type, &e.Payload, &e.OccurredAt); err != nil {
			_ = rows.Close()
			return 0, fmt.Errorf("scan: %w", err)
		}
		events = append(events, e)
	}
	if err := rows.Close(); err != nil {
		return 0, fmt.Errorf("rows: %w", err)
	}
	if err := rows.Err(); err != nil {
		return 0, fmt.Errorf("rows: %w", err)
	}

	if len(events) == 0 {
		return 0, nil // nothing claimed; the empty commit/rollback is harmless but skip it
	}

	ids := make([]any, len(events))
	for i, e := range events {
		if err := h.Handle(ctx, e); err != nil {
			// Roll the whole batch back first (so its locks are released and nothing is marked), then
			// record the failure against the one event that caused it, outside the transaction.
			_ = tx.Rollback()
			return 0, s.recordFailure(ctx, e.ID, err)
		}
		ids[i] = e.ID
	}

	// Every event in the batch delivered (any handler error returns above and rolls the whole
	// transaction back), so mark them all published in a single statement rather than one per row.
	if _, err := tx.ExecContext(ctx, markPublishedSQL(len(ids)), ids...); err != nil {
		return 0, fmt.Errorf("mark published: %w", err)
	}

	if err := tx.Commit(); err != nil {
		return 0, fmt.Errorf("commit: %w", err)
	}
	return len(events), nil
}

// Prune deletes events that were published more than olderThan ago and returns how many it removed.
// nestbox never deletes anything on its own, so without a periodic Prune (a cron job, or a ticker in
// the worker) the table grows forever; the partial index keeps the claim query fast either way.
// Unpublished events are never touched. olderThan must not be negative.
func (s *PostgresStore) Prune(ctx context.Context, olderThan time.Duration) (int64, error) {
	if olderThan < 0 {
		return 0, fmt.Errorf("nestbox: prune: olderThan must not be negative, got %v", olderThan)
	}
	res, err := s.db.ExecContext(ctx, pruneSQL, olderThan.Seconds())
	if err != nil {
		return 0, fmt.Errorf("prune: %w", err)
	}
	return res.RowsAffected()
}

// recordFailure counts a failed delivery of event id and returns the error for Drain to report,
// noting when this failure parked the event.
func (s *PostgresStore) recordFailure(ctx context.Context, id string, handlerErr error) error {
	failure := fmt.Errorf("handle %s: %w", id, handlerErr)
	if ctx.Err() != nil {
		return failure // shutting down: the event didn't fail, the relay stopped; don't count it
	}
	var parked bool
	err := s.db.QueryRowContext(ctx, recordFailureSQL, id, truncate(handlerErr.Error(), maxErrorLen), s.maxAttempts).Scan(&parked)
	switch {
	case errors.Is(err, sql.ErrNoRows):
		return failure // delivered by another relay meanwhile; nothing to record
	case err != nil:
		return errors.Join(failure, fmt.Errorf("record failure of %s: %w", id, err))
	case parked:
		return fmt.Errorf("%w (parked after %d attempts)", failure, s.maxAttempts)
	default:
		return failure
	}
}

// truncate shortens s to at most n bytes without splitting a UTF-8 character.
func truncate(s string, n int) string {
	if len(s) <= n {
		return s
	}
	for n > 0 && !utf8.RuneStart(s[n]) {
		n--
	}
	return s[:n]
}

// ParkedEvent is an event parked after too many failed deliveries (see WithMaxAttempts).
type ParkedEvent struct {
	Event
	Attempts  int       // failed deliveries so far
	LastError string    // the handler's most recent error, truncated to 2000 bytes
	ParkedAt  time.Time // when it was parked
}

// Parked lists up to limit parked events, oldest parked first, for inspection or alerting.
func (s *PostgresStore) Parked(ctx context.Context, limit int) ([]ParkedEvent, error) {
	if limit <= 0 {
		return nil, fmt.Errorf("nestbox: parked: limit must be positive, got %d", limit)
	}
	rows, err := s.db.QueryContext(ctx, parkedSQL, limit)
	if err != nil {
		return nil, fmt.Errorf("parked: %w", err)
	}
	defer rows.Close()
	var out []ParkedEvent
	for rows.Next() {
		var p ParkedEvent
		if err := rows.Scan(&p.ID, &p.AggregateType, &p.AggregateID, &p.Type, &p.Payload, &p.OccurredAt,
			&p.Attempts, &p.LastError, &p.ParkedAt); err != nil {
			return nil, fmt.Errorf("parked: scan: %w", err)
		}
		out = append(out, p)
	}
	if err := rows.Err(); err != nil {
		return nil, fmt.Errorf("parked: %w", err)
	}
	return out, nil
}

// Requeue puts parked events back in line, with their attempt count and error cleared, so the next
// drain delivers them again. Use it once the cause is fixed (a handler bug deployed, a destination
// back up). Ids that are not parked are ignored; it returns how many were requeued.
func (s *PostgresStore) Requeue(ctx context.Context, ids ...string) (int64, error) {
	if len(ids) == 0 {
		return 0, nil
	}
	args := make([]any, len(ids))
	placeholders := make([]string, len(ids))
	for i, id := range ids {
		args[i] = id
		placeholders[i] = "$" + strconv.Itoa(i+1)
	}
	res, err := s.db.ExecContext(ctx,
		"UPDATE outbox SET parked_at = NULL, attempts = 0, last_error = NULL WHERE parked_at IS NOT NULL AND id IN ("+
			strings.Join(placeholders, ", ")+")", args...)
	if err != nil {
		return 0, fmt.Errorf("requeue: %w", err)
	}
	return res.RowsAffected()
}

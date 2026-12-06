package example

import (
	"context"
	"errors"
	"fmt"
	"strings"
	"testing"
	"unicode/utf8"

	"github.com/raby/nestbox"
)

// eventID is the id appendN gives its i-th event.
func eventID(i int) string { return fmt.Sprintf("%08d-0000-4000-8000-000000000000", i) }

// failingOn returns a handler that rejects one event (while fail reports true) and records the rest.
func failingOn(poison string, fail func() bool, delivered *[]string) nestbox.Handler {
	return nestbox.HandlerFunc(func(_ context.Context, e nestbox.Event) error {
		if e.ID == poison && fail() {
			return errors.New("boom: destination rejected the payload")
		}
		*delivered = append(*delivered, e.ID)
		return nil
	})
}

func TestPostgresParksAPoisonEventAndTheRestFlow(t *testing.T) {
	db := openTestDB(t)
	appendN(t, db, 5)
	ctx := context.Background()
	store := nestbox.NewPostgresStore(db, nestbox.WithMaxAttempts(3))
	poison := eventID(2)
	broken := true
	var delivered []string
	h := failingOn(poison, func() bool { return broken }, &delivered)

	// Three failed drains: each rolls the batch back and counts one attempt; the third parks it.
	for attempt := 1; attempt <= 3; attempt++ {
		delivered = nil
		_, err := store.Drain(ctx, 10, h)
		if err == nil {
			t.Fatalf("drain %d: want the poison event's error", attempt)
		}
		parkedNow := strings.Contains(err.Error(), "parked after 3 attempts")
		if parkedNow != (attempt == 3) {
			t.Fatalf("drain %d: error %q, want parked only on attempt 3", attempt, err)
		}
	}
	if got := unpublishedCount(t, db); got != 5 {
		t.Fatalf("%d unpublished after the failed drains, want all 5 (each batch rolled back)", got)
	}

	// The next drain skips the parked event and delivers the other four.
	delivered = nil
	n, err := store.Drain(ctx, 10, h)
	if err != nil || n != 4 {
		t.Fatalf("drain after parking: n=%d err=%v, want 4 delivered and no error", n, err)
	}
	if got := unpublishedCount(t, db); got != 1 {
		t.Fatalf("%d unpublished, want only the parked one", got)
	}

	parked, err := store.Parked(ctx, 10)
	if err != nil || len(parked) != 1 {
		t.Fatalf("parked: %v, %v; want one", parked, err)
	}
	p := parked[0]
	if p.ID != poison || p.Attempts != 3 || !strings.Contains(p.LastError, "boom") || p.ParkedAt.IsZero() {
		t.Fatalf("parked event %+v, want %s with 3 attempts, its error and a parked time", p, poison)
	}

	// A parked event is never pruned: it is not published.
	if pruned, err := store.Prune(ctx, 0); err != nil || pruned != 4 {
		t.Fatalf("prune: %d, %v; want the 4 delivered rows only", pruned, err)
	}

	// Fix the cause, requeue, and it is delivered.
	broken = false
	if requeued, err := store.Requeue(ctx, poison, eventID(0)); err != nil || requeued != 1 {
		t.Fatalf("requeue: %d, %v; want 1 (the other id is not parked)", requeued, err)
	}
	delivered = nil
	if n, err := store.Drain(ctx, 10, h); err != nil || n != 1 || delivered[0] != poison {
		t.Fatalf("drain after requeue: n=%d err=%v delivered=%v", n, err, delivered)
	}
	if got := unpublishedCount(t, db); got != 0 {
		t.Fatalf("%d unpublished, want 0", got)
	}
	if left, _ := store.Parked(ctx, 10); len(left) != 0 {
		t.Fatalf("still parked: %v", left)
	}
}

func TestPostgresCountsFailuresWithoutParkingByDefault(t *testing.T) {
	db := openTestDB(t)
	appendN(t, db, 1)
	ctx := context.Background()
	store := nestbox.NewPostgresStore(db) // no limit: retry forever, as in 0.2
	var delivered []string
	h := failingOn(eventID(0), func() bool { return true }, &delivered)
	for i := 0; i < 5; i++ {
		if _, err := store.Drain(ctx, 10, h); err == nil {
			t.Fatal("want the handler's error")
		}
	}
	var attempts int
	var lastError string
	var parked bool
	if err := db.QueryRow(`SELECT attempts, last_error, parked_at IS NOT NULL FROM outbox`).Scan(&attempts, &lastError, &parked); err != nil {
		t.Fatal(err)
	}
	if attempts != 5 || !strings.Contains(lastError, "boom") || parked {
		t.Fatalf("attempts=%d last_error=%q parked=%v; want 5, the error, not parked", attempts, lastError, parked)
	}
}

func TestPostgresTruncatesAHugeErrorOnACharacterBoundary(t *testing.T) {
	db := openTestDB(t)
	appendN(t, db, 1)
	ctx := context.Background()
	huge := strings.Repeat("é", 3000) // 2 bytes each: 6000 bytes
	h := nestbox.HandlerFunc(func(context.Context, nestbox.Event) error { return errors.New(huge) })
	if _, err := nestbox.NewPostgresStore(db).Drain(ctx, 10, h); err == nil {
		t.Fatal("want the handler's error")
	}
	var lastError string
	if err := db.QueryRow(`SELECT last_error FROM outbox`).Scan(&lastError); err != nil {
		t.Fatal(err)
	}
	if len(lastError) > 2000 || !utf8.ValidString(lastError) || len(lastError) < 1990 {
		t.Fatalf("last_error is %d bytes (valid UTF-8: %v); want just under 2000, valid", len(lastError), utf8.ValidString(lastError))
	}
}

// The 0.2 DDL, verbatim, to prove Schema upgrades a table created by it.
const schemaV02 = `
CREATE TABLE outbox (
    id             UUID PRIMARY KEY,
    aggregate_type TEXT        NOT NULL,
    aggregate_id   TEXT        NOT NULL,
    event_type     TEXT        NOT NULL,
    payload        JSONB       NOT NULL,
    occurred_at    TIMESTAMPTZ NOT NULL,
    published_at   TIMESTAMPTZ
);
CREATE INDEX idx_outbox_unpublished ON outbox (occurred_at) WHERE published_at IS NULL;
`

func TestSchemaUpgradesA02TableInPlace(t *testing.T) {
	db := openTestDB(t)
	ctx := context.Background()
	if _, err := db.Exec("DROP TABLE outbox"); err != nil {
		t.Fatal(err)
	}
	if _, err := db.Exec(schemaV02); err != nil {
		t.Fatal(err)
	}
	appendN(t, db, 1) // a pending event written by the 0.2 table

	for i := 0; i < 2; i++ { // idempotent: safe on every start
		if _, err := db.ExecContext(ctx, nestbox.Schema); err != nil {
			t.Fatalf("apply schema (run %d): %v", i+1, err)
		}
	}
	var indexes []string
	rows, err := db.Query(`SELECT indexname FROM pg_indexes WHERE tablename = 'outbox' ORDER BY indexname`)
	if err != nil {
		t.Fatal(err)
	}
	for rows.Next() {
		var name string
		_ = rows.Scan(&name)
		indexes = append(indexes, name)
	}
	rows.Close()
	if strings.Join(indexes, ",") != "idx_outbox_ready,outbox_pkey" {
		t.Fatalf("indexes %v, want the new partial index and the primary key only", indexes)
	}

	n, err := nestbox.NewPostgresStore(db, nestbox.WithMaxAttempts(3)).Drain(ctx, 10,
		nestbox.HandlerFunc(func(context.Context, nestbox.Event) error { return nil }))
	if err != nil || n != 1 {
		t.Fatalf("drain after upgrade: n=%d err=%v, want the pending 0.2 event delivered", n, err)
	}
}

func TestPostgresDoesNotCountAFailureCausedByShutdown(t *testing.T) {
	db := openTestDB(t)
	appendN(t, db, 1)
	ctx, cancel := context.WithCancel(context.Background())
	h := nestbox.HandlerFunc(func(ctx context.Context, _ nestbox.Event) error {
		cancel() // the relay is stopping mid-delivery
		return ctx.Err()
	})
	if _, err := nestbox.NewPostgresStore(db, nestbox.WithMaxAttempts(1)).Drain(ctx, 10, h); err == nil {
		t.Fatal("want the cancellation error")
	}
	var attempts int
	var parked bool
	if err := db.QueryRow(`SELECT attempts, parked_at IS NOT NULL FROM outbox`).Scan(&attempts, &parked); err != nil {
		t.Fatal(err)
	}
	if attempts != 0 || parked {
		t.Fatalf("attempts=%d parked=%v after a shutdown; want neither", attempts, parked)
	}
}

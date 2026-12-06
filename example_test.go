package nestbox_test

import (
	"context"
	"database/sql"
	"log"
	"time"

	"github.com/raby/nestbox"
)

// These examples compile and appear on pkg.go.dev but are not run (they have no Output comment),
// since they need a Postgres connection. The example module's integration tests run the same calls
// against a real database.

func ExampleAppend() {
	var db *sql.DB // opened with any Postgres driver, e.g. pgx's stdlib
	ctx := context.Background()

	tx, err := db.BeginTx(ctx, nil)
	if err != nil {
		log.Fatal(err)
	}
	defer tx.Rollback() // a no-op once committed

	// ... the business write on tx ...

	err = nestbox.Append(ctx, tx, nestbox.Event{
		ID:            "0b4b2d7e-5a1c-4f7e-9d3a-8f6f2b1c9e10",
		AggregateType: "sighting",
		AggregateID:   "42",
		Type:          "SightingRecorded",
		Payload:       []byte(`{"species":"Turdus merula"}`),
		OccurredAt:    time.Now().UTC(),
	})
	if err != nil {
		log.Fatal(err)
	}
	if err := tx.Commit(); err != nil { // the row and the event commit together, or neither does
		log.Fatal(err)
	}
}

func ExampleNewRelay() {
	var db *sql.DB
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	sink := nestbox.HandlerFunc(func(ctx context.Context, e nestbox.Event) error {
		log.Printf("publish %s %s", e.Type, e.ID) // or Kafka, SNS, a webhook; must be idempotent
		return nil
	})
	relay := nestbox.NewRelay(nestbox.NewPostgresStore(db), sink,
		nestbox.WithBatchSize(50),
		nestbox.WithInterval(500*time.Millisecond),
		nestbox.WithMaxBackoff(time.Minute),
	)
	if err := relay.Run(ctx); err != context.Canceled {
		log.Fatal(err)
	}
}

func ExamplePostgresStore_Prune() {
	var db *sql.DB
	store := nestbox.NewPostgresStore(db)

	// Keep a week of delivered events for debugging, then let them go. Run this from a cron job, or a
	// ticker beside the relay; several workers pruning at once is harmless.
	n, err := store.Prune(context.Background(), 7*24*time.Hour)
	if err != nil {
		log.Fatal(err)
	}
	log.Printf("pruned %d published events", n)
}

func ExampleWithMaxAttempts() {
	var db *sql.DB

	// Park an event after five failed deliveries, so one event the handler can never accept stops
	// holding up the rest of the outbox. Without the option, failures retry forever.
	store := nestbox.NewPostgresStore(db, nestbox.WithMaxAttempts(5))
	_ = store
}

func ExamplePostgresStore_Parked() {
	var db *sql.DB
	store := nestbox.NewPostgresStore(db, nestbox.WithMaxAttempts(5))
	ctx := context.Background()

	// Check for parked events (alert on any), and once the cause is fixed, put them back in line.
	parked, err := store.Parked(ctx, 100)
	if err != nil {
		log.Fatal(err)
	}
	ids := make([]string, len(parked))
	for i, p := range parked {
		log.Printf("parked %s (%s) after %d attempts: %s", p.ID, p.Type, p.Attempts, p.LastError)
		ids[i] = p.ID
	}
	if _, err := store.Requeue(ctx, ids...); err != nil {
		log.Fatal(err)
	}
}

package nestbox

import (
	"context"
	"log/slog"
	"time"
)

// Relay drains a Store on an interval until its context is cancelled. It is the scheduling half of the
// outbox; the Store owns the atomic claim-deliver-mark step. Running several relays against the same
// Store is safe and is how you scale throughput — the Postgres store's SKIP LOCKED hands each relay a
// disjoint set of rows.
type Relay struct {
	store      Store
	handler    Handler
	batch      int
	interval   time.Duration
	maxBackoff time.Duration
	logger     *slog.Logger
}

// Option configures a Relay.
type Option func(*Relay)

// WithBatchSize sets how many events a single drain claims (default 100). A value below 1 is treated
// as 1.
func WithBatchSize(n int) Option { return func(r *Relay) { r.batch = n } }

// WithInterval sets how often the relay polls when idle (default 1s). A value of 0 or less keeps the
// default. When a drain returns a full batch the relay keeps going immediately, so a backlog is
// cleared without waiting for ticks.
func WithInterval(d time.Duration) Option { return func(r *Relay) { r.interval = d } }

// WithMaxBackoff caps the wait after consecutive drain errors (default 30s). After a failed drain the
// relay waits the interval, then twice that, then four times, and so on up to this cap, so a database
// outage is retried less and less often instead of logging an error on every tick; the first
// successful drain resets it. A value below the interval is raised to the interval.
func WithMaxBackoff(d time.Duration) Option { return func(r *Relay) { r.maxBackoff = d } }

// WithLogger sets the logger (default slog.Default()).
func WithLogger(l *slog.Logger) Option { return func(r *Relay) { r.logger = l } }

// NewRelay builds a relay that drains store, delivering each event to handler.
func NewRelay(store Store, handler Handler, opts ...Option) *Relay {
	r := &Relay{store: store, handler: handler, batch: 100, interval: time.Second, maxBackoff: 30 * time.Second, logger: slog.Default()}
	for _, o := range opts {
		o(r)
	}
	// Guard against a misconfigured batch size: a batch of 0 would make every drain return 0 rows, and
	// the catch-up loop below (which stops only when a drain returns fewer than batch) would spin
	// forever delivering nothing.
	if r.batch < 1 {
		r.batch = 1
	}
	if r.interval <= 0 {
		r.interval = time.Second
	}
	if r.maxBackoff < r.interval {
		r.maxBackoff = r.interval
	}
	return r
}

// Run drains the outbox until ctx is cancelled, then returns ctx.Err() (context.Canceled on a clean
// shutdown). Each wake-up drains repeatedly while batches come back full, so a backlog is caught up
// quickly, then waits the interval before polling again. A drain error is logged and retried rather
// than stopping the relay, and consecutive errors back off exponentially (see WithMaxBackoff).
func (r *Relay) Run(ctx context.Context) error {
	failures := 0
	for {
		wait := r.interval
		for {
			n, err := r.store.Drain(ctx, r.batch, r.handler)
			if err != nil {
				if ctx.Err() != nil {
					return ctx.Err()
				}
				failures++
				wait = backoff(r.interval, r.maxBackoff, failures)
				r.logger.Error("outbox drain failed", "err", err, "consecutive_failures", failures, "retry_in", wait)
				break
			}
			failures = 0
			if n < r.batch {
				break // nothing left for now
			}
		}

		timer := time.NewTimer(wait)
		select {
		case <-ctx.Done():
			timer.Stop()
			return ctx.Err()
		case <-timer.C:
		}
	}
}

// backoff is the wait after the given number of consecutive failures: base, then doubling, capped at max.
func backoff(base, max time.Duration, failures int) time.Duration {
	d := base
	for i := 1; i < failures && d < max; i++ {
		d *= 2
	}
	if d > max {
		d = max
	}
	return d
}

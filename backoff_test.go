package nestbox

import (
	"context"
	"errors"
	"io"
	"log/slog"
	"sync"
	"testing"
	"time"
)

func TestBackoffDoublesFromTheIntervalUpToTheCap(t *testing.T) {
	base, max := 100*time.Millisecond, time.Second
	cases := []struct {
		failures int
		want     time.Duration
	}{
		{1, 100 * time.Millisecond},
		{2, 200 * time.Millisecond},
		{3, 400 * time.Millisecond},
		{4, 800 * time.Millisecond},
		{5, time.Second}, // 1.6s, capped
		{50, time.Second},
	}
	for _, c := range cases {
		if got := backoff(base, max, c.failures); got != c.want {
			t.Errorf("backoff(%v, %v, %d) = %v, want %v", base, max, c.failures, got, c.want)
		}
	}
}

func TestMaxBackoffBelowTheIntervalIsRaisedToIt(t *testing.T) {
	r := NewRelay(&fakeStore{}, HandlerFunc(func(context.Context, Event) error { return nil }),
		WithInterval(time.Second), WithMaxBackoff(time.Millisecond))
	if r.maxBackoff != time.Second {
		t.Fatalf("maxBackoff = %v, want it raised to the 1s interval", r.maxBackoff)
	}
}

// flakyStore fails its first `fail` drains, then succeeds with nothing to deliver, recording when
// each drain happened.
type flakyStore struct {
	mu    sync.Mutex
	fail  int
	calls []time.Time
}

func (s *flakyStore) Drain(context.Context, int, Handler) (int, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.calls = append(s.calls, time.Now())
	if len(s.calls) <= s.fail {
		return 0, errors.New("database unavailable")
	}
	return 0, nil
}

func (s *flakyStore) snapshot() []time.Time {
	s.mu.Lock()
	defer s.mu.Unlock()
	return append([]time.Time(nil), s.calls...)
}

func TestRelayBacksOffOnConsecutiveDrainErrorsAndResetsOnSuccess(t *testing.T) {
	const interval = 20 * time.Millisecond
	store := &flakyStore{fail: 3}
	r := NewRelay(store, HandlerFunc(func(context.Context, Event) error { return nil }),
		WithInterval(interval), WithMaxBackoff(time.Second),
		WithLogger(slog.New(slog.NewTextHandler(io.Discard, nil))))

	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan error, 1)
	go func() { done <- r.Run(ctx) }()

	deadline := time.Now().Add(5 * time.Second)
	for len(store.snapshot()) < 6 && time.Now().Before(deadline) {
		time.Sleep(5 * time.Millisecond)
	}
	cancel()
	if err := <-done; !errors.Is(err, context.Canceled) {
		t.Fatalf("Run returned %v, want context.Canceled", err)
	}

	calls := store.snapshot()
	if len(calls) < 6 {
		t.Fatalf("only %d drains before the deadline, want at least 6", len(calls))
	}
	// Gaps after failures 1, 2 and 3 back off (1x, 2x, 4x the interval); after the first success the
	// relay is back to polling at the interval. Only lower bounds are asserted, as timers can run late.
	wantAtLeast := []time.Duration{interval, 2 * interval, 4 * interval, interval, interval}
	for i, min := range wantAtLeast {
		if gap := calls[i+1].Sub(calls[i]); gap < min {
			t.Errorf("gap %d = %v, want at least %v", i+1, gap, min)
		}
	}
	// And the reset is real: the gap after recovery is well under the last backoff.
	if gap := calls[4].Sub(calls[3]); gap >= 4*interval {
		t.Errorf("gap after recovery = %v, want it back near the %v interval", gap, interval)
	}
}

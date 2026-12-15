package storage

import (
	"context"
	"errors"
	"testing"
	"time"
)

// Without retries on the context, storages retry as upstream does by
// default, and each zero field set takes its default.
func TestRetriesDefaults(t *testing.T) {
	want := Retries{MaxTries: 10, InitialBackoff: 100 * time.Millisecond, MaxBackoff: 3 * time.Minute}
	if got := RetriesOf(context.Background()); got != want {
		t.Errorf("default: %+v, want %+v", got, want)
	}
	want.MaxTries = 3
	if got := RetriesOf(WithRetries(context.Background(), Retries{MaxTries: 3})); got != want {
		t.Errorf("MaxTries only: %+v, want %+v", got, want)
	}
}

// The wait before each retry is a random fraction of an initial backoff that
// doubles with each retry, up to the maximum.
func TestRetriesBackoff(t *testing.T) {
	r := Retries{MaxTries: 20, InitialBackoff: 100 * time.Millisecond, MaxBackoff: time.Second}
	for n, want := range map[int]time.Duration{1: 100 * time.Millisecond, 2: 200 * time.Millisecond, 4: 800 * time.Millisecond, 5: time.Second, 19: time.Second} {
		if got := r.backoff(n, 1); got != want {
			t.Errorf("retry %d at most %v, want %v", n, got, want)
		}
	}
	if got := r.backoff(3, 0.5); got != 200*time.Millisecond {
		t.Errorf("retry 3, half way: %v", got)
	}
	if got := r.backoff(1, 0); got != 0 {
		t.Errorf("retry 1, no wait drawn: %v", got)
	}
}

func TestRetry(t *testing.T) {
	ctx := WithRetries(context.Background(), Retries{MaxTries: 4, InitialBackoff: time.Microsecond})
	throttle := errors.New("429")
	throttled := func(_ int, err error) bool { return err == throttle }
	// op fails with errs in turn, then succeeds, counting its calls.
	run := func(ctx context.Context, errs ...error) (int, error, int) {
		calls := 0
		v, err := Retry(ctx, func() (int, error) {
			calls++
			if calls <= len(errs) {
				return calls, errs[calls-1]
			}
			return calls, nil
		}, throttled)
		return v, err, calls
	}

	if v, err, calls := run(ctx, throttle, throttle); err != nil || calls != 3 || v != 3 {
		t.Errorf("throttled twice: %d, %v after %d calls", v, err, calls)
	}
	other := errors.New("403")
	if _, err, calls := run(ctx, other); err != other || calls != 1 {
		t.Errorf("another error: %v after %d calls, want it at once", err, calls)
	}
	// Out of tries, the last result is returned as it is.
	if v, err, calls := run(ctx, throttle, throttle, throttle, throttle, throttle); err != throttle || calls != 4 || v != 4 {
		t.Errorf("throttled throughout: %d, %v after %d calls, want 4", v, err, calls)
	}
	if _, err, calls := run(WithRetries(ctx, Retries{MaxTries: 1}), throttle); err != throttle || calls != 1 {
		t.Errorf("one try: %v after %d calls", err, calls)
	}

	// A context done during a wait ends it.
	long, cancel := context.WithCancel(WithRetries(context.Background(), Retries{InitialBackoff: time.Hour, MaxBackoff: time.Hour}))
	time.AfterFunc(20*time.Millisecond, cancel)
	start := time.Now()
	// A wait drawn as nearly 0 would not block: retry until one blocks.
	_, err, _ := run(long, throttle, throttle, throttle, throttle, throttle, throttle, throttle, throttle, throttle, throttle)
	if !errors.Is(err, context.Canceled) || time.Since(start) > 10*time.Second {
		t.Errorf("cancelled while waiting: %v after %v", err, time.Since(start))
	}
}

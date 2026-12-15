package storage

import (
	"context"
	"errors"
	"math"
	"math/rand/v2"
	"time"
)

// ErrThrottled is returned (possibly wrapped) when the store turned a request
// away for now: it asked for a lower request rate (HTTP 429, which R2 answers
// to more than one write a second to a key, or S3's SlowDown) or failed in a
// way worth trying again (another 5xx status). It is upstream's Throttled
// storage error. Storages retry such requests themselves (see Retry), so
// callers see it only once the retries have run out.
var ErrThrottled = errors.New("storage: the store asked to retry later")

// Retries bound how storages retry the requests the store throttles (see
// ErrThrottled), as upstream's storage RetriesSettings. A zero field takes
// upstream's default.
type Retries struct {
	// MaxTries is how many times a request is tried, the first included
	// (10). 1 turns retries off.
	MaxTries int
	// InitialBackoff is the longest wait before the first retry (100 ms).
	InitialBackoff time.Duration
	// MaxBackoff is the longest wait between two tries (3 minutes).
	MaxBackoff time.Duration
}

// Upstream's defaults (RetriesSettings).
const (
	defaultMaxTries       = 10
	defaultInitialBackoff = 100 * time.Millisecond
	defaultMaxBackoff     = 3 * time.Minute
)

type retriesKey struct{}

// WithRetries returns a copy of ctx whose requests storages retry as r says.
// Repositories set it on their requests when their storage settings have
// retries (persisted, or icechunk.StorageSettings.Retries). Without it,
// storages retry with upstream's defaults.
func WithRetries(ctx context.Context, r Retries) context.Context {
	return context.WithValue(ctx, retriesKey{}, r)
}

// RetriesOf returns the retries set on ctx with WithRetries, with upstream's
// default for each field left zero.
func RetriesOf(ctx context.Context) Retries {
	r, _ := ctx.Value(retriesKey{}).(Retries)
	if r.MaxTries < 1 {
		r.MaxTries = defaultMaxTries
	}
	if r.InitialBackoff <= 0 {
		r.InitialBackoff = defaultInitialBackoff
	}
	if r.MaxBackoff <= 0 {
		r.MaxBackoff = defaultMaxBackoff
	}
	return r
}

// Retry calls op until throttled reports that its result was not throttled,
// or op has been called the MaxTries of ctx's retries (see RetriesOf), and
// returns op's last result. Between tries it waits as upstream's S3 client
// does: a random fraction of InitialBackoff before the first retry, of twice
// that before the second, and so on, never more than MaxBackoff. If ctx is
// done while it waits, it returns ctx's error.
//
// Storages call it around each request, so that a retry is a new request,
// signed anew.
func Retry[T any](ctx context.Context, op func() (T, error), throttled func(T, error) bool) (T, error) {
	r := RetriesOf(ctx)
	for try := 1; ; try++ {
		v, err := op()
		if try >= r.MaxTries || !throttled(v, err) {
			return v, err
		}
		t := time.NewTimer(r.backoff(try, rand.Float64()))
		select {
		case <-t.C:
		case <-ctx.Done():
			t.Stop()
			var zero T
			return zero, ctx.Err()
		}
	}
}

// backoff returns the wait before retry n (from 1) for a random fraction f in
// [0, 1): f × InitialBackoff × 2^(n-1), at most MaxBackoff, as the AWS SDK's
// standard retries.
func (r Retries) backoff(n int, f float64) time.Duration {
	d := f * float64(r.InitialBackoff) * math.Pow(2, float64(n-1))
	return time.Duration(min(d, float64(r.MaxBackoff)))
}

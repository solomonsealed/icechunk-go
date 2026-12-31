package icechunk

import (
	"context"
	"errors"
	"slices"
	"testing"
	"testing/synctest"
	"time"
)

// ahead hands results out in order, whichever call ends first, and makes no
// more calls at once than its limit and the sizes of the calls allow.
func TestAhead(t *testing.T) {
	const ms = time.Millisecond
	for _, c := range []struct {
		name     string
		limit    int
		room     int64
		sizes    []int64
		begun    []time.Duration // when each call begins, if call i takes 10+i ms
		returned []time.Duration // when next returns its result
	}{
		{"one at a time", 1, 100, []int64{1, 1, 1}, []time.Duration{0, 10 * ms, 21 * ms}, []time.Duration{10 * ms, 21 * ms, 33 * ms}},
		{"limit", 2, 100, []int64{1, 1, 1, 1}, []time.Duration{0, 0, 10 * ms, 11 * ms}, []time.Duration{10 * ms, 11 * ms, 22 * ms, 24 * ms}},
		{"all at once", 16, 100, []int64{1, 1, 1}, []time.Duration{0, 0, 0}, []time.Duration{10 * ms, 11 * ms, 12 * ms}},
		{"room", 16, 6, []int64{3, 3, 3, 0}, []time.Duration{0, 0, 10 * ms, 10 * ms}, []time.Duration{10 * ms, 11 * ms, 22 * ms, 23 * ms}},
		{"larger than the room", 16, 6, []int64{1, 9, 1, 1}, []time.Duration{0, 10 * ms, 21 * ms, 21 * ms}, []time.Duration{10 * ms, 21 * ms, 33 * ms, 34 * ms}},
		{"nothing", 16, 6, nil, nil, nil},
	} {
		t.Run(c.name, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				start, n := time.Now(), len(c.sizes)
				begun, returned := make([]time.Duration, n), make([]time.Duration, n)
				next, stop := ahead(t.Context(), n, c.limit, c.room, func(i int) int64 { return c.sizes[i] }, func(_ context.Context, i int) (int, error) {
					begun[i] = time.Since(start)
					time.Sleep(time.Duration(10+i) * ms)
					return i, nil
				})
				defer stop()
				for i := range n {
					v, err := next()
					returned[i] = time.Since(start)
					if v != i || err != nil {
						t.Errorf("result %d is %d, %v", i, v, err)
					}
				}
				if !slices.Equal(begun, c.begun) || !slices.Equal(returned, c.returned) {
					t.Errorf("begun at %v, returned at %v; want %v and %v", begun, returned, c.begun, c.returned)
				}
			})
		})
	}
}

// An error comes at the turn of its call. stop cancels the calls that still run,
// and returns when they have ended.
func TestAheadStop(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		failed := errors.New("failed")
		begun, ended := make([]bool, 9), make([]error, 9)
		next, stop := ahead(t.Context(), 9, 4, 9, func(int) int64 { return 1 }, func(ctx context.Context, i int) (int, error) {
			begun[i] = true
			var err error
			if i == 2 {
				err = failed
			} else if i > 2 {
				<-ctx.Done()
				time.Sleep(time.Second) // a storage that takes its time to stop
				err = ctx.Err()
			}
			ended[i] = err
			return i, err
		})
		for i, want := range []error{nil, nil, failed} {
			if v, err := next(); v != i || err != want {
				t.Errorf("result %d is %d, %v", i, v, err)
			}
		}
		stop()
		canceled := context.Canceled
		if want := []error{nil, nil, failed, canceled, canceled, canceled, nil, nil, nil}; !slices.Equal(ended, want) {
			t.Errorf("the calls ended with %v, want %v", ended, want)
		}
		if want := []bool{true, true, true, true, true, true, false, false, false}; !slices.Equal(begun, want) {
			t.Errorf("the calls begun are %v, want %v", begun, want)
		}
	})
}

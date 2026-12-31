package cache

import (
	"context"
	"errors"
	"fmt"
	"sync"
	"sync/atomic"
	"testing"
	"testing/synctest"
	"time"

	"github.com/solomonsealed/icechunk-go/storage"
)

// Loads are coalesced within a scope but never across scopes.
func TestCacheScopes(t *testing.T) {
	c := New[string](1 << 20)
	key := "m"
	release := make(chan struct{})
	loads := make(chan string, 8)
	load := func(name string) func() (any, int64, error) {
		return func() (any, int64, error) {
			loads <- name
			<-release
			return name, 1, nil
		}
	}
	ctxA := storage.WithScope(context.Background(), "a")
	ctxB := storage.WithScope(context.Background(), "b")
	results := make(chan any, 3)
	go func() { v, _ := c.Get(ctxA, key, load("a1")); results <- v }()
	<-loads                                                            // a1 is in flight
	go func() { v, _ := c.Get(ctxA, key, load("a2")); results <- v }() // same scope: must not load
	go func() { v, _ := c.Get(ctxB, key, load("b1")); results <- v }() // other scope: loads itself
	if got := <-loads; got != "b1" {
		t.Fatalf("second load = %s, want b1", got)
	}
	close(release)
	for i := 0; i < 3; i++ {
		if v := <-results; v != "a1" && v != "b1" {
			t.Errorf("result %v", v)
		}
	}
	// Whichever load finished first was cached; later reads must not load.
	if v, _ := c.Get(context.Background(), key, load("late")); v != "a1" && v != "b1" {
		t.Errorf("cached value = %v, want a1 or b1", v)
	}
	close(loads)
	for name := range loads {
		t.Errorf("unexpected load %s", name)
	}
}

// A waiter whose own context is fine retries when the shared load failed
// only because the loading caller's context was cancelled.
func TestCacheRetriesAfterLoaderCancellation(t *testing.T) {
	c := New[string](1 << 20)
	key := "s"
	started, release := make(chan struct{}), make(chan struct{})
	go c.Get(context.Background(), key, func() (any, int64, error) {
		close(started)
		<-release
		return nil, 0, context.Canceled
	})
	<-started
	got := make(chan any)
	go func() {
		v, err := c.Get(context.Background(), key, func() (any, int64, error) { return "fresh", 1, nil })
		if err != nil {
			t.Error(err)
		}
		got <- v
	}()
	time.Sleep(10 * time.Millisecond) // let the second caller start waiting
	close(release)
	if v := <-got; v != "fresh" {
		t.Errorf("waiter got %v, want its own successful load", v)
	}
}

// Callers that wait for a load share its failure, also the timeout of an HTTP
// client, which looks like the end of a context. Each used to load again, one
// after another, and to wait for the timeout again. Only if the first caller
// itself gave up, or ran out of time, does another one load.
func TestCacheSharesFailures(t *testing.T) {
	timeout := fmt.Errorf("Get \"https://example.com/manifest\": %w (Client.Timeout exceeded while awaiting headers)", context.DeadlineExceeded)
	for _, tc := range []struct {
		name  string
		limit time.Duration // of the first caller, whose load fails after a second
		err   error         // nil: what its context says
		loads int64
	}{
		{"client timeout", 0, timeout, 1},
		{"client timeout, and a later deadline", time.Hour, timeout, 1},
		{"storage error", 0, errors.New("503 Service Unavailable"), 1},
		{"deadline", time.Second, nil, 2},
		{"deadline, seen by the connection first", time.Second, timeout, 2},
	} {
		t.Run(tc.name, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				ctx := t.Context()
				if tc.limit > 0 {
					var cancel context.CancelFunc
					ctx, cancel = context.WithTimeout(ctx, tc.limit)
					defer cancel()
				}
				c := New[string](1 << 20)
				var loads atomic.Int64
				go c.Get(ctx, "manifest", func() (any, int64, error) {
					loads.Add(1)
					time.Sleep(time.Second)
					if tc.err == nil {
						<-ctx.Done()
						return nil, 0, ctx.Err()
					}
					return nil, 0, tc.err
				})
				synctest.Wait()
				var wg sync.WaitGroup
				for range 15 {
					wg.Go(func() {
						v, err := c.Get(t.Context(), "manifest", func() (any, int64, error) {
							loads.Add(1)
							return "fresh", 1, nil
						})
						if tc.loads == 1 && err != tc.err || tc.loads == 2 && v != "fresh" {
							t.Errorf("a caller that waited got %v, %v", v, err)
						}
					})
				}
				wg.Wait()
				if n := loads.Load(); n != tc.loads {
					t.Errorf("%d loads, want %d", n, tc.loads)
				}
			})
		})
	}
}

// One value that is larger than the budget is kept until the next load, beside
// what fits. A cache without a budget keeps nothing.
func TestCacheKeepsOneLargeValue(t *testing.T) {
	c := New[string](10)
	loads := map[string]int{}
	get := func(c *Cache[string], key string, size int64, want int) {
		t.Helper()
		v, err := c.Get(context.Background(), key, func() (any, int64, error) { loads[key]++; return key, size, nil })
		if v != key || err != nil || loads[key] != want {
			t.Errorf("%s: %v, %v after %d loads, want %d", key, v, err, loads[key], want)
		}
	}
	get(c, "small", 4, 1)
	get(c, "large", 11, 1)
	get(c, "large", 11, 1)
	get(c, "small", 4, 1) // is still there, and leaves the large one
	get(c, "large", 11, 1)
	get(c, "larger", 100, 1) // replaces it
	get(c, "larger", 100, 1)
	get(c, "large", 11, 2)
	get(c, "new", 5, 1) // drops it, though both would fit beside "small"
	get(c, "large", 11, 3)
	get(c, "small", 4, 1)
	get(c, "new", 5, 1)
	if c.used != 9 {
		t.Errorf("%d bytes used of the budget, want 9", c.used)
	}
	// The large value goes before the load begins, not after.
	c.Get(context.Background(), "next", func() (any, int64, error) {
		if c.large != nil {
			t.Error("the large value takes memory during the next load")
		}
		return nil, 0, errors.New("no")
	})

	clear(loads)
	for _, budget := range []int64{0, -1} {
		none := New[string](budget)
		get(none, "large", 11, 1)
		get(none, "large", 11, 2)
		clear(loads)
	}
}

// Add makes room as a load does, and Take gives it back.
func TestCacheAddTake(t *testing.T) {
	c := New[string](10)
	get := func(key string) any {
		v, _ := c.Get(context.Background(), key, func() (any, int64, error) { return nil, 0, errors.New("not there") })
		return v
	}
	c.Add("a", 1, 4)
	c.Add("b", 2, 4)
	c.Add("a", 3, 4) // is there already
	c.Add("large", 4, 11)
	if get("a") != 1 || get("b") != 2 || get("large") != nil || c.used != 8 {
		t.Errorf("a %v, b %v and large %v take %d bytes; want 1, 2 and nothing, 8 bytes", get("a"), get("b"), get("large"), c.used)
	}
	get("a")
	c.Add("c", 5, 6) // in place of b, which was used longest ago
	if get("a") != 1 || get("b") != nil || get("c") != 5 || c.used != 10 {
		t.Errorf("a %v, b %v and c %v take %d bytes; want 1, nothing and 5, 10 bytes", get("a"), get("b"), get("c"), c.used)
	}
	if v, ok := c.Take("c"); v != 5 || !ok || c.used != 4 {
		t.Errorf("Take(c) = %v, %v, and leaves %d bytes", v, ok, c.used)
	}
	if v, ok := c.Take("c"); v != nil || ok || get("c") != nil {
		t.Errorf("Take(c) again = %v, %v", v, ok)
	}
	c.Add("c", 6, 1)
	if get("c") != 6 {
		t.Errorf("c is %v after Take and Add", get("c"))
	}
}

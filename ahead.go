package icechunk

import (
	"context"
	"sync"
)

// requests is how many requests a commit makes at once, as many as the arrays
// of package icezarr.
func (r *Repository) requests() int {
	if r.opts.Concurrency > 0 {
		return r.opts.Concurrency
	}
	return 16
}

// aheadBytes is how many bytes the files of the requests that a commit makes
// at once may have together. A manifest takes 2 to 10 times the size of its
// file in memory, so that those read ahead take about as much as the cache.
func (r *Repository) aheadBytes() int64 { return max(r.cache.Budget()/8, 4<<20) }

// ahead calls f(0), f(1), … f(n-1) in goroutines, and next returns their
// results in that order, one each time. Up to limit calls are begun before next
// has returned their results, if their sizes add up to at most room. A larger
// one is made alone. stop cancels the calls that still run and waits for them,
// and has to be called.
func ahead[T any](ctx context.Context, n, limit int, room int64, size func(i int) int64, f func(ctx context.Context, i int) (T, error)) (next func() (T, error), stop func()) {
	type result struct {
		v   T
		err error
	}
	ctx, cancel := context.WithCancel(ctx)
	var running sync.WaitGroup
	var begun []chan result // of the calls from done on
	done := 0
	next = func() (T, error) {
		for i := done + len(begun); i < n && len(begun) < limit && (len(begun) == 0 || size(i) <= room); i++ {
			ch := make(chan result, 1)
			begun, room = append(begun, ch), room-size(i)
			running.Go(func() {
				v, err := f(ctx, i)
				ch <- result{v, err}
			})
		}
		r := <-begun[0]
		begun, room = begun[1:], room+size(done)
		done++
		return r.v, r.err
	}
	return next, func() {
		cancel()
		running.Wait()
	}
}

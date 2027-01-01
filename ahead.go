package icechunk

import (
	"context"
	"math"
	"sync"
)

// requests is how many requests one call makes at once, as many as the arrays
// of package icezarr.
func (r *Repository) requests() int {
	if r.opts.Concurrency > 0 {
		return r.opts.Concurrency
	}
	return 16
}

// aheadBytes is how many bytes the files of the requests that one call makes
// at once may have together. A manifest takes 2 to 10 times the size of its
// file in memory, so that those read ahead take about as much as the cache.
func (r *Repository) aheadBytes() int64 { return max(r.cache.Budget()/8, 4<<20) }

// ahead calls f(0), f(1), … f(n-1), and next returns their results in that
// order, one each time. Up to limit calls are begun before next has returned
// their results, each in a goroutine, if their sizes add up to at most room. A
// larger one is made alone. stop cancels the calls that still run and waits for
// them, and has to be called.
func ahead[T any](ctx context.Context, n, limit int, room int64, size func(i int) int64, f func(ctx context.Context, i int) (T, error)) (next func() (T, error), stop func()) {
	return aheadFrom(ctx, n, limit, limit, room, size, f)
}

// aheadFrom is ahead with a limit that begins at first and grows by one with
// each result that next returns. With first at 1, a caller that stops early has
// made fewer calls for nothing than it has taken results. The size of a call is
// asked for when the call could begin, so that it may depend on the results
// before. Once ctx has ended, only the call that next waits for is begun.
func aheadFrom[T any](ctx context.Context, n, first, limit int, room int64, size func(i int) int64, f func(ctx context.Context, i int) (T, error)) (next func() (T, error), stop func()) {
	type result struct {
		v   T
		err error
	}
	type call struct {
		result chan result
		size   int64
	}
	ctx, cancel := context.WithCancel(ctx)
	var running sync.WaitGroup
	var begun []call // the calls from done on
	done := 0
	// may reports whether that many calls may run at once now.
	may := func(calls int) bool { return done+calls <= n && calls <= limit && calls-done <= first }
	next = func() (T, error) {
		if len(begun) == 0 && !may(2) { // a call that runs alone needs no goroutine
			v, err := f(ctx, done)
			done++
			return v, err
		}
		for may(len(begun) + 1) {
			i := done + len(begun)
			c := call{result: make(chan result, 1), size: size(i)}
			if len(begun) > 0 && (c.size > room || ctx.Err() != nil) {
				break
			}
			begun, room = append(begun, c), room-c.size
			running.Go(func() {
				v, err := f(ctx, i)
				c.result <- result{v, err}
			})
		}
		c := begun[0]
		r := <-c.result
		begun, room = begun[1:], room+c.size
		done++
		return r.v, r.err
	}
	return next, func() {
		cancel()
		running.Wait()
	}
}

// unknownSize is the size, for ahead, of files that nothing tells the size of.
func unknownSize(int) int64 { return 0 }

// fileSize is the size, for ahead, of a file as a snapshot lists it.
func fileSize(size uint64) int64 { return int64(min(size, math.MaxInt64)) }

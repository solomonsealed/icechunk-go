// Package cache provides the cache a Repository keeps its decoded immutable
// objects (snapshots and manifests) in.
package cache

import (
	"container/list"
	"context"
	"errors"
	"sync"
	"time"

	"github.com/solomonsealed/icechunk-go/storage"
)

// Cache is a byte-budgeted LRU for immutable values that also collapses
// concurrent loads of the same key into one fetch. Loads are only shared
// within one storage.Scope (see storage.WithScope); completed entries are
// shared by everyone.
type Cache[K comparable] struct {
	mu       sync.Mutex
	budget   int64
	used     int64
	order    *list.List // front = most recently used
	entries  map[K]*list.Element
	inflight map[inflightKey[K]]*inflightLoad
	// large is the last value that was larger than the budget, if nothing
	// was loaded since. Calls for it often come in a series, one for each
	// chunk of an array, and each would load it. It goes before the next load
	// starts, so that it never takes memory beside another one of its size.
	large *entry[K]
}

type inflightKey[K comparable] struct {
	key   K
	scope any
}

type entry[K comparable] struct {
	key  K
	val  any
	size int64
}

type inflightLoad struct {
	done chan struct{}
	val  any
	err  error
	// abandoned is whether the load failed because its caller gave up, which
	// says nothing to the others that wait for it.
	abandoned bool
}

// New returns a cache that holds values of at most budget bytes in total, and
// one larger value until the next load. A budget of 0 or less holds nothing.
func New[K comparable](budget int64) *Cache[K] {
	return &Cache[K]{
		budget:   budget,
		order:    list.New(),
		entries:  map[K]*list.Element{},
		inflight: map[inflightKey[K]]*inflightLoad{},
	}
}

// Budget returns the number of bytes given to New.
func (c *Cache[K]) Budget() int64 { return c.budget }

// Get returns the cached value for key, calling load at most once across
// concurrent callers when it is missing. load returns the value and its size.
func (c *Cache[K]) Get(ctx context.Context, key K, load func() (any, int64, error)) (any, error) {
	for {
		v, err, retry := c.tryGet(ctx, key, load)
		if !retry {
			return v, err
		}
	}
}

// tryGet does one attempt. retry is set when this caller waited on a load
// that failed only because the loading caller's context ended.
func (c *Cache[K]) tryGet(ctx context.Context, key K, load func() (any, int64, error)) (v any, err error, retry bool) {
	c.mu.Lock()
	if el, ok := c.entries[key]; ok {
		c.order.MoveToFront(el)
		v := el.Value.(*entry[K]).val
		c.mu.Unlock()
		return v, nil, false
	}
	if l := c.large; l != nil && l.key == key {
		c.mu.Unlock()
		return l.val, nil, false
	}
	ik := inflightKey[K]{key: key, scope: storage.Scope(ctx)}
	if fl, ok := c.inflight[ik]; ok {
		c.mu.Unlock()
		select {
		case <-fl.done:
			if fl.abandoned && ctx.Err() == nil {
				return nil, nil, true
			}
			return fl.val, fl.err, false
		case <-ctx.Done():
			return nil, ctx.Err(), false
		}
	}
	fl := &inflightLoad{done: make(chan struct{})}
	c.inflight[ik] = fl
	c.large = nil
	c.mu.Unlock()

	val, size, err := load()
	// An error alone doesn't tell: the timeout of an http.Client is a
	// context.DeadlineExceeded too, and holds for the others as well.
	fl.val, fl.err, fl.abandoned = val, err, err != nil && (ended(ctx) || errors.Is(err, context.Canceled))

	c.mu.Lock()
	delete(c.inflight, ik)
	switch {
	case err != nil || c.budget <= 0:
	case size > c.budget:
		c.large = &entry[K]{key: key, val: val, size: size}
	default:
		c.add(key, val, size)
	}
	c.mu.Unlock()
	close(fl.done)
	return val, err, false
}

// Add stores a value that the caller has without loading it, if it is not
// larger than the budget.
func (c *Cache[K]) Add(key K, val any, size int64) {
	c.mu.Lock()
	defer c.mu.Unlock()
	if size <= c.budget {
		c.add(key, val, size)
	}
}

// Take removes the value for key from the cache and returns it. ok is false if
// there is none.
func (c *Cache[K]) Take(key K) (val any, ok bool) {
	c.mu.Lock()
	defer c.mu.Unlock()
	el, ok := c.entries[key]
	if !ok {
		return nil, false
	}
	return c.remove(el).val, true
}

// add stores a value, and drops those used longest ago to make room for it. It
// keeps one that is there already: another scope may have loaded it meanwhile.
func (c *Cache[K]) add(key K, val any, size int64) {
	if _, cached := c.entries[key]; cached {
		return
	}
	c.entries[key] = c.order.PushFront(&entry[K]{key: key, val: val, size: size})
	c.used += size
	for c.used > c.budget {
		c.remove(c.order.Back())
	}
}

func (c *Cache[K]) remove(el *list.Element) *entry[K] {
	e := c.order.Remove(el).(*entry[K])
	delete(c.entries, e.key)
	c.used -= e.size
	return e
}

// ended reports whether a context is over. Its deadline counts from the moment
// it passes: a connection that has the same one can fail just before ctx.Err
// changes.
func ended(ctx context.Context) bool {
	deadline, ok := ctx.Deadline()
	return ctx.Err() != nil || ok && !time.Now().Before(deadline)
}

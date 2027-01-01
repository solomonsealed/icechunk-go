package storage

import (
	"bytes"
	"context"
	"errors"
	"sync"
)

// ErrNotModified is what the function given to ReadIfChanged returns
// (possibly wrapped) for an object that still has the version of its last read.
var ErrNotModified = errors.New("storage: object not modified")

// Object is an object as a read returned it.
type Object struct {
	Data []byte
	// Version is an opaque token such as an ETag, which changes whenever the
	// object does. It is "" if the store promises no such thing.
	Version string
}

// A LastRead keeps an object as it was last read, for a caller that reads it
// again and again. With one on the context of a read (see WithLastRead), a
// storage can ask its store to send the object only if it has changed since, as
// with HTTP's If-None-Match. Every read still asks the store, and returns what
// the object holds when the store answers, as without a LastRead. Storages may
// ignore it, and those that wrap another storage need only pass the context on.
//
// The zero LastRead is empty and ready to use. It is safe for concurrent use,
// also by requests of different scopes (see WithScope): no read waits for
// another one.
type LastRead struct {
	mu  sync.Mutex
	st  Storage
	key string
	obj Object
}

// Reset empties l, so that the next read gets the object whatever its version:
// for a caller that cannot make sense of what it got.
func (l *LastRead) Reset() {
	l.mu.Lock()
	defer l.mu.Unlock()
	l.st, l.key, l.obj = nil, "", Object{}
}

type lastReadKey struct{}

// WithLastRead returns a copy of ctx whose reads of whole objects, by Get with
// nil options or by GetVersion, use l and leave what they return in it.
func WithLastRead(ctx context.Context, l *LastRead) context.Context {
	return context.WithValue(ctx, lastReadKey{}, l)
}

// ReadIfChanged reads the object at key of st as opts say, with get. Storages
// whose store can tell whether an object has changed call it from Get and
// GetVersion.
//
// If the LastRead of ctx holds the object, and opts are nil, get is given the
// object as last. It may then return ErrNotModified in place of an object that
// still has last.Version, and ReadIfChanged returns a copy of last. In all other
// cases last is empty. st has to be comparable, as pointers are.
func ReadIfChanged(ctx context.Context, st Storage, key string, opts *GetOptions,
	get func(ctx context.Context, key string, opts *GetOptions, last Object) (Object, error)) (Object, error) {
	l, _ := ctx.Value(lastReadKey{}).(*LastRead)
	if l == nil || opts != nil {
		return get(ctx, key, opts, Object{})
	}
	var last Object
	l.mu.Lock()
	if l.st == st && l.key == key {
		last = l.obj
	}
	l.mu.Unlock()
	obj, err := get(ctx, key, nil, last)
	if last.Version != "" && errors.Is(err, ErrNotModified) {
		return last.clone(), nil
	}
	if err == nil && obj.Version != "" {
		l.mu.Lock()
		l.st, l.key, l.obj = st, key, obj.clone()
		l.mu.Unlock()
	}
	return obj, err
}

// clone returns a copy of o: whoever reads an object may change its data.
func (o Object) clone() Object {
	return Object{Data: bytes.Clone(o.Data), Version: o.Version}
}

package storage

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"io"
	"math"
)

// ErrTooLarge is returned (possibly wrapped) by a read of a whole object that is
// larger than its context allows (see WithMaxSize).
var ErrTooLarge = errors.New("storage: too large")

type maxSizeKey struct{}

// WithMaxSize returns a copy of ctx whose reads of whole objects, by Get
// without a range or by GetVersion, fail with ErrTooLarge if the object has more
// than n bytes, and read no more than that. Without a positive n there is no
// limit. Storages may ignore it. A storage that reads other objects to answer
// for one has to take the limit off their context.
func WithMaxSize(ctx context.Context, n int64) context.Context {
	return context.WithValue(ctx, maxSizeKey{}, n)
}

// MaxSize returns the limit set on ctx with WithMaxSize, or math.MaxInt64 if
// there is none.
func MaxSize(ctx context.Context) int64 {
	if n, _ := ctx.Value(maxSizeKey{}).(int64); n > 0 {
		return n
	}
	return math.MaxInt64
}

// checkSize refuses an object of size bytes that is larger than ctx allows.
func checkSize(ctx context.Context, key string, size int64) error {
	if most := MaxSize(ctx); size > most {
		return fmt.Errorf("%w: %s has %d bytes, the limit is %d", ErrTooLarge, key, size, most)
	}
	return nil
}

// ReadUpTo reads r to its end, into memory of the size that the store states
// (-1 if it does not). It fails with ErrTooLarge if there are more than most
// bytes, as soon as that shows. Storages read the bodies of answers with it.
func ReadUpTo(r io.Reader, size, most int64) (data []byte, err error) {
	if most < math.MaxInt64 {
		r = io.LimitReader(r, most+1)
	}
	switch {
	case size > most: // no need to read it
	case 0 <= size && size <= 64<<20: // not much memory if it is wrong
		buf := bytes.NewBuffer(make([]byte, 0, size+bytes.MinRead)) // with room to find the end
		_, err = buf.ReadFrom(r)
		data = buf.Bytes()
	default:
		data, err = io.ReadAll(r)
	}
	if err != nil {
		return nil, err
	}
	if size > most || int64(len(data)) > most {
		return nil, fmt.Errorf("%w: the server sent more than the %d bytes asked for", ErrTooLarge, most)
	}
	return data, nil
}

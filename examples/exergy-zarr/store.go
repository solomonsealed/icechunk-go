// Package exergyzarr makes an Icechunk session a store of another Go Zarr
// library, github.com/exergy-dev/zarr-go (imported here as exergy), through
// Session.Store, as icezarr does for solomonsealed/zarr-go:
//
//	s, _ := repo.ReadonlySession(ctx, icechunk.AtBranch("main"))
//	a, _ := exergy.OpenArray[float64](ctx, exergyzarr.New(s), "codecs/zstd")
//	_ = a.Read(ctx, exergy.All(a.Shape()), values)
//
// It is an example of what an adapter of any Zarr library has to translate
// between that library's store contract and Session.Store's:
//
//   - Missing keys: Icechunk's ErrKeyNotFound becomes the library's own
//     sentinel. Other failures, of storage or of decoding, are passed
//     through, so that a reader does not take them for chunks never
//     written and use the fill value.
//   - Byte ranges: full reads, zero lengths, suffixes and reads past the
//     end. Icechunk reads to the end for a negative length and refuses
//     ranges past the end, where exergy refuses negative lengths and clamps.
//   - Listing: exergy lists keys by string prefix, which is Store.WalkKeys,
//     including prefixes inside chunk keys. Its interface has no directory
//     listing, for which Store.ListDir would serve.
//   - Writes: only for a writable session, and refused once it commits.
//     exergy creates arrays and groups with a SetIfNotExists that reports
//     whether it wrote, which Store.SetIfNotExists does not (see
//     Writer.SetIfNotExists).
//   - Deletion: deleting a zarr.json deletes the node and everything below
//     it, as upstream's store does, and deleting a key that is not there
//     is not an error.
//
// The package is a module of its own, so that icechunk-go does not depend
// on exergy-dev/zarr-go. Icechunk holds Zarr v3 hierarchies whose chunk keys
// use the "default" encoding with separator "/", exergy's default: writes of
// other chunk keys fail with store.ErrInvalidKey.
package exergyzarr

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"iter"
	"sync"

	"github.com/exergy-dev/zarr-go/store"
	icechunk "github.com/solomonsealed/icechunk-go"
)

// Store is a session's Zarr hierarchy as an exergy store.Store. It is safe
// for concurrent use.
type Store struct {
	st *icechunk.Store
}

// Writer is a writable session's Zarr hierarchy as an exergy store.Writer,
// so that exergy's CreateArray, CreateGroup and Array.Write work on it.
// Once the session commits, its writes fail with an error wrapping
// store.ErrReadOnly (and icechunk.ErrReadOnlySession).
type Writer struct {
	Store
	createMu sync.Mutex // serializes SetIfNotExists
}

var (
	_ store.Store  = (*Store)(nil)
	_ store.Writer = (*Writer)(nil)
)

// New returns the session as an exergy store: a *Writer if the session is
// writable, else a *Store, which exergy's write paths refuse with
// store.ErrReadOnly.
func New(s *icechunk.Session) store.Store {
	if s.Writable() {
		return &Writer{Store: Store{st: s.Store()}}
	}
	return &Store{st: s.Store()}
}

// Session returns the session the store reads and writes.
func (s *Store) Session() *icechunk.Session { return s.st.Session() }

// Get returns the value of key, or an error wrapping store.ErrKeyNotFound.
func (s *Store) Get(ctx context.Context, key string) ([]byte, error) {
	data, err := s.st.Get(ctx, key)
	if err != nil {
		return nil, readErr(err)
	}
	return data, nil
}

// GetRange returns n bytes of key's value from off, fewer where the value
// ends first, and none from or past its end.
func (s *Store) GetRange(ctx context.Context, key string, off, n int64) ([]byte, error) {
	if off < 0 || n < 0 {
		return nil, fmt.Errorf("%w: %d bytes at offset %d of %q", store.ErrInvalidRange, n, off, key)
	}
	data, err := s.st.GetRange(ctx, key, off, n)
	if re, ok := errors.AsType[*icechunk.RangeError](err); ok {
		// Past the end, which the error gives the size of.
		if off >= re.Size {
			return []byte{}, nil
		}
		data, err = s.st.GetRange(ctx, key, off, -1)
	}
	if err != nil {
		return nil, readErr(err)
	}
	if data == nil {
		data = []byte{}
	}
	return data, nil
}

// GetSuffix returns the last n bytes of key's value, or all of it if it
// is shorter.
func (s *Store) GetSuffix(ctx context.Context, key string, n int64) ([]byte, error) {
	if n < 0 {
		return nil, fmt.Errorf("%w: suffix of %d bytes of %q", store.ErrInvalidRange, n, key)
	}
	data, err := s.st.GetRange(ctx, key, -n, -1)
	if _, ok := errors.AsType[*icechunk.RangeError](err); ok {
		data, err = s.st.Get(ctx, key) // the value has fewer than n bytes
	}
	if err != nil {
		return nil, readErr(err)
	}
	return data[max(int64(len(data))-n, 0):], nil
}

// Exists reports whether key has a value.
func (s *Store) Exists(ctx context.Context, key string) (bool, error) {
	return s.st.Exists(ctx, key)
}

// List yields every key that begins with prefix, compared as strings: "a/b"
// yields the keys of /a/b and of a sibling /a/bc, and "a/c/1/" the chunks
// of /a in row 1, read from the manifests that can hold them (see
// icechunk.Store.WalkKeys). The keys are collected before the first is
// yielded, as exergy's mem store does: exergy's CreateArray with
// WithOverwrite deletes the keys of a path as it lists them, and deleting
// the array's zarr.json deletes its chunks, which a walk still under way
// would then fail to find.
func (s *Store) List(ctx context.Context, prefix string) iter.Seq2[string, error] {
	return func(yield func(string, error) bool) {
		var keys []string
		for k, err := range s.st.WalkKeys(ctx, prefix) {
			if err != nil {
				yield("", err)
				return
			}
			keys = append(keys, k)
		}
		for _, k := range keys {
			if !yield(k, nil) {
				return
			}
		}
	}
}

// Set writes a value: "<path>/zarr.json" creates or updates the array or
// group at path, a chunk key stores the encoded chunk.
func (w *Writer) Set(ctx context.Context, key string, value []byte) error {
	return writeErr(w.st.Set(ctx, key, value))
}

// SetIfNotExists writes value at key unless key has a value, and reports
// whether it wrote it. exergy creates arrays and groups with it, and fails
// the create with store.ErrAlreadyExists when it reports false.
//
// icechunk.Store.SetIfNotExists looks the key up and writes it in one step
// within the session but, as upstream's set_if_not_exists, does not say
// which it did. So the key is looked up before and read back after: the
// value was written if the key had none, and holds value now. Calls are
// serialized, so that of two creates of one key with the same value, as
// two CreateGroup calls of one path make, only the first reports true. The
// same bytes written in between by Set, or by another writer of the
// session, are taken for this write.
func (w *Writer) SetIfNotExists(ctx context.Context, key string, value []byte) (bool, error) {
	w.createMu.Lock()
	defer w.createMu.Unlock()
	if !w.Session().Writable() { // committed: refused, whether or not key has a value
		return false, writeErr(icechunk.ErrReadOnlySession)
	}
	if ok, err := w.st.Exists(ctx, key); err != nil || ok {
		return false, err
	}
	if err := w.st.SetIfNotExists(ctx, key, value); err != nil {
		return false, writeErr(err)
	}
	got, err := w.st.Get(ctx, key)
	switch {
	case errors.Is(err, icechunk.ErrKeyNotFound):
		return true, nil // written, and deleted since
	case err != nil:
		return false, err
	}
	return bytes.Equal(got, value), nil
}

// Delete removes a key. Deleting "<path>/zarr.json" removes the node at
// path and everything below it, as upstream's store does. Deleting a key
// that is not there is not an error.
func (w *Writer) Delete(ctx context.Context, key string) error {
	err := w.st.Delete(ctx, key)
	switch {
	case errors.Is(err, icechunk.ErrKeyNotFound), // including keys Icechunk cannot hold
		errors.Is(err, icechunk.ErrNodeNotFound),
		errors.Is(err, icechunk.ErrNotAnArray),         // a chunk key below a group
		errors.Is(err, icechunk.ErrInvalidChunkCoords): // outside the chunk grid
		return nil
	}
	return writeErr(err)
}

// readErr makes a key the session does not have an error wrapping
// store.ErrKeyNotFound too.
func readErr(err error) error {
	if errors.Is(err, icechunk.ErrKeyNotFound) {
		return fmt.Errorf("%w: %w", store.ErrKeyNotFound, err)
	}
	return err
}

// writeErr makes a write refused for want of a writable session or storage
// an error wrapping store.ErrReadOnly too, and one of a key Icechunk cannot
// hold an error wrapping store.ErrInvalidKey.
func writeErr(err error) error {
	switch {
	case errors.Is(err, icechunk.ErrReadOnlySession), errors.Is(err, icechunk.ErrReadOnlyStorage):
		return fmt.Errorf("%w: %w", store.ErrReadOnly, err)
	case errors.Is(err, icechunk.ErrInvalidKey):
		return fmt.Errorf("%w: %w", store.ErrInvalidKey, err)
	}
	return err
}

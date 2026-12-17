// Package icezarr reads and writes Icechunk repositories with zarr-go. It
// opens an array of a session directly:
//
//	session, _ := repo.ReadonlySession(ctx, icechunk.AtBranch("main"))
//	temp, _ := icezarr.OpenArray(ctx, session, "temperature", nil)
//
// and makes a session a zarr-go store, so that all of zarr-go's arrays and
// groups read and write a repository through it, as icechunk-python's
// session.store is a zarr-python store:
//
//	w, _ := repo.WritableSession(ctx, "main")
//	temp, _ = zarr.OpenArray(ctx, icezarr.NewStore(w), "temperature", nil)
//	_ = temp.Append(ctx, day, 0) // resize, attributes, groups: all of zarr-go
//	_, _ = w.Commit(ctx, "another day", nil)
//
// The store holds the keys upstream's store holds: "zarr.json" and
// "<path>/zarr.json" for metadata, "<path>/c/<i>/<j>…" for chunks. It reads
// the session's snapshot with its uncommitted changes, and writes to a
// writable session until it commits.
//
// Arrays opened through the store are bound to their path, as zarr-python's
// are: a handle reads and writes whatever array is at its path when it is
// used, including one that replaced it. Those from OpenArray and
// CreateArray are bound to their node instead, and fail once it is
// replaced. Two creates of one path through one session are not atomic:
// each checks that the path is free, then writes.
package icezarr

import (
	"context"
	"errors"
	"fmt"
	"slices"
	"strings"

	icechunk "github.com/solomonsealed/icechunk-go"
	zarr "github.com/solomonsealed/zarr-go"
)

// Store is a session's Zarr hierarchy as a zarr-go store. It implements
// zarr.WritableStore and zarr.ListableStore whatever the session: as with
// zarr-go's read-only stores, writes through a read-only session, or one
// that has committed, fail with an error wrapping zarr.ErrReadOnly (and
// icechunk.ErrReadOnlySession). It is safe for concurrent use.
type Store struct {
	st *icechunk.Store
}

var (
	_ zarr.WritableStore = (*Store)(nil)
	_ zarr.ListableStore = (*Store)(nil)
	_ zarr.DirDeleter    = (*Store)(nil)
)

// NewStore returns the session's Zarr hierarchy as a zarr-go store.
func NewStore(s *icechunk.Session) *Store { return &Store{st: s.Store()} }

// Session returns the session the store reads and writes.
func (s *Store) Session() *icechunk.Session { return s.st.Session() }

// Get returns the bytes of key in r. ok is false for keys Icechunk does
// not have, including those it cannot hold (Zarr v2 metadata, chunk keys
// of other encodings). Ranges outside the value are errors, as in zarr-go:
// a suffix longer than the value, or an offset or end past it.
func (s *Store) Get(ctx context.Context, key string, r zarr.ByteRange) ([]byte, bool, error) {
	if err := ctx.Err(); err != nil {
		return nil, false, err
	}
	var data []byte
	var err error
	switch {
	case r.Offset < 0:
		var size int64
		if size, err = s.st.Size(ctx, key); err == nil {
			if r.Offset < -size {
				return nil, true, &zarr.RangeError{Range: r, Size: size}
			}
			data, err = s.st.GetRange(ctx, key, size+r.Offset, -r.Offset)
		}
	case r.Length < 0: // invalid, but a missing key is reported as such first
		var size int64
		if size, err = s.st.Size(ctx, key); err == nil {
			return nil, true, &zarr.RangeError{Range: r, Size: size}
		}
	case r.Length == 0: // to the end
		data, err = s.st.GetRange(ctx, key, r.Offset, -1)
	default:
		data, err = s.st.GetRange(ctx, key, r.Offset, r.Length)
	}
	if errors.Is(err, icechunk.ErrKeyNotFound) {
		return nil, false, nil
	}
	if re, ok := errors.AsType[*icechunk.RangeError](err); ok {
		return nil, true, &zarr.RangeError{Range: r, Size: re.Size}
	}
	if err != nil {
		return nil, false, err
	}
	return data, true, nil
}

// Set writes a value: "<path>/zarr.json" creates or updates the array or
// group at path, a chunk key stores the encoded chunk. Other keys fail
// with icechunk.ErrInvalidKey: Icechunk holds Zarr v3 hierarchies whose
// chunk keys use the "default" encoding with separator "/".
func (s *Store) Set(ctx context.Context, key string, value []byte) error {
	return writeErr(s.st.Set(ctx, key, value))
}

// SetIfNotExists writes a value as Set does, but only if key has none,
// and returns nil either way, as zarr-python's set_if_not_exists does:
// looking the key up and writing it are one step within the session (see
// icechunk.Store.SetIfNotExists). zarr-go releases with
// zarr.SetIfNotExister create missing parent groups with it, so that a
// group created at the same time is kept.
func (s *Store) SetIfNotExists(ctx context.Context, key string, value []byte) error {
	return writeErr(s.st.SetIfNotExists(ctx, key, value))
}

// Delete removes a key. Deleting "<path>/zarr.json" removes the node at
// path and everything below it, as upstream's store does. Deleting a key
// that is not there is not an error, as zarr-go's stores and upstream's
// store have it.
func (s *Store) Delete(ctx context.Context, key string) error {
	err := s.st.Delete(ctx, key)
	switch {
	case errors.Is(err, icechunk.ErrKeyNotFound), // including keys Icechunk cannot hold
		errors.Is(err, icechunk.ErrNodeNotFound),
		errors.Is(err, icechunk.ErrNotAnArray),         // a chunk key below a group
		errors.Is(err, icechunk.ErrInvalidChunkCoords): // outside the chunk grid
		return nil
	}
	return writeErr(err)
}

// DeleteDir clears a path as upstream's store does for zarr-python's
// delete_dir, which zarr-go calls in its place when creating a node with
// Overwrite: it deletes the node at prefix with everything below it, or
// the chunks under a prefix inside an array's chunk keys, and nothing
// otherwise, not even nodes below a path that has none (see
// icechunk.Store.DeleteDir).
func (s *Store) DeleteDir(ctx context.Context, prefix string) error {
	return writeErr(s.st.DeleteDir(ctx, prefix))
}

// writeErr makes a write refused for want of a writable session or storage
// an error wrapping zarr.ErrReadOnly too.
func writeErr(err error) error {
	if errors.Is(err, icechunk.ErrReadOnlySession) || errors.Is(err, icechunk.ErrReadOnlyStorage) {
		return fmt.Errorf("%w: %w", zarr.ErrReadOnly, err)
	}
	return err
}

// List returns, sorted, every key that begins with prefix, compared as
// strings: "a/c/" lists the chunk keys of /a, and "a/b" the keys of /a/b
// and of a sibling /a/bc. It reads only the manifests that can hold such
// keys (see icechunk.Store.WalkKeys).
func (s *Store) List(ctx context.Context, prefix string) ([]string, error) {
	var keys []string
	for k, err := range s.st.WalkKeys(ctx, prefix) {
		if err != nil {
			return nil, err
		}
		keys = append(keys, k)
	}
	slices.Sort(keys)
	return keys, nil
}

// ListDir returns the names directly below prefix ("" for the root, else
// ending in "/"), sorted: a group's zarr.json and its members, an array's
// "c" and zarr.json (as upstream lists them), or the next segment of the
// chunk keys below a prefix inside them ("a/c/" lists "0", "1", …).
// Listing reads the manifests of an array only for prefixes inside its
// chunk keys.
func (s *Store) ListDir(ctx context.Context, prefix string) ([]string, error) {
	if p := strings.Trim(prefix, "/"); p != "" {
		for seg := range strings.SplitSeq(p, "/") {
			if seg == "" || seg == "." || seg == ".." {
				return nil, nil // no key has such a prefix
			}
		}
	}
	names, err := s.st.ListDir(ctx, prefix)
	if errors.Is(err, icechunk.ErrNodeNotFound) {
		return nil, nil
	}
	return names, err
}

// Package storage defines the object-store abstraction Icechunk reads and
// writes repositories through, plus dependency-free implementations (local
// filesystem, in-memory, prefixing).
//
// Network-backed implementations live in sibling packages so that programs
// only link what they use: storage/httpstore (net/http: plain HTTP(S) and
// S3-compatible APIs with SigV4) and cfworker (Cloudflare Workers: R2
// bindings and the JS fetch API, without net/http).
package storage

import (
	"context"
	"errors"
	"fmt"
	"io"
	"io/fs"
	"os"
	"path/filepath"
	"sort"
	"strings"
	"sync"
	"time"
)

// ErrNotFound is returned (possibly wrapped) when an object does not exist.
var ErrNotFound = errors.New("storage: object not found")

// ErrPreconditionFailed is returned (possibly wrapped) when a conditional
// read's IfMatch / IfUnmodifiedSince check fails, i.e. the object changed.
var ErrPreconditionFailed = errors.New("storage: object was modified (precondition failed)")

// ByteRange selects Length bytes starting at Offset.
type ByteRange struct {
	Offset int64
	Length int64
}

// GetOptions refines a read. A nil *GetOptions reads the whole object.
type GetOptions struct {
	// Range limits the read to a byte range. Nil reads the whole object.
	Range *ByteRange
	// IfMatch, when non-empty, requires the object's ETag to match.
	IfMatch string
	// IfUnmodifiedSince, when non-zero, requires the object to not have been
	// modified after this instant.
	IfUnmodifiedSince time.Time
}

// RangeOf is shorthand for a ranged read.
func RangeOf(offset, length int64) *GetOptions {
	return &GetOptions{Range: &ByteRange{Offset: offset, Length: length}}
}

// Storage reads objects from an object store rooted at some prefix. Keys
// are slash-separated paths relative to that root, e.g.
// "snapshots/1CECHNKREP0F1RSTCMT0". Reading a repository needs only
// Storage. Storages that can be written also implement Writer, and may
// implement Lister, Copier and ModTimer. Those whose store can tell whether an
// object has changed may read with ReadIfChanged. Implementations must be safe
// for concurrent use.
type Storage interface {
	Get(ctx context.Context, key string, opts *GetOptions) ([]byte, error)
}

// Lister is implemented by storages that can enumerate keys. It is only
// needed to list branches and tags of spec-v1 repositories.
type Lister interface {
	// List returns all keys under prefix (relative to the storage root).
	List(ctx context.Context, prefix string) ([]string, error)
}

// ---------------------------------------------------------------------------
// Local filesystem

// Local reads objects from a directory on the local filesystem.
type Local struct {
	root    string
	durable bool

	mu      sync.Mutex
	newDirs []string // directories that a durable Put made, whose names may not be on the disk
}

// NewLocal returns a Storage reading from the directory root. Like
// icechunk-python, it leaves it to the system when the files that it writes
// reach the disk. After a power cut, the last commits of a repository may name
// files that are empty or missing (see NewLocalDurable).
func NewLocal(root string) *Local { return &Local{root: root} }

// NewLocalDurable is NewLocal with a Put that returns once the object and its
// name are on the disk. A power cut then leaves a repository as it was after a
// commit, and takes back no commit that has returned. Each object costs two
// flushes of the disk, which take milliseconds on an SSD and tens of them on a
// hard drive.
//
// This is as good as the file system. One without a journal, such as exFAT,
// replaces a file in two steps, so that a power cut can take the repo info
// file; the one before it is in overwritten/. Windows cannot flush names.
func NewLocalDurable(root string) *Local { return &Local{root: root, durable: true} }

func (l *Local) path(key string) (string, error) {
	rel := filepath.FromSlash(key)
	if !filepath.IsLocal(rel) {
		return "", fmt.Errorf("storage: key %q escapes the storage root", key)
	}
	return filepath.Join(l.root, rel), nil
}

// Get implements Storage. IfUnmodifiedSince is checked against the file's
// modification time. Local files have no ETag, so reads with IfMatch fail
// with ErrPreconditionFailed (upstream Icechunk also rejects ETag-checksummed
// virtual chunks in file:// containers).
func (l *Local) Get(ctx context.Context, key string, opts *GetOptions) ([]byte, error) {
	path, err := l.path(key)
	if err != nil {
		return nil, err
	}
	f, err := os.Open(path)
	if err != nil {
		if errors.Is(err, fs.ErrNotExist) {
			return nil, fmt.Errorf("%w: %s", ErrNotFound, key)
		}
		return nil, err
	}
	defer f.Close()
	st, err := f.Stat()
	if err != nil {
		return nil, err
	}
	if st.IsDir() {
		return nil, fmt.Errorf("%w: %s is a directory", ErrNotFound, key)
	}
	if opts != nil && !opts.IfUnmodifiedSince.IsZero() && st.ModTime().Truncate(time.Second).After(opts.IfUnmodifiedSince) {
		return nil, fmt.Errorf("%w: %s", ErrPreconditionFailed, key)
	}
	if opts != nil && opts.IfMatch != "" {
		return nil, fmt.Errorf("%w: %s: local files have no ETag to match %q", ErrPreconditionFailed, key, opts.IfMatch)
	}
	if opts == nil || opts.Range == nil {
		if err := checkSize(ctx, key, st.Size()); err != nil {
			return nil, err
		}
		buf := make([]byte, st.Size())
		_, err := io.ReadFull(f, buf)
		return buf, err
	}
	r := opts.Range
	// Not r.Offset+r.Length > st.Size(): the sum may overflow.
	if r.Offset < 0 || r.Length < 0 || r.Length > st.Size()-r.Offset {
		return nil, fmt.Errorf("storage: range of %d bytes at offset %d out of bounds for %s (size %d)", r.Length, r.Offset, key, st.Size())
	}
	buf := make([]byte, r.Length)
	if _, err := f.ReadAt(buf, r.Offset); err != nil {
		return nil, err
	}
	return buf, nil
}

// List implements Lister. It reads only the directories that can hold keys
// with the prefix. Links are listed as keys and not followed, but the root may
// be a link.
func (l *Local) List(ctx context.Context, prefix string) ([]string, error) {
	root := filepath.Clean(l.root) + string(filepath.Separator) // WalkDir then follows a link
	var keys []string
	err := filepath.WalkDir(root, func(p string, d fs.DirEntry, err error) error {
		if err != nil {
			if errors.Is(err, fs.ErrNotExist) {
				return nil
			}
			return err
		}
		rel, err := filepath.Rel(root, p)
		if err != nil {
			return err
		}
		key := filepath.ToSlash(rel)
		if d.IsDir() {
			// The keys below a directory start with its own and a slash.
			dir := key + "/"
			if key != "." && !strings.HasPrefix(dir, prefix) && !strings.HasPrefix(prefix, dir) {
				return fs.SkipDir
			}
			return nil
		}
		if strings.HasPrefix(key, prefix) {
			keys = append(keys, key)
		}
		return nil
	})
	sort.Strings(keys)
	return keys, err
}

// ---------------------------------------------------------------------------
// In-memory

// Memory is an in-memory Storage, handy for tests and for repositories
// bundled into a binary. Its versions (see Writer.GetVersion) serve as
// ETags, and the times objects were written as their modification times,
// so conditional reads behave as they do on object stores.
type Memory struct {
	mu       sync.RWMutex
	objects  map[string][]byte
	versions map[string]uint64
	modTimes map[string]time.Time
}

// NewMemory returns an in-memory storage holding a copy of objects, written
// now.
func NewMemory(objects map[string][]byte) *Memory {
	m := &Memory{objects: make(map[string][]byte, len(objects)), modTimes: make(map[string]time.Time, len(objects))}
	now := time.Now()
	for k, v := range objects {
		m.objects[k], m.modTimes[k] = v, now
	}
	return m
}

// Get implements Storage. IfMatch is compared with the object's version,
// and IfUnmodifiedSince with the time it was written, to the second as
// object stores do.
func (m *Memory) Get(ctx context.Context, key string, opts *GetOptions) ([]byte, error) {
	m.mu.RLock()
	data, ok := m.objects[key]
	version, modTime := m.version(key), m.modTimes[key]
	m.mu.RUnlock()
	if !ok {
		return nil, fmt.Errorf("%w: %s", ErrNotFound, key)
	}
	if opts != nil && opts.IfMatch != "" && strings.Trim(opts.IfMatch, `"`) != version {
		return nil, fmt.Errorf("%w: %s (version %s, want %s)", ErrPreconditionFailed, key, version, opts.IfMatch)
	}
	if opts != nil && !opts.IfUnmodifiedSince.IsZero() && modTime.Truncate(time.Second).After(opts.IfUnmodifiedSince) {
		return nil, fmt.Errorf("%w: %s", ErrPreconditionFailed, key)
	}
	if opts == nil || opts.Range == nil {
		if err := checkSize(ctx, key, int64(len(data))); err != nil {
			return nil, err
		}
		return append([]byte(nil), data...), nil
	}
	r := opts.Range
	// Not r.Offset+r.Length > len(data): the sum may overflow.
	if r.Offset < 0 || r.Length < 0 || r.Length > int64(len(data))-r.Offset {
		return nil, fmt.Errorf("storage: range of %d bytes at offset %d out of bounds for %s (size %d)", r.Length, r.Offset, key, len(data))
	}
	return append([]byte(nil), data[r.Offset:r.Offset+r.Length]...), nil
}

// List implements Lister.
func (m *Memory) List(ctx context.Context, prefix string) ([]string, error) {
	m.mu.RLock()
	defer m.mu.RUnlock()
	var keys []string
	for k := range m.objects {
		if strings.HasPrefix(k, prefix) {
			keys = append(keys, k)
		}
	}
	sort.Strings(keys)
	return keys, nil
}

// ---------------------------------------------------------------------------
// Prefixing

// prefixed resolves keys under prefix in inner. WithPrefix adds to it
// whichever of Writer, Copier and ModTimer inner implements.
type prefixed struct {
	inner  Storage
	prefix string
}

// WithPrefix returns a Storage whose keys are resolved under prefix in inner.
// A trailing slash is added to a non-empty prefix if missing. The result
// implements Writer, Copier and ModTimer when inner does, and only then, so
// that callers checking for them find what inner supports. It always
// implements Lister, failing when inner cannot list.
func WithPrefix(inner Storage, prefix string) Storage {
	prefix = strings.TrimLeft(prefix, "/")
	if prefix != "" && !strings.HasSuffix(prefix, "/") {
		prefix += "/"
	}
	if prefix == "" {
		return inner
	}
	p := &prefixed{inner: inner, prefix: prefix}
	w, c, m := prefixedWriter{p}, prefixedCopier{p}, prefixedModTimer{p}
	_, isW := inner.(Writer)
	_, isC := inner.(Copier)
	_, isM := inner.(ModTimer)
	switch {
	case isW && isC && isM:
		return struct {
			*prefixed
			prefixedWriter
			prefixedCopier
			prefixedModTimer
		}{p, w, c, m}
	case isW && isC:
		return struct {
			*prefixed
			prefixedWriter
			prefixedCopier
		}{p, w, c}
	case isW && isM:
		return struct {
			*prefixed
			prefixedWriter
			prefixedModTimer
		}{p, w, m}
	case isW:
		return struct {
			*prefixed
			prefixedWriter
		}{p, w}
	case isC && isM:
		return struct {
			*prefixed
			prefixedCopier
			prefixedModTimer
		}{p, c, m}
	case isC:
		return struct {
			*prefixed
			prefixedCopier
		}{p, c}
	case isM:
		return struct {
			*prefixed
			prefixedModTimer
		}{p, m}
	}
	return p
}

func (p *prefixed) Get(ctx context.Context, key string, opts *GetOptions) ([]byte, error) {
	return p.inner.Get(ctx, p.prefix+key, opts)
}

func (p *prefixed) List(ctx context.Context, prefix string) ([]string, error) {
	l, ok := p.inner.(Lister)
	if !ok {
		return nil, fmt.Errorf("storage: %T does not support listing", p.inner)
	}
	keys, err := l.List(ctx, p.prefix+prefix)
	for i, k := range keys {
		keys[i] = strings.TrimPrefix(k, p.prefix)
	}
	return keys, err
}

type prefixedWriter struct{ p *prefixed }

func (w prefixedWriter) GetVersion(ctx context.Context, key string) ([]byte, string, error) {
	return w.p.inner.(Writer).GetVersion(ctx, w.p.prefix+key)
}

func (w prefixedWriter) Put(ctx context.Context, key string, data []byte, opts *PutOptions) (string, error) {
	return w.p.inner.(Writer).Put(ctx, w.p.prefix+key, data, opts)
}

func (w prefixedWriter) Delete(ctx context.Context, key string) error {
	return w.p.inner.(Writer).Delete(ctx, w.p.prefix+key)
}

type prefixedCopier struct{ p *prefixed }

func (c prefixedCopier) Copy(ctx context.Context, src, dst string, opts *PutOptions) (string, error) {
	return c.p.inner.(Copier).Copy(ctx, c.p.prefix+src, c.p.prefix+dst, opts)
}

type prefixedModTimer struct{ p *prefixed }

func (m prefixedModTimer) LastModified(ctx context.Context, key string) (time.Time, error) {
	return m.p.inner.(ModTimer).LastModified(ctx, m.p.prefix+key)
}

// Package storagetest checks a storage against the contracts Icechunk relies
// on: missing keys, byte ranges, versions and conditional writes,
// conditional and repeated reads, size limits, deletion, and, when the storage
// has them, listing, copies and modification times. Each backend's tests run it,
// so that what passes on one storage behaves the same on the others, and it runs
// again behind storage.WithPrefix, which must keep the backend's capabilities.
// Backends in other modules, such as storage/gcsstore, run it too.
package storagetest

import (
	"bytes"
	"context"
	"errors"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/solomonsealed/icechunk-go/storage"
)

// Options describes what a backend legitimately does differently.
type Options struct {
	// NoETags means objects have no ETag, so that reads with IfMatch fail
	// with storage.ErrPreconditionFailed whatever it holds, as upstream's
	// local storage does.
	NoETags bool
	// NoMaxSize means that reads ignore the limit of storage.WithMaxSize.
	NoMaxSize bool
}

// Run checks st, which must implement storage.Writer, using keys under
// "storagetest/". Then it checks st behind storage.WithPrefix.
func Run(t *testing.T, st storage.Storage, o Options) {
	t.Helper()
	check(t, st, o)
	t.Run("prefixed", func(t *testing.T) {
		p := storage.WithPrefix(st, "prefixed/")
		if got, want := capabilities(p), capabilities(st); got != want {
			t.Fatalf("WithPrefix: capabilities %s, inner has %s", got, want)
		}
		check(t, p, o)
		w := p.(storage.Writer)
		if _, err := w.Put(context.Background(), "storagetest/where", []byte("here"), nil); err != nil {
			t.Fatal(err)
		}
		if data, err := st.Get(context.Background(), "prefixed/storagetest/where", nil); err != nil || string(data) != "here" {
			t.Errorf("object written through the prefix, read without it: %q, %v", data, err)
		}
	})
}

// capabilities lists the optional interfaces st implements.
func capabilities(st storage.Storage) string {
	var s string
	if _, ok := st.(storage.Writer); ok {
		s += " Writer"
	}
	if _, ok := st.(storage.Copier); ok {
		s += " Copier"
	}
	if _, ok := st.(storage.ModTimer); ok {
		s += " ModTimer"
	}
	return "[" + s + " ]"
}

func check(t *testing.T, st storage.Storage, o Options) {
	ctx := context.Background()
	w, ok := st.(storage.Writer)
	if !ok {
		t.Fatalf("%T does not implement storage.Writer", st)
	}
	put := func(t *testing.T, key, data string, opts *storage.PutOptions) string {
		t.Helper()
		v, err := w.Put(ctx, key, []byte(data), opts)
		if err != nil {
			t.Fatalf("Put %s: %v", key, err)
		}
		return v
	}
	get := func(t *testing.T, key string, opts *storage.GetOptions, want string) {
		t.Helper()
		data, err := st.Get(ctx, key, opts)
		if err != nil || string(data) != want {
			t.Errorf("Get %s %+v = %q, %v; want %q", key, opts, data, err, want)
		}
	}
	failsWith := func(t *testing.T, what string, err, want error) {
		t.Helper()
		if !errors.Is(err, want) {
			t.Errorf("%s: %v, want %v", what, err, want)
		}
	}

	t.Run("missing", func(t *testing.T) {
		key := "storagetest/missing"
		_, err := st.Get(ctx, key, nil)
		failsWith(t, "Get", err, storage.ErrNotFound)
		_, err = st.Get(ctx, key, storage.RangeOf(0, 1))
		failsWith(t, "ranged Get", err, storage.ErrNotFound)
		_, err = st.Get(ctx, key, &storage.GetOptions{IfMatch: "x", IfUnmodifiedSince: time.Now().Add(-time.Hour)})
		failsWith(t, "conditional Get", err, storage.ErrNotFound)
		_, _, err = w.GetVersion(ctx, key)
		failsWith(t, "GetVersion", err, storage.ErrNotFound)
		if err := w.Delete(ctx, key); err != nil {
			t.Errorf("Delete: %v", err)
		}
		if m, ok := st.(storage.ModTimer); ok {
			_, err := m.LastModified(ctx, key)
			failsWith(t, "LastModified", err, storage.ErrNotFound)
		}
		if c, ok := st.(storage.Copier); ok {
			_, err := c.Copy(ctx, key, key+"-copy", nil)
			failsWith(t, "Copy", err, storage.ErrNotFound)
		}
	})

	t.Run("ranges", func(t *testing.T) {
		key := "storagetest/ranges"
		data := []byte("0123456789")
		put(t, key, string(data), nil)
		data[0] = 'x' // the storage keeps its own copy
		get(t, key, nil, "0123456789")
		get(t, key, storage.RangeOf(0, 10), "0123456789")
		get(t, key, storage.RangeOf(2, 3), "234")
		get(t, key, storage.RangeOf(9, 1), "9")
		got, err := st.Get(ctx, key, nil)
		if err != nil {
			t.Fatal(err)
		}
		got[0] = 'x' // and returns copies
		get(t, key, nil, "0123456789")
	})

	t.Run("conditional writes", func(t *testing.T) {
		key := "storagetest/versions"
		v1 := put(t, key, "one", &storage.PutOptions{IfNotExists: true})
		_, err := w.Put(ctx, key, []byte("two"), &storage.PutOptions{IfNotExists: true})
		failsWith(t, "IfNotExists over an object", err, storage.ErrPreconditionFailed)
		if data, v, err := w.GetVersion(ctx, key); err != nil || string(data) != "one" || v != v1 {
			t.Errorf("GetVersion = %q, %q, %v; Put returned %q", data, v, err, v1)
		}
		_, err = w.Put(ctx, key, []byte("two"), &storage.PutOptions{IfMatch: "stale"})
		failsWith(t, "IfMatch with another version", err, storage.ErrPreconditionFailed)
		_, err = w.Put(ctx, key+"-missing", []byte("two"), &storage.PutOptions{IfMatch: v1})
		failsWith(t, "IfMatch on a missing object", err, storage.ErrPreconditionFailed)
		v2 := put(t, key, "two", &storage.PutOptions{IfMatch: v1})
		if v2 == v1 {
			t.Errorf("new content kept version %q", v1)
		}
		_, err = w.Put(ctx, key, []byte("three"), &storage.PutOptions{IfMatch: v1})
		failsWith(t, "IfMatch with the version replaced", err, storage.ErrPreconditionFailed)
		get(t, key, nil, "two")
		if v3 := put(t, key, "three", nil); v3 == v2 {
			t.Errorf("unconditional Put kept version %q", v2)
		}
	})

	t.Run("conditional reads", func(t *testing.T) {
		key := "storagetest/conditional"
		before := time.Now().Add(-time.Hour)
		v := put(t, key, "data", nil)
		// As SetVirtualRef records it: the second the object was written.
		written := time.Now().Truncate(time.Second)
		if o.NoETags {
			_, err := st.Get(ctx, key, &storage.GetOptions{IfMatch: v})
			failsWith(t, "IfMatch without ETags", err, storage.ErrPreconditionFailed)
		} else {
			get(t, key, &storage.GetOptions{IfMatch: v}, "data")
			get(t, key, &storage.GetOptions{IfMatch: `"` + strings.Trim(v, `"`) + `"`}, "data") // as an HTTP ETag
			get(t, key, &storage.GetOptions{Range: &storage.ByteRange{Offset: 1, Length: 2}, IfMatch: v}, "at")
		}
		_, err := st.Get(ctx, key, &storage.GetOptions{IfMatch: "other"})
		failsWith(t, "IfMatch with another version", err, storage.ErrPreconditionFailed)
		get(t, key, &storage.GetOptions{IfUnmodifiedSince: written}, "data")
		get(t, key, &storage.GetOptions{IfUnmodifiedSince: time.Now().Add(time.Hour)}, "data")
		_, err = st.Get(ctx, key, &storage.GetOptions{IfUnmodifiedSince: before})
		failsWith(t, "IfUnmodifiedSince before the write", err, storage.ErrPreconditionFailed)
		_, err = st.Get(ctx, key, &storage.GetOptions{Range: &storage.ByteRange{Offset: 1, Length: 2}, IfUnmodifiedSince: before})
		failsWith(t, "ranged IfUnmodifiedSince before the write", err, storage.ErrPreconditionFailed)

		put(t, key, "changed", nil)
		_, err = st.Get(ctx, key, &storage.GetOptions{IfMatch: v})
		failsWith(t, "IfMatch after the object changed", err, storage.ErrPreconditionFailed)
	})

	// A read with a LastRead returns what one without it does, whether the
	// object has changed or not.
	t.Run("repeated reads", func(t *testing.T) {
		key := "storagetest/repeated"
		ctx := storage.WithLastRead(ctx, &storage.LastRead{})
		for _, content := range []string{"one", "two", "two", "", "four"} {
			version := put(t, key, content, nil)
			for range 2 {
				data, err := st.Get(ctx, key, nil)
				if err != nil || string(data) != content {
					t.Errorf("Get = %q, %v; want %q", data, err, content)
				}
				clear(data) // the caller's own
				data, v, err := w.GetVersion(ctx, key)
				if err != nil || string(data) != content || v != version {
					t.Errorf("GetVersion = %q, %q, %v; want %q, %q", data, v, err, content, version)
				}
				clear(data)
			}
		}
		if data, err := st.Get(ctx, key, storage.RangeOf(1, 2)); err != nil || string(data) != "ou" {
			t.Errorf("ranged Get = %q, %v; want %q", data, err, "ou")
		}
		put(t, key+"-other", "other", nil)
		if data, err := st.Get(ctx, key+"-other", nil); err != nil || string(data) != "other" {
			t.Errorf("Get of another object = %q, %v", data, err)
		}
		if err := w.Delete(ctx, key); err != nil {
			t.Fatal(err)
		}
		_, err := st.Get(ctx, key, nil)
		failsWith(t, "Get after Delete", err, storage.ErrNotFound)
	})

	if !o.NoMaxSize {
		t.Run("size limits", func(t *testing.T) {
			key := "storagetest/limited"
			v := put(t, key, "0123456789", nil)
			for _, limit := range []int64{0, 10, 11} {
				ctx := storage.WithMaxSize(ctx, limit)
				if data, err := st.Get(ctx, key, nil); err != nil || string(data) != "0123456789" {
					t.Errorf("Get of 10 bytes, limit %d: %q, %v", limit, data, err)
				}
				if data, version, err := w.GetVersion(ctx, key); err != nil || string(data) != "0123456789" || version != v {
					t.Errorf("GetVersion of 10 bytes, limit %d: %q, %q, %v", limit, data, version, err)
				}
			}
			ctx := storage.WithMaxSize(ctx, 9)
			data, err := st.Get(ctx, key, nil)
			failsWith(t, "Get of 10 bytes, limit 9", err, storage.ErrTooLarge)
			if data != nil {
				t.Errorf("Get of 10 bytes, limit 9: %q", data)
			}
			_, _, err = w.GetVersion(ctx, key)
			failsWith(t, "GetVersion of 10 bytes, limit 9", err, storage.ErrTooLarge)
			if data, err := st.Get(ctx, key, storage.RangeOf(0, 10)); err != nil || string(data) != "0123456789" {
				t.Errorf("Get of a range of 10 bytes, limit 9: %q, %v", data, err)
			}
			_, err = st.Get(ctx, key+"-missing", nil)
			failsWith(t, "Get of a missing object", err, storage.ErrNotFound)
		})
	}

	t.Run("delete", func(t *testing.T) {
		key := "storagetest/delete"
		put(t, key, "data", nil)
		if err := w.Delete(ctx, key); err != nil {
			t.Fatal(err)
		}
		_, err := st.Get(ctx, key, nil)
		failsWith(t, "Get after Delete", err, storage.ErrNotFound)
		_, _, err = w.GetVersion(ctx, key)
		failsWith(t, "GetVersion after Delete", err, storage.ErrNotFound)
		if m, ok := st.(storage.ModTimer); ok {
			_, err := m.LastModified(ctx, key)
			failsWith(t, "LastModified after Delete", err, storage.ErrNotFound)
		}
		if err := w.Delete(ctx, key); err != nil {
			t.Errorf("second Delete: %v", err)
		}
		put(t, key, "again", &storage.PutOptions{IfNotExists: true})
	})

	if l, ok := st.(storage.Lister); ok {
		t.Run("list", func(t *testing.T) {
			put(t, "storagetest/list/b/c", "", nil)
			put(t, "storagetest/list/a", "", nil)
			put(t, "storagetest/lister", "", nil)
			keys, err := l.List(ctx, "storagetest/list/")
			if want := []string{"storagetest/list/a", "storagetest/list/b/c"}; err != nil || !slices.Equal(keys, want) {
				t.Errorf("List = %q, %v; want %q", keys, err, want)
			}
		})
	}

	if m, ok := st.(storage.ModTimer); ok {
		t.Run("modification times", func(t *testing.T) {
			key := "storagetest/modtime"
			start := time.Now().Truncate(time.Second)
			put(t, key, "data", nil)
			end := time.Now()
			mt, err := m.LastModified(ctx, key)
			if err != nil || mt.Before(start) || mt.After(end) {
				t.Errorf("LastModified = %v, %v; written between %v and %v", mt, err, start, end)
			}
		})
	}

	if c, ok := st.(storage.Copier); ok {
		t.Run("copy", func(t *testing.T) {
			src, dst := "storagetest/copy-src", "storagetest/copy-dst"
			v := put(t, src, "data", nil)
			_, err := c.Copy(ctx, src, dst, &storage.PutOptions{IfMatch: "stale"})
			failsWith(t, "Copy IfMatch with another version", err, storage.ErrPreconditionFailed)
			cv, err := c.Copy(ctx, src, dst, &storage.PutOptions{IfMatch: v})
			if err != nil {
				t.Fatal(err)
			}
			data, dv, err := w.GetVersion(ctx, dst)
			if err != nil || !bytes.Equal(data, []byte("data")) || dv != cv {
				t.Errorf("copy = %q, version %q, %v; Copy returned %q", data, dv, err, cv)
			}
		})
	}
}

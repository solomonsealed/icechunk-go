package exergyzarr_test

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"math"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"sync"
	"testing"

	exergy "github.com/exergy-dev/zarr-go"
	"github.com/exergy-dev/zarr-go/store"
	icechunk "github.com/solomonsealed/icechunk-go"
	"github.com/solomonsealed/icechunk-go/examples/exergy-zarr"
	"github.com/solomonsealed/icechunk-go/storage"
)

// writer returns the store of a writable session of a new repository.
func writer(t *testing.T) (store.Writer, *icechunk.Repository, string) {
	t.Helper()
	repo, dir := newRepo(t)
	s, err := repo.WritableSession(context.Background(), "main")
	if err != nil {
		t.Fatal(err)
	}
	return exergyzarr.New(s).(store.Writer), repo, dir
}

func arrayDoc(shape, chunks int) []byte {
	return fmt.Appendf(nil, `{"zarr_format":3,"node_type":"array","shape":[%d],"data_type":"uint8",`+
		`"chunk_grid":{"name":"regular","configuration":{"chunk_shape":[%d]}},`+
		`"chunk_key_encoding":{"name":"default","configuration":{"separator":"/"}},`+
		`"fill_value":0,"codecs":[{"name":"bytes"}],"attributes":{}}`, shape, chunks)
}

func groupDoc(attrs string) []byte {
	return []byte(`{"zarr_format":3,"node_type":"group","attributes":` + attrs + `}`)
}

func set(t *testing.T, w store.Writer, key string, value []byte) {
	t.Helper()
	if err := w.Set(context.Background(), key, value); err != nil {
		t.Fatalf("Set(%q): %v", key, err)
	}
}

// Keys the session does not have are store.ErrKeyNotFound, whatever the
// range asked for, and do not exist.
func TestMissingKeys(t *testing.T) {
	ctx := context.Background()
	w, _, _ := writer(t)
	set(t, w, "zarr.json", groupDoc("{}"))
	set(t, w, "a/zarr.json", arrayDoc(4, 2))
	set(t, w, "a/c/0", []byte{1, 2})
	for _, key := range []string{
		"nope/zarr.json", // no node
		"a/c/1",          // a chunk never written
		"a/c/9",          // outside the chunk grid
		"c/0",            // a chunk key of a group
		"a/.zarray",      // a key Icechunk cannot hold
	} {
		reads := map[string]func() ([]byte, error){
			"Get":          func() ([]byte, error) { return w.Get(ctx, key) },
			"GetRange 0 0": func() ([]byte, error) { return w.GetRange(ctx, key, 0, 0) },
			"GetRange 0 4": func() ([]byte, error) { return w.GetRange(ctx, key, 0, 4) },
			"GetSuffix 0":  func() ([]byte, error) { return w.GetSuffix(ctx, key, 0) },
			"GetSuffix 4":  func() ([]byte, error) { return w.GetSuffix(ctx, key, 4) },
		}
		for name, read := range reads {
			if _, err := read(); !errors.Is(err, store.ErrKeyNotFound) || !errors.Is(err, icechunk.ErrKeyNotFound) {
				t.Errorf("%s %q: %v, want store.ErrKeyNotFound and icechunk.ErrKeyNotFound", name, key, err)
			}
		}
		if ok, err := w.Exists(ctx, key); ok || err != nil {
			t.Errorf("Exists(%q) = %v, %v", key, ok, err)
		}
	}
}

// A chunk that the session has but cannot read is an error other than a
// missing key, so that exergy fails the read rather than use the fill
// value: its object missing from storage, or its manifest not decoding.
func TestStorageFailuresPassThrough(t *testing.T) {
	ctx := context.Background()
	for _, c := range []struct {
		dir  string // whose files are broken
		want error
	}{
		{"chunks", storage.ErrNotFound},
		{"manifests", icechunk.ErrFormat},
	} {
		t.Run(c.dir, func(t *testing.T) {
			w, repo, dir := writer(t)
			a, err := exergy.CreateArray[float64](ctx, w, "", []int64{200}, []int64{100})
			if err != nil {
				t.Fatal(err)
			}
			values := make([]float64, 200) // two chunks of 800 bytes, too large to inline
			for i := range values {
				values[i] = float64(i)
			}
			if err := a.Write(ctx, exergy.All(a.Shape()), values); err != nil {
				t.Fatal(err)
			}
			if _, err := w.(*exergyzarr.Writer).Session().Commit(ctx, "two chunks", nil); err != nil {
				t.Fatal(err)
			}
			files, err := os.ReadDir(filepath.Join(dir, c.dir))
			if err != nil || len(files) == 0 {
				t.Fatalf("%s: %v, %d files", c.dir, err, len(files))
			}
			for _, f := range files {
				if c.dir == "chunks" {
					err = os.Remove(filepath.Join(dir, c.dir, f.Name()))
				} else {
					err = os.WriteFile(filepath.Join(dir, c.dir, f.Name()), []byte("not a manifest"), 0o644)
				}
				if err != nil {
					t.Fatal(err)
				}
			}

			repo, err = icechunk.Open(ctx, storage.NewLocal(dir), nil) // nothing cached
			if err != nil {
				t.Fatal(err)
			}
			s, err := repo.ReadonlySession(ctx, icechunk.AtBranch("main"))
			if err != nil {
				t.Fatal(err)
			}
			st := exergyzarr.New(s)
			if _, err := st.Get(ctx, "c/0"); !errors.Is(err, c.want) || errors.Is(err, store.ErrKeyNotFound) {
				t.Errorf("Get: %v, want %v and not store.ErrKeyNotFound", err, c.want)
			}
			if _, err := st.GetSuffix(ctx, "c/1", 16); !errors.Is(err, c.want) || errors.Is(err, store.ErrKeyNotFound) {
				t.Errorf("GetSuffix: %v, want %v and not store.ErrKeyNotFound", err, c.want)
			}
			b, err := exergy.OpenArray[float64](ctx, st, "")
			if err != nil {
				t.Fatal(err)
			}
			if err := b.Read(ctx, exergy.All(b.Shape()), values); !errors.Is(err, c.want) {
				t.Errorf("Read: %v, want %v", err, c.want)
			}
		})
	}
}

// Ranges follow exergy's GetRange and GetSuffix contracts, which clamp
// where Icechunk refuses, for metadata, inline chunks and chunks in their
// own objects, before and after a commit.
func TestRanges(t *testing.T) {
	ctx := context.Background()
	w, repo, _ := writer(t)
	native := make([]byte, 1000) // above the inline threshold of 512 bytes
	for i := range native {
		native[i] = byte('a' + i%26)
	}
	values := map[string][]byte{
		"g/zarr.json": groupDoc(`{"digits":"0123456789"}`),
		"a/c/0":       []byte("0123456789"),
		"a/c/1":       native,
	}
	set(t, w, "zarr.json", groupDoc("{}"))
	set(t, w, "a/zarr.json", arrayDoc(4, 2))
	for key, v := range values {
		set(t, w, key, v)
	}

	check := func(t *testing.T, st store.Store) {
		for key, val := range values {
			size := int64(len(val))
			for _, c := range []struct {
				off, n int64
				want   []byte // nil: ErrInvalidRange
			}{
				{-1, 4, nil},
				{0, -1, nil},
				{3, 0, []byte{}},
				{size + 5, 3, []byte{}},
				{size, 3, []byte{}},
				{size, 0, []byte{}},
				{5, size, val[5:]},
				{0, math.MaxInt64, val},
				{5, math.MaxInt64, val[5:]},
				{2, 4, val[2:6]},
				{0, size, val},
			} {
				got, err := st.GetRange(ctx, key, c.off, c.n)
				switch {
				case c.want == nil:
					if !errors.Is(err, store.ErrInvalidRange) {
						t.Errorf("GetRange(%q, %d, %d): %v, want store.ErrInvalidRange", key, c.off, c.n, err)
					}
				case err != nil || got == nil || !bytes.Equal(got, c.want):
					t.Errorf("GetRange(%q, %d, %d) = %q, %v, want %q", key, c.off, c.n, got, err, c.want)
				}
			}
			for _, c := range []struct {
				n    int64
				want []byte
			}{
				{-1, nil},
				{0, []byte{}},
				{4, val[size-4:]},
				{size, val},
				{size + 100, val},
				{math.MaxInt64, val},
			} {
				got, err := st.GetSuffix(ctx, key, c.n)
				switch {
				case c.want == nil:
					if !errors.Is(err, store.ErrInvalidRange) {
						t.Errorf("GetSuffix(%q, %d): %v, want store.ErrInvalidRange", key, c.n, err)
					}
				case err != nil || got == nil || !bytes.Equal(got, c.want):
					t.Errorf("GetSuffix(%q, %d) = %q, %v, want %q", key, c.n, got, err, c.want)
				}
			}
			if got, err := st.Get(ctx, key); err != nil || !bytes.Equal(got, val) {
				t.Errorf("Get(%q) = %q, %v, want %q", key, got, err, val)
			}
		}
	}
	t.Run("session", func(t *testing.T) { check(t, w) })
	if _, err := w.(*exergyzarr.Writer).Session().Commit(ctx, "values", nil); err != nil {
		t.Fatal(err)
	}
	s, err := repo.ReadonlySession(ctx, icechunk.AtBranch("main"))
	if err != nil {
		t.Fatal(err)
	}
	t.Run("committed", func(t *testing.T) { check(t, exergyzarr.New(s)) })
}

// List yields the keys that begin with the prefix, compared as strings,
// including prefixes inside chunk keys, as ListPrefix lists them.
func TestList(t *testing.T) {
	ctx := context.Background()
	s := fixture(t)
	st := exergyzarr.New(s)
	all, err := s.Store().ListPrefix(ctx, "")
	if err != nil {
		t.Fatal(err)
	}
	for _, prefix := range []string{
		"",
		"codecs/",
		"codecs/sharded", // and codecs/sharded_index_start
		"codecs/zstd/c/1",
		"codecs/zstd/c/1/",
		"codecs/zstd/c/1/1",
		"types/int",
		"nope",
	} {
		var want, got []string
		for _, k := range all {
			if strings.HasPrefix(k, prefix) {
				want = append(want, k)
			}
		}
		for k, err := range st.List(ctx, prefix) {
			if err != nil {
				t.Fatalf("List(%q): %v", prefix, err)
			}
			got = append(got, k)
		}
		slices.Sort(got)
		if !slices.Equal(got, want) {
			t.Errorf("List(%q) = %v, want %v", prefix, got, want)
		}
		if prefix != "nope" && len(want) == 0 {
			t.Errorf("no key begins with %q", prefix)
		}
	}
}

// Deleting a zarr.json deletes the node and everything below it, and
// deleting a key that is not there is not an error. exergy's create with
// WithOverwrite, which deletes the keys of the path as it lists them,
// replaces an array and its chunks.
func TestDelete(t *testing.T) {
	ctx := context.Background()
	w, _, _ := writer(t)
	if _, err := exergy.CreateGroup(ctx, w, ""); err != nil {
		t.Fatal(err)
	}
	if _, err := exergy.CreateGroup(ctx, w, "g"); err != nil {
		t.Fatal(err)
	}
	for _, path := range []string{"g/a", "g/b", "x"} {
		a, err := exergy.CreateArray[float32](ctx, w, path, []int64{4}, []int64{2})
		if err != nil {
			t.Fatal(err)
		}
		if err := a.Write(ctx, exergy.All(a.Shape()), []float32{1, 2, 3, 4}); err != nil {
			t.Fatal(err)
		}
	}
	if err := w.Delete(ctx, "g/zarr.json"); err != nil {
		t.Fatal(err)
	}
	for _, key := range []string{"g/zarr.json", "g/a/zarr.json", "g/a/c/0", "g/b/c/1"} {
		if ok, err := w.Exists(ctx, key); ok || err != nil {
			t.Errorf("Exists(%q) = %v, %v after deleting g/zarr.json", key, ok, err)
		}
	}
	for _, key := range []string{"zarr.json", "x/zarr.json", "x/c/0"} {
		if ok, err := w.Exists(ctx, key); !ok || err != nil {
			t.Errorf("Exists(%q) = %v, %v after deleting g/zarr.json", key, ok, err)
		}
	}
	for _, key := range []string{"g/zarr.json", "g/a/c/0", "x/c/9", "c/0", "x/.zarray"} {
		if err := w.Delete(ctx, key); err != nil {
			t.Errorf("Delete(%q) of a missing key: %v", key, err)
		}
	}

	a, err := exergy.CreateArray[float32](ctx, w, "x", []int64{4}, []int64{2},
		exergy.WithOverwrite(), exergy.WithFillValue(float32(-1)))
	if err != nil {
		t.Fatal(err)
	}
	got := make([]float32, 4)
	if err := a.Read(ctx, exergy.All(a.Shape()), got); err != nil {
		t.Fatal(err)
	}
	if want := []float32{-1, -1, -1, -1}; !slices.Equal(got, want) {
		t.Errorf("overwritten array reads %v, want %v", got, want)
	}
}

// SetIfNotExists keeps the first value and reports whether it wrote, so
// that of concurrent creates of one path exactly one succeeds, whether
// they write the same zarr.json or not.
func TestSetIfNotExists(t *testing.T) {
	ctx := context.Background()
	w, _, _ := writer(t)
	set(t, w, "zarr.json", groupDoc("{}"))
	set(t, w, "a/zarr.json", arrayDoc(4, 2))
	for key, values := range map[string][2][]byte{
		"g/zarr.json": {groupDoc(`{"n":1}`), groupDoc(`{"n":2}`)},
		"a/c/0":       {[]byte("first"), []byte("second")},
	} {
		for i, v := range values {
			if ok, err := w.SetIfNotExists(ctx, key, v); ok != (i == 0) || err != nil {
				t.Errorf("SetIfNotExists(%q, %q) = %v, %v", key, v, ok, err)
			}
		}
		if got, err := w.Get(ctx, key); err != nil || !bytes.Equal(got, values[0]) {
			t.Errorf("Get(%q) = %q, %v, want %q", key, got, err, values[0])
		}
	}
	if _, err := w.SetIfNotExists(ctx, "a/.zarray", []byte("{}")); !errors.Is(err, store.ErrInvalidKey) {
		t.Errorf("SetIfNotExists of a key Icechunk cannot hold: %v, want store.ErrInvalidKey", err)
	}

	const runs, creators = 500, 8
	for run := range runs {
		for _, same := range []bool{true, false} {
			path := fmt.Sprintf("r%d-%v", run, same)
			var wg sync.WaitGroup
			errs := make([]error, creators)
			for i := range creators {
				wg.Go(func() {
					attrs := map[string]any{"by": 0}
					if !same {
						attrs["by"] = i
					}
					_, errs[i] = exergy.CreateGroup(ctx, w, path, exergy.WithAttributes(attrs))
				})
			}
			wg.Wait()
			winner := -1
			for i, err := range errs {
				switch {
				case err == nil && winner < 0:
					winner = i
				case err == nil:
					t.Fatalf("%s: creators %d and %d both created it", path, winner, i)
				case !errors.Is(err, store.ErrAlreadyExists):
					t.Fatalf("%s: %v", path, err)
				}
			}
			if winner < 0 {
				t.Fatalf("%s: nobody created it", path)
			}
			g, err := exergy.Open(ctx, w, path)
			if err != nil {
				t.Fatal(err)
			}
			if by := g.(*exergy.Group).Attrs()["by"]; !same && by != float64(winner) {
				t.Errorf("%s: created by %d, holds the attributes of %v", path, winner, by)
			}
		}
	}
}

// Racing another writer of the session that creates the same key with
// icechunk.Store.SetIfNotExists, the store reports that it wrote exactly
// when its value is the one kept.
func TestSetIfNotExistsAgainstSession(t *testing.T) {
	ctx := context.Background()
	w, _, _ := writer(t)
	s := w.(*exergyzarr.Writer).Session()
	ours, theirs := groupDoc(`{"by":"exergy"}`), groupDoc(`{"by":"session"}`)
	for run := range 2000 {
		key := fmt.Sprintf("r%d/zarr.json", run)
		var wrote bool
		var err, serr error
		var wg sync.WaitGroup
		start := make(chan struct{})
		wg.Go(func() { <-start; wrote, err = w.SetIfNotExists(ctx, key, ours) })
		wg.Go(func() { <-start; serr = s.Store().SetIfNotExists(ctx, key, theirs) })
		close(start)
		wg.Wait()
		if err != nil || serr != nil {
			t.Fatal(err, serr)
		}
		got, err := w.Get(ctx, key)
		if err != nil {
			t.Fatal(err)
		}
		if kept := bytes.Equal(got, ours); wrote != kept {
			t.Fatalf("%s: reported written %v, holds %s", key, wrote, got)
		}
	}
}

// Icechunk holds the chunk keys of the "default" encoding with separator
// "/" only: exergy's writes of other chunk keys fail.
func TestOtherChunkKeys(t *testing.T) {
	ctx := context.Background()
	w, _, _ := writer(t)
	a, err := exergy.CreateArray[float32](ctx, w, "dots", []int64{4}, []int64{2}, exergy.WithChunkKeySeparator("."))
	if err != nil {
		t.Fatal(err)
	}
	if err := a.Write(ctx, exergy.All(a.Shape()), []float32{1, 2, 3, 4}); !errors.Is(err, store.ErrInvalidKey) {
		t.Errorf("write: %v, want store.ErrInvalidKey", err)
	}
}

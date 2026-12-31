package icechunk_test

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"testing"

	icechunk "github.com/solomonsealed/icechunk-go"
	"github.com/solomonsealed/icechunk-go/storage"
)

// splitArrayRepo creates a repository whose array /a has n manifests, each
// with one int32.
func splitArrayRepo(t *testing.T, n int, opts *icechunk.Options) *icechunk.Repository {
	t.Helper()
	ctx := context.Background()
	repo, err := icechunk.CreateWithConfig(ctx, storage.NewMemory(nil), opts, &icechunk.RepositoryConfig{ManifestSplitting: []icechunk.SplitRule{{
		Arrays: icechunk.AnyArray(), Dims: []icechunk.DimSplit{{Dim: icechunk.AnyDim(), NumChunks: 1}}}}})
	if err != nil {
		t.Fatal(err)
	}
	_, err = repo.Transaction(ctx, "main", "chunks", func(s *icechunk.Session) error {
		if err := s.SetMetadata(ctx, "/a", int32Array([]uint64{uint64(n)}, []uint64{1})); err != nil {
			return err
		}
		h, err := s.ArrayHandle("/a")
		for i := 0; i < n && err == nil; i++ {
			err = h.SetChunk(ctx, []uint32{uint32(i)}, int32Bytes(int32(i)), nil)
		}
		return err
	}, nil)
	if err != nil {
		t.Fatal(err)
	}
	return repo
}

// Reading or writing a chunk costs the same however many manifests its array
// has. Each decoded the array's node first, with a ref for every manifest
// (#120).
func TestChunkAccessCost(t *testing.T) {
	ctx := context.Background()
	at, data := []uint32{0}, int32Bytes(5)
	// The operations, each on a session that has changed nothing yet and, when
	// it writes, on one that has a new zarr.json for the array.
	ops := func(t *testing.T, repo *icechunk.Repository) map[string]func() error {
		r, err := repo.ReadonlySession(ctx, icechunk.AtBranch("main"))
		if err != nil {
			t.Fatal(err)
		}
		w, err := repo.WritableSession(ctx, "main")
		if err != nil {
			t.Fatal(err)
		}
		n, err := w.Node("/a")
		if err != nil {
			t.Fatal(err)
		}
		doc := bytes.Replace(n.ZarrMetadata, []byte(`"attributes":{}`), []byte(`"attributes":{"k":1}`), 1)
		if err := w.SetMetadata(ctx, "/a", doc); err != nil {
			t.Fatal(err)
		}
		rh, err := r.ArrayHandle("/a")
		if err != nil {
			t.Fatal(err)
		}
		wh, err := w.ArrayHandle("/a")
		if err != nil {
			t.Fatal(err)
		}
		return map[string]func() error{
			"Session.ChunkRef":     func() error { _, err := r.ChunkRef(ctx, "/a", at); return err },
			"Session.GetChunk":     func() error { _, _, err := r.GetChunk(ctx, "/a", at); return err },
			"Store.Get":            func() error { _, err := r.Store().Get(ctx, "a/c/0"); return err },
			"Store.Exists":         func() error { _, err := r.Store().Exists(ctx, "a/c/0"); return err },
			"ArrayHandle.GetChunk": func() error { _, _, err := rh.GetChunk(ctx, at); return err },
			"Session.SetChunk":     func() error { return w.SetChunk(ctx, "/a", at, data) },
			"Session.DeleteChunk":  func() error { return w.DeleteChunk(ctx, "/a", at) },
			"Session.SetVirtualRef": func() error {
				return w.SetVirtualRef(ctx, "/a", at, icechunk.VirtualRef{Location: "s3://b/k", Length: 4})
			},
			"Store.Set":               func() error { return w.Store().Set(ctx, "a/c/0", data) },
			"Store.SetIfNotExists":    func() error { return w.Store().SetIfNotExists(ctx, "a/c/0", data) },
			"ArrayHandle.SetChunk":    func() error { return wh.SetChunk(ctx, at, data, doc) },
			"ArrayHandle.DeleteChunk": func() error { return wh.DeleteChunk(ctx, at, doc) },
		}
	}
	one, many := splitArrayRepo(t, 1, nil), splitArrayRepo(t, 500, nil)
	ofOne, ofMany := ops(t, one), ops(t, many)
	for name := range ofOne {
		count := func(op func() error) float64 {
			return testing.AllocsPerRun(20, func() {
				if err := op(); err != nil {
					t.Errorf("%s: %v", name, err)
				}
			})
		}
		if a, b := count(ofOne[name]), count(ofMany[name]); b > a+10 {
			t.Errorf("%s makes %.0f allocations in an array of one manifest, and %.0f in one of 500", name, a, b)
		}
	}

	// A handle keeps its node itself, so it needs no cache for that.
	h, err := func() (*icechunk.ArrayHandle, error) {
		s, err := splitArrayRepo(t, 500, &icechunk.Options{CacheBytes: -1}).WritableSession(ctx, "main")
		if err != nil {
			return nil, err
		}
		return s.ArrayHandle("/a")
	}()
	if err != nil {
		t.Fatal(err)
	}
	if a := testing.AllocsPerRun(20, func() { err = h.SetChunk(ctx, at, data, nil) }); a > 100 || err != nil {
		t.Errorf("ArrayHandle.SetChunk without a cache makes %.0f allocations, %v", a, err)
	}
}

// Sessions of a repository share the nodes of its snapshots. What one of them
// changes, none of the others sees before it is committed, and the session
// itself sees it at once.
func TestChunkAccessAfterChanges(t *testing.T) {
	ctx := context.Background()
	shape := func(n uint64) []byte { return int32Array([]uint64{n}, []uint64{1}) }
	type access struct {
		get    func(i uint32) ([]byte, error) // nil if there is no such chunk
		set    func(i uint32, v int32) error
		remove func(i uint32) error
	}
	through := map[string]func(*testing.T, *icechunk.Session) access{
		"Session": func(_ *testing.T, s *icechunk.Session) access {
			return access{
				func(i uint32) ([]byte, error) { data, _, err := s.GetChunk(ctx, "/a", []uint32{i}); return data, err },
				func(i uint32, v int32) error { return s.SetChunk(ctx, "/a", []uint32{i}, int32Bytes(v)) },
				func(i uint32) error { return s.DeleteChunk(ctx, "/a", []uint32{i}) },
			}
		},
		"Store": func(_ *testing.T, s *icechunk.Session) access {
			key := func(i uint32) string { return fmt.Sprintf("a/c/%d", i) }
			return access{
				func(i uint32) ([]byte, error) {
					data, err := s.Store().Get(ctx, key(i))
					if errors.Is(err, icechunk.ErrKeyNotFound) {
						return nil, nil
					}
					return data, err
				},
				func(i uint32, v int32) error { return s.Store().Set(ctx, key(i), int32Bytes(v)) },
				func(i uint32) error { return s.Store().Delete(ctx, key(i)) },
			}
		},
		"ArrayHandle": func(t *testing.T, s *icechunk.Session) access {
			h, err := s.ArrayHandle("/a")
			if err != nil {
				t.Fatal(err)
			}
			return access{
				func(i uint32) ([]byte, error) { data, _, err := h.GetChunk(ctx, []uint32{i}); return data, err },
				func(i uint32, v int32) error { return h.SetChunk(ctx, []uint32{i}, int32Bytes(v), nil) },
				func(i uint32) error { return h.DeleteChunk(ctx, []uint32{i}, nil) },
			}
		},
	}
	for name, open := range through {
		t.Run(name, func(t *testing.T) {
			repo := splitArrayRepo(t, 3, nil) // holds 0, 1 and 2
			sessions := map[string]access{}
			for _, reader := range []string{"another reader", "another writer"} {
				s, err := repo.ReadonlySession(ctx, icechunk.AtBranch("main"))
				if reader == "another writer" {
					s, err = repo.WritableSession(ctx, "main")
				}
				if err != nil {
					t.Fatal(err)
				}
				sessions[reader] = open(t, s)
			}
			s, err := repo.WritableSession(ctx, "main")
			if err != nil {
				t.Fatal(err)
			}
			a := open(t, s)
			sees := func(when, who string, a access, want ...int32) {
				t.Helper()
				for i, v := range want {
					data, err := a.get(uint32(i))
					if err != nil || v < 0 && data != nil || v >= 0 && !bytes.Equal(data, int32Bytes(v)) {
						t.Errorf("%s, %s has chunk %d as %v, %v, want %d", when, who, i, data, err, v)
					}
				}
			}
			othersSee := func(when string) {
				t.Helper()
				for who, other := range sessions {
					sees(when, who, other, 0, 1, 2, -1)
				}
			}
			refused := func(when string, err, want error) {
				t.Helper()
				if !errors.Is(err, want) {
					t.Errorf("%s: %v, want %v", when, err, want)
				}
			}
			sees("at first", "the session", a, 0, 1, 2, -1)
			refused("a write outside the grid", a.set(3, 13), icechunk.ErrInvalidChunkCoords)

			// A larger grid, then a smaller one.
			if err := s.SetMetadata(ctx, "/a", shape(4)); err != nil {
				t.Fatal(err)
			}
			if err := errors.Join(a.set(3, 13), a.remove(0)); err != nil {
				t.Errorf("writes to the larger array: %v", err)
			}
			sees("after growing", "the session", a, -1, 1, 2, 13)
			othersSee("after growing")
			if err := s.SetMetadata(ctx, "/a", shape(2)); err != nil {
				t.Fatal(err)
			}
			refused("a write outside the smaller grid", a.set(2, 12), icechunk.ErrInvalidChunkCoords)
			refused("a delete outside the smaller grid", a.remove(2), icechunk.ErrInvalidChunkCoords)
			othersSee("after shrinking")

			// Commits: the session reads on, and a new one goes on from there.
			if err := a.set(1, 11); err != nil {
				t.Fatal(err)
			}
			if _, err := s.Commit(ctx, "two chunks", nil); err != nil {
				t.Fatal(err)
			}
			sees("after the commit", "the session", a, -1, 11)
			refused("a write after the commit", a.set(1, 1), icechunk.ErrReadOnlySession)
			othersSee("after the commit")
			if s, err = repo.WritableSession(ctx, "main"); err != nil {
				t.Fatal(err)
			}
			a = open(t, s)
			sees("in the next session", "it", a, -1, 11)
			if err := a.set(0, 10); err != nil {
				t.Fatal(err)
			}

			// Deleted, and created again.
			if err := s.DeleteNode(ctx, "/a"); err != nil {
				t.Fatal(err)
			}
			refused("a write to the deleted array", a.set(0, 1), icechunk.ErrNodeNotFound)
			if err := s.SetMetadata(ctx, "/a", shape(2)); err != nil {
				t.Fatal(err)
			}
			if name == "ArrayHandle" {
				refused("a write to the replaced array", a.set(0, 1), icechunk.ErrNodeNotFound)
				a = open(t, s)
			}
			sees("after creating it again", "the session", a, -1, -1)
			if err := a.set(1, 21); err != nil {
				t.Fatal(err)
			}
			if _, err := s.Commit(ctx, "a new array", nil); err != nil {
				t.Fatal(err)
			}
			sees("after the second commit", "the session", a, -1, 21)
			othersSee("after the second commit")
		})
	}
}

// Session.Node and ArrayHandle.Node return a node of the caller's own, whether
// it is stored, changed or new in the session.
func TestNodeIsTheCallers(t *testing.T) {
	ctx := context.Background()
	for _, state := range []string{"stored", "changed", "new"} {
		_, s := handleRepo(t, state != "new")
		doc := int32Array([]uint64{4}, []uint64{2})
		if state == "changed" {
			doc = int32Array([]uint64{6}, []uint64{2})
			if err := s.SetMetadata(ctx, "/a", doc); err != nil {
				t.Fatal(err)
			}
		}
		h, err := s.ArrayHandle("/a")
		if err != nil {
			t.Fatal(err)
		}
		for name, node := range map[string]func() (*icechunk.Node, error){
			"Session.Node": func() (*icechunk.Node, error) { return s.Node("/a") }, "ArrayHandle.Node": h.Node,
		} {
			n, err := node()
			if err != nil {
				t.Fatal(err)
			}
			n.Array.Shape, n.Array.Manifests, n.Array.DimensionNames = nil, nil, nil
			*n = icechunk.Node{Array: n.Array}
			if err := s.SetChunk(ctx, "/a", []uint32{1}, int32Bytes(7, 8)); err != nil {
				t.Errorf("%s array, SetChunk after a caller changed the result of %s: %v", state, name, err)
			}
			if err := h.SetChunk(ctx, []uint32{1}, int32Bytes(7, 8), doc); err != nil {
				t.Errorf("%s array, ArrayHandle.SetChunk after a caller changed the result of %s: %v", state, name, err)
			}
			if data, ok, err := h.GetChunk(ctx, []uint32{0}); err != nil || ok != (state != "new") {
				t.Errorf("%s array, chunk 0 after a caller changed the result of %s: %v, %v", state, name, data, err)
			}
		}
	}
}

// A manifest that is larger than the cache is read once for a series of
// chunks. It was read again for each (#136).
func TestLargeManifestIsReadOnce(t *testing.T) {
	ctx := context.Background()
	mem := storage.NewMemory(nil)
	repo, err := icechunk.Create(ctx, mem, nil)
	if err != nil {
		t.Fatal(err)
	}
	const chunks = 1000 // in a manifest of about 40 kB
	_, err = repo.Transaction(ctx, "main", "chunks", func(s *icechunk.Session) error {
		if err := s.SetMetadata(ctx, "/a", int32Array([]uint64{chunks}, []uint64{1})); err != nil {
			return err
		}
		h, err := s.ArrayHandle("/a")
		for i := 0; i < chunks && err == nil; i++ {
			err = h.SetChunk(ctx, []uint32{uint32(i)}, int32Bytes(int32(i)), nil)
		}
		return err
	}, nil)
	if err != nil {
		t.Fatal(err)
	}
	for _, c := range []struct {
		cache int64
		want  int
	}{{10_000, 1}, {-1, 20}} {
		st := &countingStorage{Storage: mem}
		repo, err := icechunk.Open(ctx, st, &icechunk.Options{CacheBytes: c.cache})
		if err != nil {
			t.Fatal(err)
		}
		for i := range uint32(20) {
			// Each request to a server opens a session.
			s, err := repo.ReadonlySession(ctx, icechunk.AtBranch("main"))
			if err != nil {
				t.Fatal(err)
			}
			if data, ok, err := s.GetChunk(ctx, "/a", []uint32{i}); err != nil || !ok || !bytes.Equal(data, int32Bytes(int32(i))) {
				t.Errorf("chunk %d: %v, %v, %v", i, data, ok, err)
			}
		}
		if st.manifests != c.want {
			t.Errorf("CacheBytes %d: %d reads of the manifest for 20 chunks, want %d", c.cache, st.manifests, c.want)
		}
	}
}

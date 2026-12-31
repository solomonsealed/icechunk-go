package icechunk_test

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"math"
	"sync"
	"testing"

	icechunk "github.com/solomonsealed/icechunk-go"
	"github.com/solomonsealed/icechunk-go/storage"
)

// TestArrayHandleChunks: a handle reads and writes encoded chunks, whole
// and in part, inline and stored apart.
func TestArrayHandleChunks(t *testing.T) {
	ctx := context.Background()
	_, s := handleRepo(t, true) // /a holds [1 2 3 4] in chunks of two
	h, err := s.ArrayHandle("a")
	if err != nil {
		t.Fatal(err)
	}
	if h.Path() != "/a" || h.Session() != s {
		t.Errorf("handle on %q of %p, want /a of %p", h.Path(), h.Session(), s)
	}
	for _, c := range []struct {
		offset, length int64
		want           []byte
	}{
		{0, -1, int32Bytes(3, 4)},
		{4, -1, int32Bytes(4)},
		{0, 4, int32Bytes(3)},
		{-4, 0, int32Bytes(4)}, // a suffix, whatever the length
		{-4, 99, int32Bytes(4)},
	} {
		data, ok, err := h.GetChunkRange(ctx, []uint32{1}, c.offset, c.length)
		if err != nil || !ok || !bytes.Equal(data, c.want) {
			t.Errorf("GetChunkRange(%d, %d): %v, %v, %v; want %v", c.offset, c.length, data, ok, err, c.want)
		}
		if data, ok, err = s.GetChunkRange(ctx, "a", []uint32{1}, c.offset, c.length); err != nil || !ok || !bytes.Equal(data, c.want) {
			t.Errorf("GetChunkRange(%d, %d) of the session: %v, %v, %v; want %v", c.offset, c.length, data, ok, err, c.want)
		}
		if data, err = s.Store().GetRange(ctx, "a/c/1", c.offset, c.length); err != nil || !bytes.Equal(data, c.want) {
			t.Errorf("GetRange(%d, %d): %v, %v; want %v", c.offset, c.length, data, err, c.want)
		}
	}
	for _, offset := range []int64{-9, math.MinInt64} {
		_, _, err := h.GetChunkRange(ctx, []uint32{1}, offset, 0)
		if re, ok := errors.AsType[*icechunk.RangeError](err); !ok || re.Size != 8 {
			t.Errorf("a suffix of %d bytes, longer than the chunk: %v", -offset, err)
		}
	}
	if data, err := s.Store().GetRange(ctx, "a/zarr.json", -1, -1); err != nil || string(data) != "}" {
		t.Errorf("the end of a zarr.json: %q, %v", data, err)
	}

	if err := h.SetChunk(ctx, []uint32{0}, int32Bytes(7, 8), nil); err != nil {
		t.Fatal(err)
	}
	if err := h.DeleteChunk(ctx, []uint32{1}, nil); err != nil {
		t.Fatal(err)
	}
	if data, ok, err := h.GetChunk(ctx, []uint32{0}); err != nil || !ok || !bytes.Equal(data, int32Bytes(7, 8)) {
		t.Errorf("chunk 0: %v, %v, %v", data, ok, err)
	}
	if data, ok, err := s.GetChunk(ctx, "/a", []uint32{1}); err != nil || ok {
		t.Errorf("deleted chunk 1: %v, %v, %v", data, ok, err)
	}
	if err := h.SetChunk(ctx, []uint32{2}, int32Bytes(5, 6), nil); !errors.Is(err, icechunk.ErrInvalidChunkCoords) {
		t.Errorf("write outside the grid: %v", err)
	}
	if err := h.DeleteChunk(ctx, []uint32{2}, nil); !errors.Is(err, icechunk.ErrInvalidChunkCoords) {
		t.Errorf("delete outside the grid: %v", err)
	}

	// Chunks above the inline threshold (512 bytes) are stored apart.
	if err := s.SetMetadata(ctx, "/big", int32Array([]uint64{512}, []uint64{256})); err != nil {
		t.Fatal(err)
	}
	big, err := s.ArrayHandle("/big")
	if err != nil {
		t.Fatal(err)
	}
	vals := make([]int32, 256)
	for i := range vals {
		vals[i] = int32(i)
	}
	if err := big.SetChunk(ctx, []uint32{1}, int32Bytes(vals...), nil); err != nil {
		t.Fatal(err)
	}
	if ref, err := s.ChunkRef(ctx, "/big", []uint32{1}); err != nil || ref.Kind != icechunk.NativeChunk {
		t.Fatalf("chunk ref %+v, %v", ref, err)
	}
	if data, ok, err := big.GetChunkRange(ctx, []uint32{1}, -8, 0); err != nil || !ok || !bytes.Equal(data, int32Bytes(254, 255)) {
		t.Errorf("suffix of a stored chunk: %v, %v, %v", data, ok, err)
	}
}

// TestArrayHandleZarrJSON: a write made for a zarr.json, of chunks or of
// another zarr.json, is recorded only while the array has that zarr.json.
func TestArrayHandleZarrJSON(t *testing.T) {
	ctx := context.Background()
	_, s := handleRepo(t, true)
	h, err := s.ArrayHandle("/a")
	if err != nil {
		t.Fatal(err)
	}
	n, err := h.Node()
	if err != nil {
		t.Fatal(err)
	}
	doc := n.ZarrMetadata
	if err := h.SetChunk(ctx, []uint32{0}, int32Bytes(7, 8), doc); err != nil {
		t.Fatal(err)
	}
	other := bytes.Replace(doc, []byte(`"attributes":{}`), []byte(`"attributes":{"k":1}`), 1)
	if err := s.SetMetadata(ctx, "/a", other); err != nil {
		t.Fatal(err)
	}
	if n, err := h.Node(); err != nil || !bytes.Equal(n.ZarrMetadata, other) {
		t.Fatalf("Node after SetMetadata: %v", err)
	}
	if err := h.SetChunk(ctx, []uint32{0}, int32Bytes(9, 9), doc); !errors.Is(err, icechunk.ErrMetadataChanged) {
		t.Errorf("write for the old zarr.json: %v", err)
	}
	if err := h.DeleteChunk(ctx, []uint32{0}, doc); !errors.Is(err, icechunk.ErrMetadataChanged) {
		t.Errorf("delete for the old zarr.json: %v", err)
	}
	if data, _, err := h.GetChunk(ctx, []uint32{0}); err != nil || !bytes.Equal(data, int32Bytes(7, 8)) {
		t.Errorf("chunk 0 after the refused writes: %v, %v", data, err)
	}
	if err := h.SetChunk(ctx, []uint32{0}, int32Bytes(5, 6), other); err != nil {
		t.Errorf("write for the new zarr.json: %v", err)
	}

	third := bytes.Replace(doc, []byte(`"attributes":{}`), []byte(`"attributes":{"k":2}`), 1)
	if err := h.SetMetadata(ctx, third, doc); !errors.Is(err, icechunk.ErrMetadataChanged) {
		t.Errorf("zarr.json made from the old zarr.json: %v", err)
	}
	if n, err := h.Node(); err != nil || !bytes.Equal(n.ZarrMetadata, other) {
		t.Errorf("zarr.json after the refused write: %s, %v", n.ZarrMetadata, err)
	}
	if err := h.SetMetadata(ctx, third, other); err != nil {
		t.Errorf("zarr.json made from the new zarr.json: %v", err)
	}
	if n, err := h.Node(); err != nil || !bytes.Equal(n.ZarrMetadata, third) {
		t.Errorf("zarr.json after the write: %s, %v", n.ZarrMetadata, err)
	}
	if err := h.SetMetadata(ctx, doc, nil); err != nil {
		t.Errorf("zarr.json made from any zarr.json: %v", err)
	}
	if n, err := h.Node(); err != nil || !bytes.Equal(n.ZarrMetadata, doc) {
		t.Errorf("zarr.json after the unchecked write: %s, %v", n.ZarrMetadata, err)
	}
}

// TestArrayHandleLifetime: a handle follows its array across commits, and
// fails once the array is deleted or replaced.
func TestArrayHandleLifetime(t *testing.T) {
	ctx := context.Background()
	repo, s := handleRepo(t, false)
	if err := s.CreateGroup(ctx, "/g", nil); err != nil {
		t.Fatal(err)
	}
	if _, err := s.ArrayHandle("/g"); !errors.Is(err, icechunk.ErrNotAnArray) {
		t.Errorf("handle on a group: %v", err)
	}
	if _, err := s.ArrayHandle("/missing"); !errors.Is(err, icechunk.ErrNodeNotFound) {
		t.Errorf("handle on a missing node: %v", err)
	}
	h, err := s.ArrayHandle("/a")
	if err != nil {
		t.Fatal(err)
	}
	if err := h.SetChunk(ctx, []uint32{0}, int32Bytes(7, 8), nil); err != nil {
		t.Fatal(err)
	}
	if _, err := s.Commit(ctx, "write", nil); err != nil {
		t.Fatal(err)
	}
	if data, ok, err := h.GetChunk(ctx, []uint32{0}); err != nil || !ok || !bytes.Equal(data, int32Bytes(7, 8)) {
		t.Errorf("chunk 0 after the commit: %v, %v, %v", data, ok, err)
	}
	if err := h.SetChunk(ctx, []uint32{0}, int32Bytes(9, 9), nil); !errors.Is(err, icechunk.ErrReadOnlySession) {
		t.Errorf("write after the commit: %v", err)
	}
	if err := h.DeleteChunk(ctx, []uint32{0}, nil); !errors.Is(err, icechunk.ErrReadOnlySession) {
		t.Errorf("delete after the commit: %v", err)
	}
	if err := h.SetMetadata(ctx, int32Array([]uint64{6}, []uint64{2}), nil); !errors.Is(err, icechunk.ErrReadOnlySession) {
		t.Errorf("zarr.json after the commit: %v", err)
	}

	s, err = repo.WritableSession(ctx, "main")
	if err != nil {
		t.Fatal(err)
	}
	h, err = s.ArrayHandle("/a")
	if err != nil {
		t.Fatal(err)
	}
	if err := s.DeleteNode(ctx, "/a"); err != nil {
		t.Fatal(err)
	}
	if _, err := h.Node(); !errors.Is(err, icechunk.ErrNodeNotFound) {
		t.Errorf("Node after delete: %v", err)
	}
	if err := h.SetMetadata(ctx, int32Array([]uint64{6}, []uint64{2}), nil); !errors.Is(err, icechunk.ErrNodeNotFound) {
		t.Errorf("zarr.json after delete: %v", err)
	}
	if _, err := s.Node("/a"); !errors.Is(err, icechunk.ErrNodeNotFound) {
		t.Errorf("zarr.json after delete recreated the array: %v", err)
	}
	if err := s.SetMetadata(ctx, "/a", int32Array([]uint64{4}, []uint64{2})); err != nil {
		t.Fatal(err)
	}
	if _, err := h.Node(); !errors.Is(err, icechunk.ErrNodeNotFound) {
		t.Errorf("Node after replace: %v", err)
	}
	if _, _, err := h.GetChunk(ctx, []uint32{0}); !errors.Is(err, icechunk.ErrNodeNotFound) {
		t.Errorf("read after replace: %v", err)
	}
	if err := h.SetChunk(ctx, []uint32{0}, int32Bytes(9, 9), nil); !errors.Is(err, icechunk.ErrNodeNotFound) {
		t.Errorf("write after replace: %v", err)
	}
	if err := h.DeleteChunk(ctx, []uint32{0}, nil); !errors.Is(err, icechunk.ErrNodeNotFound) {
		t.Errorf("delete after replace: %v", err)
	}
	if err := h.SetMetadata(ctx, int32Array([]uint64{6}, []uint64{2}), nil); !errors.Is(err, icechunk.ErrNodeNotFound) {
		t.Errorf("zarr.json after replace: %v", err)
	}
	if n, err := s.Node("/a"); err != nil || !bytes.Equal(n.ZarrMetadata, int32Array([]uint64{4}, []uint64{2})) {
		t.Errorf("the replacement's zarr.json: %v", err)
	}
	if _, ok, err := s.GetChunk(ctx, "/a", []uint32{0}); err != nil || ok {
		t.Errorf("the replacement holds chunk 0: %v, %v", ok, err)
	}
}

// TestCreateNode: nodes are created with their missing parents, never over
// a node, nor inside an array.
func TestCreateNode(t *testing.T) {
	ctx := context.Background()
	repo, err := icechunk.Create(ctx, storage.NewMemory(nil), nil)
	if err != nil {
		t.Fatal(err)
	}
	s, err := repo.WritableSession(ctx, "main")
	if err != nil {
		t.Fatal(err)
	}
	if err := s.CreateNode(ctx, "g/h/a", int32Array([]uint64{4}, []uint64{2})); err != nil {
		t.Fatal(err)
	}
	for _, p := range []string{"/g", "/g/h"} {
		if n, err := s.Node(p); err != nil || n.Type != icechunk.GroupNode {
			t.Errorf("parent %s: %v", p, err)
		}
	}
	if n, err := s.Node("/g/h/a"); err != nil || n.Type != icechunk.ArrayNode {
		t.Errorf("/g/h/a: %v", err)
	}
	if err := s.CreateNode(ctx, "/g/h/a", int32Array([]uint64{4}, []uint64{2})); !errors.Is(err, icechunk.ErrAlreadyExists) {
		t.Errorf("create over an array: %v", err)
	}
	group := []byte(`{"zarr_format":3,"node_type":"group","attributes":{}}`)
	if err := s.CreateNode(ctx, "/g/h", group); !errors.Is(err, icechunk.ErrAlreadyExists) {
		t.Errorf("create over a group: %v", err)
	}
	if err := s.CreateNode(ctx, "/g/h/a/b", group); !errors.Is(err, icechunk.ErrAlreadyExists) {
		t.Errorf("create inside an array: %v", err)
	}
	if err := s.CreateNode(ctx, "/x/y", []byte(`{"zarr_format":3,"node_type":"other"}`)); !errors.Is(err, icechunk.ErrInvalidMetadata) {
		t.Errorf("create from an invalid zarr.json: %v", err)
	}
	if _, err := s.Node("/x"); !errors.Is(err, icechunk.ErrNodeNotFound) {
		t.Errorf("an invalid zarr.json created its parent: %v", err)
	}
	ro, err := repo.ReadonlySession(ctx, icechunk.AtBranch("main"))
	if err != nil {
		t.Fatal(err)
	}
	if err := ro.CreateNode(ctx, "/z", group); !errors.Is(err, icechunk.ErrReadOnlySession) {
		t.Errorf("create in a read-only session: %v", err)
	}
}

// TestCreateNodeKeepsConcurrentParents: a parent group created while a
// node is created below it is kept, not replaced with an empty group, as
// zarr-python keeps it (it creates parents with set_if_not_exists).
func TestCreateNodeKeepsConcurrentParents(t *testing.T) {
	ctx := context.Background()
	repo, err := icechunk.Create(ctx, storage.NewMemory(nil), nil)
	if err != nil {
		t.Fatal(err)
	}
	s, err := repo.WritableSession(ctx, "main")
	if err != nil {
		t.Fatal(err)
	}
	// Each run creates /pK/x and /pK at the same time, for 8 values of K:
	// the creates wait for each other's locks, which leaves time between
	// finding a parent missing and creating it.
	const runs, pairs = 1000, 8
	lost := 0
	for range runs {
		var wg sync.WaitGroup
		var children, parents [pairs]error
		start := make(chan struct{})
		for k := range pairs {
			wg.Go(func() {
				<-start
				children[k] = s.CreateGroup(ctx, fmt.Sprintf("/p%d/x", k), nil)
			})
			wg.Go(func() {
				<-start
				parents[k] = s.CreateGroup(ctx, fmt.Sprintf("/p%d", k), map[string]any{"title": "kept"})
			})
		}
		close(start)
		wg.Wait()
		for k := range pairs {
			p := fmt.Sprintf("/p%d", k)
			if children[k] != nil {
				t.Fatalf("create %s/x: %v", p, children[k])
			}
			// Creating /pK may find it created already, as a parent.
			if err := parents[k]; err != nil && !errors.Is(err, icechunk.ErrAlreadyExists) {
				t.Fatalf("create %s: %v", p, err)
			}
			attrs, err := s.Attributes(p)
			if err != nil {
				t.Fatal(err)
			}
			if parents[k] == nil && attrs["title"] != "kept" {
				lost++
			}
			if n, err := s.Node(p + "/x"); err != nil || n.Type != icechunk.GroupNode {
				t.Fatalf("%s/x: %v", p, err)
			}
			if err := s.DeleteNode(ctx, p); err != nil {
				t.Fatal(err)
			}
		}
	}
	if lost > 0 {
		t.Errorf("%d of %d groups were created and lost their attributes", lost, runs*pairs)
	}
}

// TestRepositoryOptions: a repository returns the options it was created
// or opened with.
func TestRepositoryOptions(t *testing.T) {
	ctx := context.Background()
	st := storage.NewMemory(nil)
	repo, err := icechunk.Create(ctx, st, &icechunk.Options{Concurrency: 3})
	if err != nil {
		t.Fatal(err)
	}
	if got := repo.Options().Concurrency; got != 3 {
		t.Errorf("created with Concurrency 3: %d", got)
	}
	if repo, err = icechunk.Open(ctx, st, &icechunk.Options{Concurrency: 5}); err != nil {
		t.Fatal(err)
	}
	if got := repo.Options().Concurrency; got != 5 {
		t.Errorf("opened with Concurrency 5: %d", got)
	}
}

// TestAttributesInvalid: attributes that are not a JSON object are
// refused with ErrInvalidMetadata.
func TestAttributesInvalid(t *testing.T) {
	ctx := context.Background()
	_, s := handleRepo(t, false)
	if err := s.SetMetadata(ctx, "/g", []byte(`{"zarr_format":3,"node_type":"group","attributes":"x"}`)); err != nil {
		t.Fatal(err)
	}
	if attrs, err := s.Attributes("/g"); !errors.Is(err, icechunk.ErrInvalidMetadata) {
		t.Errorf("attributes %v, %v", attrs, err)
	}
}

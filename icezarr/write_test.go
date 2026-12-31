package icezarr_test

import (
	"context"
	"errors"
	"slices"
	"strings"
	"testing"

	icechunk "github.com/solomonsealed/icechunk-go"
	"github.com/solomonsealed/icechunk-go/icezarr"
	"github.com/solomonsealed/icechunk-go/storage"
	zarr "github.com/solomonsealed/zarr-go"
)

func newRepo(t *testing.T) (*icechunk.Repository, *icechunk.Session) {
	t.Helper()
	ctx := context.Background()
	repo, err := icechunk.Create(ctx, storage.NewMemory(nil), nil)
	if err != nil {
		t.Fatal(err)
	}
	w, err := repo.WritableSession(ctx, "main")
	if err != nil {
		t.Fatal(err)
	}
	return repo, w
}

// changingStorage calls change once, before it reads a manifest.
type changingStorage struct {
	*storage.Memory
	change func()
}

func (c *changingStorage) Get(ctx context.Context, key string, opts *storage.GetOptions) ([]byte, error) {
	if change := c.change; change != nil && strings.HasPrefix(key, "manifests/") {
		c.change = nil
		change()
	}
	return c.Memory.Get(ctx, key, opts)
}

func int32s(t *testing.T, shape []uint64, values ...int32) *zarr.NDArray {
	t.Helper()
	nd, err := zarr.FromSlice(shape, values)
	if err != nil {
		t.Fatal(err)
	}
	return nd
}

func values(t *testing.T, a *zarr.Array) []int32 {
	t.Helper()
	nd, err := a.ReadAll(context.Background())
	if err != nil {
		t.Fatal(err)
	}
	v, err := zarr.Convert[int32](nd)
	if err != nil {
		t.Fatal(err)
	}
	return v
}

func commit(t *testing.T, s *icechunk.Session) {
	t.Helper()
	if _, err := s.Commit(context.Background(), "test", nil); err != nil {
		t.Fatal(err)
	}
}

func readonly(t *testing.T, repo *icechunk.Repository) *icechunk.Session {
	t.Helper()
	s, err := repo.ReadonlySession(context.Background(), icechunk.AtBranch("main"))
	if err != nil {
		t.Fatal(err)
	}
	return s
}

var spec = zarr.ArraySpec{DataType: "int32", FillValue: int32(-1)}

// A daily writer's workflow through zarr-go: a group, an array appended to
// day by day, attributes. Committed, it reads the same through
// OpenArray, and the handle reads the commit but no longer writes.
func TestAppendAndAttributes(t *testing.T) {
	ctx := context.Background()
	repo, w := newRepo(t)
	store := icezarr.NewStore(w)
	g, err := zarr.CreateGroup(ctx, store, "weather", zarr.GroupSpec{Attributes: map[string]any{"title": "daily"}}, nil)
	if err != nil {
		t.Fatal(err)
	}
	sp := spec
	sp.Shape, sp.ChunkShape, sp.DimensionNames = []uint64{0, 3}, []uint64{2, 3}, []string{"time", "station"}
	temp, err := g.CreateArray(ctx, "temperature", sp, nil)
	if err != nil {
		t.Fatal(err)
	}
	for day := range int32(3) {
		if err := temp.Append(ctx, int32s(t, []uint64{1, 3}, day*10+1, day*10+2, day*10+3), 0); err != nil {
			t.Fatal(err)
		}
	}
	if err := temp.SetAttributes(ctx, map[string]any{"units": "degC"}); err != nil {
		t.Fatal(err)
	}
	// Listing inside chunk keys, which a node-based listing cannot do.
	keys, err := store.List(ctx, "weather/temperature/c/")
	if err != nil || !slices.Equal(keys, []string{"weather/temperature/c/0/0", "weather/temperature/c/1/0"}) {
		t.Errorf("chunk keys %q, %v", keys, err)
	}
	commit(t, w)

	want := []int32{1, 2, 3, 11, 12, 13, 21, 22, 23}
	r := readonly(t, repo)
	arr, err := icezarr.OpenArray(ctx, r, "/weather/temperature", nil)
	if err != nil {
		t.Fatal(err)
	}
	if got := values(t, arr); !slices.Equal(got, want) || !slices.Equal(arr.Shape(), []uint64{3, 3}) {
		t.Errorf("OpenArray reads %v %v, want %v", arr.Shape(), got, want)
	}
	if attrs, err := r.Attributes("/weather/temperature"); err != nil || attrs["units"] != "degC" {
		t.Errorf("attributes %v, %v", attrs, err)
	}
	if attrs, err := r.Attributes("/weather"); err != nil || attrs["title"] != "daily" {
		t.Errorf("group attributes %v, %v", attrs, err)
	}
	if got := values(t, temp); !slices.Equal(got, want) {
		t.Errorf("the handle reads %v after the commit, want %v", got, want)
	}
	err = temp.Append(ctx, int32s(t, []uint64{1, 3}, 7, 8, 9), 0)
	if !errors.Is(err, zarr.ErrReadOnly) || !errors.Is(err, icechunk.ErrReadOnlySession) {
		t.Errorf("appending after the commit: %v", err)
	}
}

// Two sessions appending a day at once pick the same offset. The second
// commit conflicts, even with rebasing, and appending again from the
// latest snapshot gives both days.
func TestConcurrentAppends(t *testing.T) {
	ctx := context.Background()
	repo, w := newRepo(t)
	sp := spec
	sp.Shape, sp.ChunkShape = []uint64{0, 2}, []uint64{1, 2}
	if _, err := zarr.CreateArray(ctx, icezarr.NewStore(w), "a", sp, nil); err != nil {
		t.Fatal(err)
	}
	commit(t, w)
	appendDay := func(s *icechunk.Session, v int32) {
		t.Helper()
		a, err := zarr.OpenArray(ctx, icezarr.NewStore(s), "a", nil)
		if err != nil {
			t.Fatal(err)
		}
		if err := a.Append(ctx, int32s(t, []uint64{1, 2}, v, v), 0); err != nil {
			t.Fatal(err)
		}
	}
	var sessions [2]*icechunk.Session
	for i := range sessions {
		s, err := repo.WritableSession(ctx, "main")
		if err != nil {
			t.Fatal(err)
		}
		appendDay(s, int32(i+1))
		sessions[i] = s
	}
	commit(t, sessions[0])
	_, err := sessions[1].Commit(ctx, "second", &icechunk.CommitOptions{Rebase: true})
	if !errors.Is(err, icechunk.ErrConflict) {
		t.Fatalf("second commit: %v, want a conflict", err)
	}
	s, err := repo.WritableSession(ctx, "main")
	if err != nil {
		t.Fatal(err)
	}
	appendDay(s, 2)
	commit(t, s)
	a, err := zarr.OpenArray(ctx, icezarr.NewStore(readonly(t, repo)), "a", nil)
	if err != nil {
		t.Fatal(err)
	}
	if got := values(t, a); !slices.Equal(got, []int32{1, 1, 2, 2}) {
		t.Errorf("after appending again: %v", got)
	}
}

// The last bytes of a key are those of one value, also if it gets a longer
// one during the read, from a write or from a commit that rebases (#153).
func TestSuffixWhileChunkChanges(t *testing.T) {
	ctx := context.Background()
	st := &changingStorage{Memory: storage.NewMemory(nil)}
	repo, err := icechunk.Create(ctx, st, nil)
	if err != nil {
		t.Fatal(err)
	}
	w, err := repo.WritableSession(ctx, "main")
	if err != nil {
		t.Fatal(err)
	}
	sp := spec
	sp.Shape = []uint64{4}
	if _, err := zarr.CreateArray(ctx, icezarr.NewStore(w), "a", sp, nil); err != nil {
		t.Fatal(err)
	}
	if err := icezarr.NewStore(w).Set(ctx, "a/c/0", []byte("short, end")); err != nil {
		t.Fatal(err)
	}
	commit(t, w)
	if repo, err = icechunk.Open(ctx, st, nil); err != nil { // with no manifest in its cache
		t.Fatal(err)
	}
	if w, err = repo.WritableSession(ctx, "main"); err != nil {
		t.Fatal(err)
	}
	s := icezarr.NewStore(w)
	st.change = func() {
		if err := s.Set(ctx, "a/c/0", []byte("a longer value, END")); err != nil {
			t.Error(err)
		}
	}
	for _, want := range []string{"end", "END"} {
		if got, ok, err := s.Get(ctx, "a/c/0", zarr.ByteRange{Offset: -3}); err != nil || !ok || string(got) != want {
			t.Errorf("the last 3 bytes: %q, %v, %v; want %q", got, ok, err, want)
		}
	}
}

// Shrinking deletes the chunks wholly outside the new shape and keeps the
// one straddling it, as zarr-python does, so growing again shows the fill
// value beyond it.
func TestResize(t *testing.T) {
	ctx := context.Background()
	repo, w := newRepo(t)
	store := icezarr.NewStore(w)
	sp := spec
	sp.Shape, sp.ChunkShape = []uint64{8}, []uint64{2}
	a, err := zarr.CreateArray(ctx, store, "a", sp, nil)
	if err != nil {
		t.Fatal(err)
	}
	if err := a.Write(ctx, []uint64{0}, int32s(t, []uint64{8}, 0, 1, 2, 3, 4, 5, 6, 7)); err != nil {
		t.Fatal(err)
	}
	commit(t, w)
	w, err = repo.WritableSession(ctx, "main")
	if err != nil {
		t.Fatal(err)
	}
	if a, err = zarr.OpenArray(ctx, icezarr.NewStore(w), "a", nil); err != nil {
		t.Fatal(err)
	}
	if err := a.Resize(ctx, []uint64{3}); err != nil {
		t.Fatal(err)
	}
	if err := a.Resize(ctx, []uint64{8}); err != nil {
		t.Fatal(err)
	}
	want := []int32{0, 1, 2, 3, -1, -1, -1, -1}
	if got := values(t, a); !slices.Equal(got, want) {
		t.Errorf("after shrinking and growing: %v, want %v", got, want)
	}
	commit(t, w)
	arr, err := icezarr.OpenArray(ctx, readonly(t, repo), "/a", nil)
	if err != nil {
		t.Fatal(err)
	}
	if got := values(t, arr); !slices.Equal(got, want) {
		t.Errorf("committed: %v, want %v", got, want)
	}
}

// Creating over an existing array with Overwrite removes its chunks. A
// handle on the old array is bound to the path, as in zarr-python, and
// writes into the new one.
func TestOverwrite(t *testing.T) {
	ctx := context.Background()
	_, w := newRepo(t)
	store := icezarr.NewStore(w)
	sp := spec
	sp.Shape, sp.ChunkShape = []uint64{4}, []uint64{2}
	a, err := zarr.CreateArray(ctx, store, "g/a", sp, nil)
	if err != nil {
		t.Fatal(err)
	}
	if err := a.Write(ctx, []uint64{0}, int32s(t, []uint64{4}, 1, 2, 3, 4)); err != nil {
		t.Fatal(err)
	}
	if _, err := zarr.CreateArray(ctx, store, "g/a", sp, nil); !errors.Is(err, zarr.ErrExists) {
		t.Errorf("creating over an array: %v", err)
	}
	old := a
	if a, err = zarr.CreateArray(ctx, store, "g/a", sp, &zarr.CreateOptions{Overwrite: true}); err != nil {
		t.Fatal(err)
	}
	if got := values(t, a); !slices.Equal(got, []int32{-1, -1, -1, -1}) {
		t.Errorf("overwritten array reads %v", got)
	}
	if keys, err := store.List(ctx, "g/"); err != nil || !slices.Equal(keys, []string{"g/a/zarr.json", "g/zarr.json"}) {
		t.Errorf("keys %q, %v", keys, err)
	}
	if err := old.Write(ctx, []uint64{0}, int32s(t, []uint64{2}, 9, 9)); err != nil {
		t.Fatal(err)
	}
	if got := values(t, a); !slices.Equal(got, []int32{9, 9, -1, -1}) {
		t.Errorf("after writing through the old handle, the new array reads %v", got)
	}
}

// Overwrite clears a path as zarr-python does on upstream's store, which
// deletes only a node that is there: nodes below a path that has none
// (written without their parents) survive a group created over it, and go
// once the path holds a node. A creation inside an array is refused, and
// the array keeps its chunks, even if the path is the array's chunk
// prefix: there zarr-python would delete the chunks before refusing.
func TestOverwriteKeepsOrphans(t *testing.T) {
	ctx := context.Background()
	_, w := newRepo(t)
	store := icezarr.NewStore(w)
	group := []byte(`{"zarr_format":3,"node_type":"group","attributes":{}}`)
	if err := store.Set(ctx, "o/child/zarr.json", group); err != nil {
		t.Fatal(err)
	}
	ow := &zarr.CreateOptions{Overwrite: true}
	if _, err := zarr.CreateGroup(ctx, store, "o", zarr.GroupSpec{}, ow); err != nil {
		t.Fatal(err)
	}
	if keys, err := store.List(ctx, "o/"); err != nil || !slices.Equal(keys, []string{"o/child/zarr.json", "o/zarr.json"}) {
		t.Errorf("after a group over a path with no node: %q, %v", keys, err)
	}
	if _, err := zarr.CreateGroup(ctx, store, "o", zarr.GroupSpec{}, ow); err != nil {
		t.Fatal(err)
	}
	if keys, err := store.List(ctx, "o/"); err != nil || !slices.Equal(keys, []string{"o/zarr.json"}) {
		t.Errorf("after a group over the group: %q, %v", keys, err)
	}

	sp := spec
	sp.Shape, sp.ChunkShape = []uint64{4}, []uint64{2}
	a, err := zarr.CreateArray(ctx, store, "a", sp, nil)
	if err != nil {
		t.Fatal(err)
	}
	if err := a.Write(ctx, []uint64{0}, int32s(t, []uint64{4}, 1, 2, 3, 4)); err != nil {
		t.Fatal(err)
	}
	for _, p := range []string{"a/inner", "a/c", "a/c/0"} {
		if _, err := zarr.CreateGroup(ctx, store, p, zarr.GroupSpec{}, ow); err == nil {
			t.Errorf("created a group at %s, inside an array", p)
		}
	}
	if got := values(t, a); !slices.Equal(got, []int32{1, 2, 3, 4}) {
		t.Errorf("the array reads %v after the refused creations", got)
	}
}

// A read-only session's store refuses writes.
func TestReadOnlySession(t *testing.T) {
	ctx := context.Background()
	repo, _ := newRepo(t)
	store := icezarr.NewStore(readonly(t, repo))
	sp := spec
	sp.Shape = []uint64{4}
	_, err := zarr.CreateArray(ctx, store, "a", sp, nil)
	if !errors.Is(err, zarr.ErrReadOnly) || !errors.Is(err, icechunk.ErrReadOnlySession) {
		t.Errorf("creating an array: %v", err)
	}
	if err := store.Delete(ctx, "zarr.json"); !errors.Is(err, zarr.ErrReadOnly) {
		t.Errorf("deleting the root: %v", err)
	}
}

// The store writes a key only where it has no value, as zarr-python's
// stores do with set_if_not_exists, and refuses to in a read-only session
// as Set does.
func TestStoreSetIfNotExists(t *testing.T) {
	ctx := context.Background()
	repo, w := newRepo(t)
	st := icezarr.NewStore(w)
	for _, title := range []string{"first", "second"} {
		doc := []byte(`{"zarr_format":3,"node_type":"group","attributes":{"title":"` + title + `"}}`)
		if err := st.SetIfNotExists(ctx, "g/zarr.json", doc); err != nil {
			t.Fatal(err)
		}
	}
	g, err := zarr.OpenGroup(ctx, st, "g", nil)
	if err != nil {
		t.Fatal(err)
	}
	if title := g.Attributes()["title"]; title != "first" {
		t.Errorf("title %v, want the first", title)
	}
	commit(t, w)
	err = icezarr.NewStore(readonly(t, repo)).SetIfNotExists(ctx, "h/zarr.json", []byte(`{"zarr_format":3,"node_type":"group"}`))
	if !errors.Is(err, zarr.ErrReadOnly) || !errors.Is(err, icechunk.ErrReadOnlySession) {
		t.Errorf("SetIfNotExists in a read-only session: %v", err)
	}
}

// Keys Icechunk cannot hold: writing them fails with ErrInvalidKey,
// reading or deleting them finds nothing. An array whose chunk keys use
// another encoding can be created, as upstream allows, but not written.
func TestKeysIcechunkCannotHold(t *testing.T) {
	ctx := context.Background()
	_, w := newRepo(t)
	store := icezarr.NewStore(w)
	if err := store.Set(ctx, "a/.zarray", []byte("{}")); !errors.Is(err, icechunk.ErrInvalidKey) {
		t.Errorf("setting a Zarr v2 key: %v", err)
	}
	for _, enc := range []zarr.ChunkKeyEncoding{{Name: "v2", Separator: "."}, {Name: "default", Separator: "."}} {
		sp := spec
		sp.Shape, sp.ChunkShape, sp.ChunkKeyEncoding = []uint64{4, 4}, []uint64{2, 2}, enc
		name := enc.Name + enc.Separator
		a, err := zarr.CreateArray(ctx, store, name, sp, nil)
		if err != nil {
			t.Fatal(err)
		}
		if got := values(t, a); !slices.Equal(got, slices.Repeat([]int32{-1}, 16)) {
			t.Errorf("%s reads %v", name, got)
		}
		err = a.Write(ctx, []uint64{0, 0}, int32s(t, []uint64{1, 1}, 5))
		if !errors.Is(err, icechunk.ErrInvalidKey) {
			t.Errorf("writing %s: %v", name, err)
		}
	}
	sp := spec
	sp.Shape, sp.ChunkShape = []uint64{4}, []uint64{2}
	if _, err := zarr.CreateArray(ctx, store, "a", sp, nil); err != nil {
		t.Fatal(err)
	}
	for _, key := range []string{"a/.zarray", "a/c/99", "a/c/0/0", "nope/c/0", "nope/zarr.json", "zarr.json/c/0", "a/0"} {
		if err := store.Delete(ctx, key); err != nil {
			t.Errorf("deleting %s: %v", key, err)
		}
	}
}

// zarr-go's typed-slice functions write and read arrays of a session,
// from OpenArray and from the store, uncommitted and committed.
func TestTypedSlices(t *testing.T) {
	ctx := context.Background()
	repo, w := newRepo(t)
	a, err := icezarr.CreateArray(ctx, w, "a", zarr.ArraySpec{
		Shape: []uint64{5, 3}, ChunkShape: []uint64{2, 2}, DataType: "float64", FillValue: -1.0,
	}, nil)
	if err != nil {
		t.Fatal(err)
	}
	// Rows 1 to 3, the last two columns: parts of four chunks.
	if err := zarr.WriteFrom(ctx, a, []uint64{1, 1}, []uint64{3, 2}, []float64{1, 2, 3, 4, 5, 6}); err != nil {
		t.Fatal(err)
	}
	want := []float64{
		-1, -1, -1,
		-1, 1, 2,
		-1, 3, 4,
		-1, 5, 6,
		-1, -1, -1,
	}
	read := func(what string, a *zarr.Array) {
		t.Helper()
		got, err := zarr.ReadSlice[float64](ctx, a, []uint64{0, 0}, []uint64{5, 3})
		if err != nil || !slices.Equal(got, want) {
			t.Errorf("%s: ReadSlice %v, %v", what, got, err)
		}
		col := make([]float64, 5) // the last column
		if err := zarr.ReadInto(ctx, a, []uint64{0, 2}, []uint64{5, 1}, col); err != nil ||
			!slices.Equal(col, []float64{want[2], want[5], want[8], want[11], want[14]}) {
			t.Errorf("%s: ReadInto %v, %v", what, col, err)
		}
	}
	read("uncommitted", a)
	b, err := zarr.OpenArray(ctx, icezarr.NewStore(w), "a", nil)
	if err != nil {
		t.Fatal(err)
	}
	read("uncommitted, through the store", b)
	// The store's arrays write as well.
	if err := zarr.WriteFrom(ctx, b, []uint64{4, 0}, []uint64{1, 3}, []float64{7, 8, 9}); err != nil {
		t.Fatal(err)
	}
	copy(want[12:], []float64{7, 8, 9})
	commit(t, w)

	r := readonly(t, repo)
	if a, err = icezarr.OpenArray(ctx, r, "a", nil); err != nil {
		t.Fatal(err)
	}
	read("committed", a)
	if _, err := zarr.ReadSlice[float32](ctx, a, []uint64{0, 0}, []uint64{1, 1}); err == nil {
		t.Error("ReadSlice of float32 from a float64 array: no error")
	}
	if err := zarr.WriteFrom(ctx, a, []uint64{0, 0}, []uint64{1, 1}, []float64{0}); !errors.Is(err, icechunk.ErrReadOnlySession) {
		t.Errorf("WriteFrom in a read-only session: %v", err)
	}
}

// zarr-go refuses new array specs that zarr-python refuses: a chunk size
// of 0 and an empty list of chunk edges create nothing. A dimension of
// length 0 takes any chunk edges, and Icechunk counts its chunks before
// the array grows into them.
func TestNewArraySpecs(t *testing.T) {
	ctx := context.Background()
	repo, w := newRepo(t)
	for _, sp := range []zarr.ArraySpec{
		{Shape: []uint64{4}, ChunkShape: []uint64{0}, DataType: "int32"},
		{Shape: []uint64{4}, ChunkShape: []uint64{2}, ChunkEdges: [][]uint64{{}}, DataType: "int32"},
	} {
		if _, err := icezarr.CreateArray(ctx, w, "a", sp, nil); err == nil {
			t.Errorf("created %+v", sp)
		}
		if _, err := zarr.CreateArray(ctx, icezarr.NewStore(w), "a", sp, nil); err == nil {
			t.Errorf("created %+v through the store", sp)
		}
		if _, err := w.Node("/a"); !errors.Is(err, icechunk.ErrNodeNotFound) {
			t.Errorf("refused %+v, but /a: %v", sp, err)
		}
	}

	a, err := zarr.CreateArray(ctx, icezarr.NewStore(w), "a", zarr.ArraySpec{
		Shape: []uint64{0}, ChunkShape: []uint64{1}, ChunkEdges: [][]uint64{{2, 3}}, DataType: "int32", FillValue: int32(-1),
	}, nil)
	if err != nil {
		t.Fatal(err)
	}
	if n, err := w.Node("/a"); err != nil || n.Array.Shape[0] != (icechunk.DimensionShape{ArrayLength: 0, NumChunks: 2}) {
		t.Fatalf("created %+v, %v", n.Array.Shape, err)
	}
	if err := a.Append(ctx, int32s(t, []uint64{4}, 1, 2, 3, 4), 0); err != nil {
		t.Fatal(err)
	}
	commit(t, w)
	r := readonly(t, repo)
	if a, err = icezarr.OpenArray(ctx, r, "a", nil); err != nil {
		t.Fatal(err)
	}
	if got := values(t, a); !slices.Equal(got, []int32{1, 2, 3, 4}) {
		t.Errorf("read back %v", got)
	}
	if n, err := r.Node("/a"); err != nil || n.Array.Shape[0] != (icechunk.DimensionShape{ArrayLength: 4, NumChunks: 2}) {
		t.Errorf("committed %+v, %v", n.Array.Shape, err)
	}
}

package icechunk_test

import (
	"context"
	"errors"
	"slices"
	"strings"
	"sync"
	"testing"

	icechunk "github.com/solomonsealed/icechunk-go"
	"github.com/solomonsealed/icechunk-go/storage"
)

// walk collects what WalkKeys yields, failing on an error or a key
// yielded twice.
func walk(t *testing.T, st *icechunk.Store, prefix string) []string {
	t.Helper()
	var keys []string
	seen := map[string]bool{}
	for k, err := range st.WalkKeys(context.Background(), prefix) {
		if err != nil {
			t.Fatalf("WalkKeys(%q): %v", prefix, err)
		}
		if seen[k] {
			t.Errorf("WalkKeys(%q) yields %q twice", prefix, k)
		}
		seen[k] = true
		keys = append(keys, k)
	}
	slices.Sort(keys)
	return keys
}

// checkWalk compares WalkKeys with every key filtered by string prefix,
// for every prefix of every key and some that match nothing.
func checkWalk(t *testing.T, st *icechunk.Store) {
	t.Helper()
	all, err := st.ListPrefix(context.Background(), "")
	if err != nil {
		t.Fatal(err)
	}
	prefixes := map[string]bool{"/": true, "nope": true, "zarr.jsonx": true}
	for _, k := range all {
		for i := range len(k) + 1 {
			prefixes[k[:i]] = true
		}
		if i := strings.LastIndex(k, "/c/"); i >= 0 {
			prefixes[k[:i]+"/c/x/"] = true
			prefixes[k[:i]+"/c/99/"] = true
			prefixes[k+"/"] = true
		}
	}
	for p := range prefixes {
		var want []string
		for _, k := range all {
			if strings.HasPrefix(k, p) {
				want = append(want, k)
			}
		}
		if got := walk(t, st, p); !slices.Equal(got, want) {
			t.Errorf("WalkKeys(%q) = %q, want %q", p, got, want)
		}
	}
}

// WalkKeys yields what ListPrefix lists, filtered by string prefix.
func TestWalkKeysMatchesPrefixFilter(t *testing.T) {
	ctx := context.Background()
	for _, tc := range []struct{ fixture, branch string }{
		{"upstream/test-repo-v2", "main"},
		{"upstream/test-repo-v2", "my-branch"},
		{"upstream/split-repo-v2", "main"},
		{"upstream/test-repo-v1", "main"},
		{"generated/features-v2", "main"},
	} {
		t.Run(tc.fixture+"@"+tc.branch, func(t *testing.T) {
			repo, err := icechunk.Open(ctx, storage.NewLocal("testdata/"+tc.fixture), nil)
			if err != nil {
				t.Skip(err)
			}
			s, err := repo.ReadonlySession(ctx, icechunk.AtBranch(tc.branch))
			if err != nil {
				t.Fatal(err)
			}
			checkWalk(t, s.Store())
		})
	}
}

// WalkKeys sees a writable session's uncommitted changes.
func TestWalkKeysSessionChanges(t *testing.T) {
	ctx := context.Background()
	repo, err := icechunk.Create(ctx, storage.NewMemory(nil), nil)
	if err != nil {
		t.Fatal(err)
	}
	s, err := repo.WritableSession(ctx, "main")
	if err != nil {
		t.Fatal(err)
	}
	for _, p := range []string{"/a", "/ab", "/g/a"} {
		if err := s.SetMetadata(ctx, p, int32Array([]uint64{40}, []uint64{4})); err != nil {
			t.Fatal(err)
		}
		for i := range uint32(10) {
			if err := s.SetChunk(ctx, p, []uint32{i}, int32Bytes(1, 2, 3, 4)); err != nil {
				t.Fatal(err)
			}
		}
	}
	if _, err := s.Commit(ctx, "arrays", nil); err != nil {
		t.Fatal(err)
	}
	if s, err = repo.WritableSession(ctx, "main"); err != nil {
		t.Fatal(err)
	}
	// Uncommitted: a deleted chunk, a new chunk, a new array and a deleted
	// array.
	if err := s.DeleteChunk(ctx, "/a", []uint32{3}); err != nil {
		t.Fatal(err)
	}
	if err := s.SetMetadata(ctx, "/a", int32Array([]uint64{48}, []uint64{4})); err != nil {
		t.Fatal(err)
	}
	if err := s.SetChunk(ctx, "/a", []uint32{11}, int32Bytes(1, 2, 3, 4)); err != nil {
		t.Fatal(err)
	}
	if err := s.SetMetadata(ctx, "/g/b", int32Array([]uint64{8}, []uint64{4})); err != nil {
		t.Fatal(err)
	}
	if err := s.SetChunk(ctx, "/g/b", []uint32{1}, int32Bytes(1, 2, 3, 4)); err != nil {
		t.Fatal(err)
	}
	if err := s.DeleteNode(ctx, "/ab"); err != nil {
		t.Fatal(err)
	}
	checkWalk(t, s.Store())
	if got := walk(t, s.Store(), "a"); slices.Contains(got, "a/c/3") || !slices.Contains(got, "a/c/11") || slices.Contains(got, "ab/zarr.json") {
		t.Errorf("WalkKeys(a) = %q", got)
	}
}

// countingStorage counts reads of manifests.
type countingStorage struct {
	storage.Storage
	mu        sync.Mutex
	manifests int
}

func (c *countingStorage) Get(ctx context.Context, key string, opts *storage.GetOptions) ([]byte, error) {
	if strings.HasPrefix(key, "manifests/") {
		c.mu.Lock()
		c.manifests++
		c.mu.Unlock()
	}
	return c.Storage.Get(ctx, key, opts)
}

// WalkKeys reads only the manifests that can hold keys with its prefix,
// and no more once the caller stops.
func TestWalkKeysReadsOnlyNeededManifests(t *testing.T) {
	ctx := context.Background()
	// manifestReads walks prefix in a fresh repository (manifests are
	// cached), stopping after limit keys when limit > 0.
	manifestReads := func(prefix string, limit int) int {
		st := &countingStorage{Storage: storage.NewLocal("testdata/upstream/split-repo-v2")}
		repo, err := icechunk.Open(ctx, st, nil)
		if err != nil {
			t.Fatal(err)
		}
		s, err := repo.ReadonlySession(ctx, icechunk.AtBranch("main"))
		if err != nil {
			t.Fatal(err)
		}
		before, n := st.manifests, 0
		for _, err := range s.Store().WalkKeys(ctx, prefix) {
			if err != nil {
				t.Fatal(err)
			}
			if n++; n == limit {
				break
			}
		}
		return st.manifests - before
	}
	all := manifestReads("group1/split/c/", 0)
	row := manifestReads("group1/split/c/1/", 0)
	first := manifestReads("group1/split/c/", 1)
	t.Logf("manifests read: %d for the array, %d for row 1, %d for its first key", all, row, first)
	if all < 2 || row < 1 || row >= all || first != 1 {
		t.Errorf("manifests read: %d for the array, %d for row 1, %d for its first key", all, row, first)
	}
	if n := manifestReads("group1/split/zarr.json", 0); n != 0 {
		t.Errorf("%d manifests read for an array's metadata", n)
	}
	if n := manifestReads("group1/small_chunks/", 0); n != 1 {
		t.Errorf("%d manifests read for another array, which has one", n)
	}
}

// WalkKeys stops with ctx's error once ctx is cancelled.
func TestWalkKeysCancelled(t *testing.T) {
	repo, err := icechunk.Open(context.Background(), storage.NewLocal("testdata/upstream/split-repo-v2"), nil)
	if err != nil {
		t.Fatal(err)
	}
	s, err := repo.ReadonlySession(context.Background(), icechunk.AtBranch("main"))
	if err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	keys := 0
	var last error
	for _, err := range s.Store().WalkKeys(ctx, "") {
		if err != nil {
			last = err
			continue
		}
		if keys++; keys == 2 {
			cancel()
		}
	}
	if keys != 2 || !errors.Is(last, context.Canceled) {
		t.Errorf("after cancelling: %d keys, error %v", keys, last)
	}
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

// Listings go on if an array that they found has gone since, as when the
// session commits onto a commit that deleted it (#153).
func TestListingsWhileArraysGo(t *testing.T) {
	ctx := context.Background()
	st := &changingStorage{Memory: storage.NewMemory(nil)}
	repo, err := icechunk.Create(ctx, st, nil)
	if err != nil {
		t.Fatal(err)
	}
	s, err := repo.WritableSession(ctx, "main")
	if err != nil {
		t.Fatal(err)
	}
	for _, p := range []string{"/a", "/b", "/c", "/d"} {
		if err := s.SetMetadata(ctx, p, int32Array([]uint64{4}, []uint64{4})); err != nil {
			t.Fatal(err)
		}
		if err := s.SetChunk(ctx, p, []uint32{0}, int32Bytes(1, 2, 3, 4)); err != nil {
			t.Fatal(err)
		}
	}
	if _, err := s.Commit(ctx, "arrays", nil); err != nil {
		t.Fatal(err)
	}
	for name, list := range map[string]func(*icechunk.Store) []string{
		"WalkKeys": func(st *icechunk.Store) []string { return walk(t, st, "") },
		"ListPrefix": func(st *icechunk.Store) []string {
			keys, err := st.ListPrefix(ctx, "")
			if err != nil {
				t.Fatalf("ListPrefix: %v", err)
			}
			return keys
		},
	} {
		repo, err := icechunk.Open(ctx, st, nil) // with no manifest in its cache
		if err != nil {
			t.Fatal(err)
		}
		s, err := repo.WritableSession(ctx, "main")
		if err != nil {
			t.Fatal(err)
		}
		st.change = func() { // while /a is listed
			if err := errors.Join(s.DeleteNode(ctx, "/b"), s.DeleteNode(ctx, "/c"), s.CreateGroup(ctx, "/c", nil)); err != nil {
				t.Error(err)
			}
		}
		got := list(s.Store())
		if want := []string{"a/c/0", "a/zarr.json", "b/zarr.json", "c/zarr.json", "d/c/0", "d/zarr.json"}; !slices.Equal(got, want) {
			t.Errorf("%s = %q, want %q", name, got, want)
		}
	}
}

// A panic in the body of a loop over chunk refs or keys reaches the caller as
// it is. It was taken for that of a corrupt manifest (#140).
func TestLoopPanics(t *testing.T) {
	ctx := context.Background()
	repo, err := icechunk.Create(ctx, storage.NewMemory(nil), nil)
	if err != nil {
		t.Fatal(err)
	}
	s, err := repo.WritableSession(ctx, "main")
	if err != nil {
		t.Fatal(err)
	}
	if err := s.SetMetadata(ctx, "/a", int32Array([]uint64{4}, []uint64{1})); err != nil {
		t.Fatal(err)
	}
	for i := range uint32(3) {
		if err := s.SetChunk(ctx, "/a", []uint32{i}, int32Bytes(1)); err != nil {
			t.Fatal(err)
		}
	}
	if _, err := s.Commit(ctx, "chunks", nil); err != nil {
		t.Fatal(err)
	}
	type mine struct{}
	for name, loop := range map[string]func(){
		"ChunkRefs": func() {
			for range s.ChunkRefs(ctx, "/a") {
				panic(mine{})
			}
		},
		"WalkKeys": func() {
			for range s.Store().WalkKeys(ctx, "a/c/2") {
				panic(mine{})
			}
		},
	} {
		func() {
			defer func() {
				if r := recover(); r != (mine{}) {
					t.Errorf("%s: the caller recovers %v, not its own panic", name, r)
				}
			}()
			loop()
			t.Errorf("%s: the loop has no body", name)
		}()
	}
}

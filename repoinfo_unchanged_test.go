package icechunk

import (
	"context"
	"reflect"
	"slices"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/solomonsealed/icechunk-go/storage"
)

// historyRepo is a repository of so many commits in st, oldest first.
func historyRepo(t *testing.T, st storage.Storage, commits int) (*Repository, []SnapshotID) {
	t.Helper()
	r, err := Create(context.Background(), st, nil)
	if err != nil {
		t.Fatal(err)
	}
	var ids []SnapshotID
	for range commits {
		id, err := flagSession(t, r).Commit(context.Background(), "a commit", &CommitOptions{AllowEmpty: true, Metadata: map[string]any{"n": len(ids)}})
		if err != nil {
			t.Fatal(err)
		}
		ids = append(ids, id)
	}
	return r, ids
}

// While the repo info file is the same, lookups do not decode it again, whatever
// the storage. Nor does the handle that has written it (#133).
func TestUnchangedRepoInfoIsNotDecoded(t *testing.T) {
	ctx := context.Background()
	for name, st := range map[string]storage.Storage{"memory": storage.NewMemory(nil), "local files": storage.NewLocal(t.TempDir())} {
		writer, ids := historyRepo(t, st, 2)
		reader, err := Open(ctx, st, nil)
		if err != nil {
			t.Fatal(err)
		}
		for _, r := range []*Repository{writer, reader} {
			decoded := r.info
			for what, f := range map[string]func() error{
				"LookupBranch":    func() error { _, err := r.LookupBranch(ctx, "main"); return err },
				"ReadonlySession": func() error { _, err := r.ReadonlySession(ctx, AtSnapshot(ids[0])); return err },
				"WritableSession": func() error { _, err := r.WritableSession(ctx, "main"); return err },
				"RepoInfo":        func() error { _, err := r.RepoInfo(ctx); return err },
			} {
				if err := f(); err != nil {
					t.Errorf("%s: %s: %v", name, what, err)
				}
				if r.info != decoded {
					t.Errorf("%s: %s decoded the file again", name, what)
				}
			}
		}
	}
}

// What RepoInfo and Config return is the caller's: changing it changes no later
// lookup, although lookups share the decoded file.
func TestRepoInfoIsTheCallers(t *testing.T) {
	ctx := context.Background()
	for _, ttl := range []time.Duration{0, time.Hour} {
		st := storage.NewMemory(nil)
		w, ids := historyRepo(t, st, 5)
		if err := w.CreateTag(ctx, "v1", ids[0]); err != nil {
			t.Fatal(err)
		}
		if err := w.SetManifestSplitting(ctx, []SplitRule{{Arrays: AnyArray(), Dims: []DimSplit{{Dim: AnyDim(), NumChunks: 4}}}}); err != nil {
			t.Fatal(err)
		}
		r, err := Open(ctx, st, &Options{RepoInfoTTL: ttl})
		if err != nil {
			t.Fatal(err)
		}
		want, err := r.RepoInfo(ctx)
		if err != nil {
			t.Fatal(err)
		}
		info, err := r.RepoInfo(ctx)
		if err != nil || !reflect.DeepEqual(info, want) {
			t.Fatalf("two results differ: %v", err)
		}
		slices.Reverse(info.Snapshots)
		slices.Reverse(info.Updates)
		clear(info.Branches)
		clear(info.Tags)
		clear(info.Config.(map[string]any)["manifest"].(map[string]any))
		cfg, err := r.Config(ctx)
		if err != nil || !reflect.DeepEqual(cfg, want.Config) {
			t.Errorf("TTL %v: config %v, %v, want %v", ttl, cfg, err, want.Config)
		}
		clear(cfg.(map[string]any))
		if info, err := r.RepoInfo(ctx); err != nil || !reflect.DeepEqual(info, want) {
			t.Errorf("TTL %v: %v; the file is now %+v, want %+v", ttl, err, info, want)
		}
		for _, id := range ids {
			if _, err := r.ReadonlySession(ctx, AtSnapshot(id)); err != nil {
				t.Errorf("TTL %v: %v", ttl, err)
			}
		}
	}
}

// maskedStorage stores each repo info file with all bits flipped, as one that
// encrypts would. It changes what the storage below it returns in place.
type maskedStorage struct {
	*slowStorage
	reads int
}

func mask(data []byte) []byte {
	for i := range data {
		data[i] ^= 0xff
	}
	return data
}

func (s *maskedStorage) Get(ctx context.Context, key string, o *storage.GetOptions) ([]byte, error) {
	data, err := s.slowStorage.Get(ctx, key, o)
	if key != repoInfoPath {
		return data, err
	}
	s.reads++
	return mask(data), err
}

func (s *maskedStorage) GetVersion(ctx context.Context, key string) ([]byte, string, error) {
	data, version, err := s.slowStorage.GetVersion(ctx, key)
	return mask(data), version, err
}

func (s *maskedStorage) Put(ctx context.Context, key string, data []byte, o *storage.PutOptions) (string, error) {
	if key == repoInfoPath {
		data = mask(slices.Clone(data))
	}
	return s.slowStorage.Put(ctx, key, data, o)
}

// A storage that wraps another one sees every read of a lookup, and lookups see
// what it makes of the answer, also when the store below says that the file has
// not changed.
func TestLookupsReadThroughWrappers(t *testing.T) {
	ctx := context.Background()
	st := &maskedStorage{slowStorage: &slowStorage{Memory: storage.NewMemory(nil), asks: true}}
	r, ids := historyRepo(t, st, 3)
	st.reads = 0
	for range 3 {
		if id, err := r.LookupBranch(ctx, "main"); err != nil || id != ids[2] {
			t.Errorf("main is at %v, %v, want %v", id, err, ids[2])
		}
	}
	if st.reads != 3 {
		t.Errorf("the wrapper saw %d reads of three lookups", st.reads)
	}
}

// cuttingStorage returns the first half of the next repo info file that it reads.
type cuttingStorage struct {
	*storage.Memory
	cut bool
}

func (s *cuttingStorage) get(ctx context.Context, key string, _ *storage.GetOptions, last storage.Object) (storage.Object, error) {
	data, version, err := s.Memory.GetVersion(ctx, key)
	if err == nil && version == last.Version {
		return storage.Object{}, storage.ErrNotModified
	}
	if key == repoInfoPath && s.cut {
		data, s.cut = data[:len(data)/2], false
	}
	return storage.Object{Data: data, Version: version}, err
}

func (s *cuttingStorage) Get(ctx context.Context, key string, _ *storage.GetOptions) ([]byte, error) {
	obj, err := storage.ReadIfChanged(ctx, s, key, nil, s.get)
	return obj.Data, err
}

func (s *cuttingStorage) GetVersion(ctx context.Context, key string) ([]byte, string, error) {
	obj, err := storage.ReadIfChanged(ctx, s, key, nil, s.get)
	return obj.Data, obj.Version, err
}

// An answer that was damaged on the way fails one call, and not all of them
// until the file changes.
func TestDamagedRepoInfoIsReadAgain(t *testing.T) {
	ctx := context.Background()
	st := &cuttingStorage{Memory: storage.NewMemory(nil)}
	r, ids := historyRepo(t, st, 2)
	ahead, behind := flagSession(t, r), flagSession(t, r)
	if err := behind.CreateGroup(ctx, "/g", nil); err != nil {
		t.Fatal(err)
	}
	if _, err := ahead.Commit(ctx, "ahead", &CommitOptions{AllowEmpty: true}); err != nil {
		t.Fatal(err)
	}
	for what, f := range map[string]func() error{
		"LookupBranch": func() error { _, err := r.LookupBranch(ctx, "main"); return err },
		"Diff":         func() error { _, err := r.Diff(ctx, AtSnapshot(ids[0]), AtSnapshot(ids[1])); return err },
		"ResetBranch":  func() error { return r.ResetBranch(ctx, "main", ids[1]) },
		"checkRebase":  func() error { return behind.checkRebase(ctx, ids[1], ids[1]) },
	} {
		r.repoInfoRead.Reset()
		st.cut = true
		if err := f(); err == nil || st.cut {
			t.Errorf("%s: %v, with half of the file", what, err)
		}
		if err := f(); err != nil {
			t.Errorf("%s after it: %v", what, err)
		}
	}
}

// A lookup never shows less than what was committed before it began, while
// others commit and look up.
func TestLookupsDuringCommits(t *testing.T) {
	ctx := context.Background()
	for _, ttl := range []time.Duration{0, time.Hour} {
		st := &slowStorage{Memory: storage.NewMemory(nil), asks: true}
		r, _ := historyRepo(t, st, 1)
		r, err := Open(ctx, st, &Options{RepoInfoTTL: ttl})
		if err != nil {
			t.Fatal(err)
		}
		const commits = 40
		var done atomic.Int64 // commits that have ended
		var order sync.Map    // of the commits, by id
		tip, err := r.LookupBranch(ctx, "main")
		if err != nil {
			t.Fatal(err)
		}
		order.Store(tip, int64(0))
		var wg sync.WaitGroup
		for range 4 {
			wg.Go(func() {
				for done.Load() < commits {
					ended := done.Load()
					id, err := r.LookupBranch(ctx, "main")
					if err != nil {
						t.Error(err)
						return
					}
					if n, ok := order.Load(id); ok && n.(int64) < ended {
						t.Errorf("TTL %v: a lookup shows commit %d after commit %d has ended", ttl, n, ended)
						return
					}
				}
			})
		}
		for n := range int64(commits) {
			id, err := flagSession(t, r).Commit(ctx, "a commit", &CommitOptions{AllowEmpty: true})
			if err != nil {
				t.Fatal(err)
			}
			order.Store(id, n+1)
			done.Store(n + 1)
		}
		wg.Wait()
	}
}

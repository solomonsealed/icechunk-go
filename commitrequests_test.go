package icechunk_test

import (
	"context"
	"errors"
	"fmt"
	"reflect"
	"slices"
	"strings"
	"sync"
	"testing"
	"testing/synctest"
	"time"

	icechunk "github.com/solomonsealed/icechunk-go"
	"github.com/solomonsealed/icechunk-go/storage"
)

// distantStore is memory storage that takes delay for each request, as an
// object store does, by the clock of a synctest bubble. A request fails once its
// context has ended.
type distantStore struct {
	*storage.Memory
	delay time.Duration

	mu        sync.Mutex
	now, most int // requests that run, and the most that did at once
	log       []distantRequest
	// before, if not nil, is called when a request begins, with its number
	// from 1 on. The request fails with the error it returns.
	before func(n int) error
}

type distantRequest struct {
	method, key string
	start, end  time.Time
	err         error
}

func (s *distantStore) do(ctx context.Context, method, key string, f func() error) error {
	s.mu.Lock()
	n, before := len(s.log), s.before
	s.log = append(s.log, distantRequest{method: method, key: key, start: time.Now()})
	s.now++
	s.most = max(s.most, s.now)
	s.mu.Unlock()
	var err error
	if before != nil {
		err = before(n + 1)
	}
	if err == nil {
		select {
		case <-time.After(s.delay):
			err = ctx.Err()
		case <-ctx.Done():
			err = ctx.Err()
		}
	}
	if err == nil {
		err = f()
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	s.now--
	s.log[n].end, s.log[n].err = time.Now(), err
	return err
}

func (s *distantStore) Get(ctx context.Context, key string, opts *storage.GetOptions) (data []byte, err error) {
	err = s.do(ctx, "GET", key, func() (err error) { data, err = s.Memory.Get(ctx, key, opts); return err })
	return data, err
}

func (s *distantStore) GetVersion(ctx context.Context, key string) (data []byte, version string, err error) {
	err = s.do(ctx, "GET", key, func() (err error) { data, version, err = s.Memory.GetVersion(ctx, key); return err })
	return data, version, err
}

func (s *distantStore) Put(ctx context.Context, key string, data []byte, opts *storage.PutOptions) (version string, err error) {
	err = s.do(ctx, "PUT", key, func() (err error) { version, err = s.Memory.Put(ctx, key, data, opts); return err })
	return version, err
}

func (s *distantStore) LastModified(ctx context.Context, key string) (at time.Time, err error) {
	err = s.do(ctx, "HEAD", key, func() (err error) { at, err = s.Memory.LastModified(ctx, key); return err })
	return at, err
}

// inBubble runs f with a clock of its own, which stands still while anything
// runs (see package synctest). The library shares its zstd encoder and decoder,
// so they have to be in use before.
func inBubble(t *testing.T, f func(t *testing.T)) {
	handleRepo(t, true)
	synctest.Test(t, f)
}

// distantRepo creates a repository in a distantStore, with arrays arrays that
// have a chunk in each of splits manifests.
func distantRepo(t *testing.T, arrays, splits int, opts *icechunk.Options) (*distantStore, *icechunk.Repository) {
	t.Helper()
	ctx := t.Context()
	st := &distantStore{Memory: storage.NewMemory(nil)}
	repo, err := icechunk.CreateWithConfig(ctx, st, opts, &icechunk.RepositoryConfig{ManifestSplitting: []icechunk.SplitRule{{
		Arrays: icechunk.AnyArray(), Dims: []icechunk.DimSplit{{Dim: icechunk.AnyDim(), NumChunks: 10}}}}})
	if err != nil {
		t.Fatal(err)
	}
	_, err = repo.Transaction(ctx, "main", "first step", func(s *icechunk.Session) error {
		for a := range arrays {
			if err := s.SetMetadata(ctx, fmt.Sprintf("/v%02d", a), int32Array([]uint64{uint64(10 * splits)}, []uint64{1})); err != nil {
				return err
			}
		}
		return step(ctx, s, arrays, splits, 0)
	}, nil)
	if err != nil {
		t.Fatal(err)
	}
	if repo, err = icechunk.Open(ctx, st, opts); err != nil { // with nothing in its cache
		t.Fatal(err)
	}
	return st, repo
}

// step writes chunk i of each split of each array of a distantRepo.
func step(ctx context.Context, s *icechunk.Session, arrays, splits, i int) error {
	for a := range arrays {
		for sp := range splits {
			if err := s.SetChunk(ctx, fmt.Sprintf("/v%02d", a), []uint32{uint32(10*sp + i)}, int32Bytes(int32(1000*a+10*sp+i))); err != nil {
				return err
			}
		}
	}
	return nil
}

// A commit reads and writes its manifests several at a time, within
// Options.Concurrency. It made its requests one after another (#115). They are
// still the same ones, in an order that never leaves something incomplete in the
// storage: nothing is written before everything has been read, and the snapshot
// is written when its manifests and its transaction log are there, and the repo
// info file when the snapshot is.
func TestCommitRequests(t *testing.T) {
	const delay = 20 * time.Millisecond
	for _, c := range []struct {
		arrays, splits, concurrency int
		requests, inSequence, most  int
	}{
		{arrays: 1, splits: 1, requests: 9, inSequence: 8, most: 2},
		{arrays: 10, splits: 1, requests: 27, inSequence: 8, most: 11},
		{arrays: 50, splits: 1, requests: 107, inSequence: 14, most: 16},
		{arrays: 1, splits: 50, requests: 107, inSequence: 14, most: 16},
		{arrays: 10, splits: 1, concurrency: 4, requests: 27, inSequence: 12, most: 4},
		{arrays: 10, splits: 1, concurrency: 1, requests: 27, inSequence: 27, most: 1},
	} {
		t.Run(fmt.Sprintf("arrays=%d,splits=%d,concurrency=%d", c.arrays, c.splits, c.concurrency), func(t *testing.T) {
			inBubble(t, func(t *testing.T) {
				st, repo := distantRepo(t, c.arrays, c.splits, &icechunk.Options{Concurrency: c.concurrency})
				s, err := repo.WritableSession(t.Context(), "main")
				if err != nil {
					t.Fatal(err)
				}
				if err := step(t.Context(), s, c.arrays, c.splits, 1); err != nil {
					t.Fatal(err)
				}
				st.delay, st.log, st.most = delay, nil, 0
				start := time.Now()
				id, err := s.Commit(t.Context(), "next step", nil)
				if err != nil {
					t.Fatal(err)
				}
				if n := int(time.Since(start) / delay); len(st.log) != c.requests || n != c.inSequence || st.most != c.most {
					t.Errorf("%d requests, %d of them one after another and at most %d at once; want %d, %d and %d", len(st.log), n, st.most, c.requests, c.inSequence, c.most)
				}
				// when returns the first start and the last end of the requests
				// for keys with a prefix.
				when := func(method, prefix string) (start, end time.Time) {
					for _, r := range st.log {
						if r.method != method || !strings.HasPrefix(r.key, prefix) {
							continue
						}
						if start.IsZero() || r.start.Before(start) {
							start = r.start
						}
						if r.end.After(end) {
							end = r.end
						}
					}
					if start.IsZero() {
						t.Fatalf("no %s of %s", method, prefix)
					}
					return start, end
				}
				_, read := when("GET", "manifests/")
				manifests, manifestsEnd := when("PUT", "manifests/")
				log, logEnd := when("PUT", "transactions/")
				snapshot, snapshotEnd := when("PUT", "snapshots/"+id.String())
				backup, _ := when("PUT", "overwritten/")
				if manifests.Before(read) || log.Before(read) || snapshot.Before(manifestsEnd) || snapshot.Before(logEnd) || backup.Before(snapshotEnd) {
					t.Errorf("the requests are out of order: %+v", st.log)
				}
			})
		})
	}
}

// Whichever request of a commit fails, or is under way when the context ends,
// the commit returns that error once all of its requests have ended. The branch
// is where it was, a snapshot in the storage has its manifests and its
// transaction log there, and the session can be committed again.
func TestCommitFailedRequests(t *testing.T) {
	const arrays = 3
	failure := errors.New("connection reset by peer")
	rebase := &icechunk.CommitOptions{Rebase: true}
	inBubble(t, func(t *testing.T) {
		st, other := distantRepo(t, arrays, 1, nil)
		first, err := other.LookupBranch(t.Context(), "main")
		if err != nil {
			t.Fatal(err)
		}
		st.delay = time.Millisecond
		for _, want := range []error{failure, context.Canceled} {
			for k := 1; ; k++ {
				// The session has to rebase onto the commit of another one.
				if err := other.ResetBranch(t.Context(), "main", first); err != nil {
					t.Fatal(err)
				}
				repo, err := icechunk.Open(t.Context(), st, nil)
				if err != nil {
					t.Fatal(err)
				}
				s, err := repo.WritableSession(t.Context(), "main")
				if err != nil {
					t.Fatal(err)
				}
				if err := step(t.Context(), s, arrays, 1, 1); err != nil {
					t.Fatal(err)
				}
				tip, err := other.Transaction(t.Context(), "main", "other", func(o *icechunk.Session) error {
					return step(t.Context(), o, arrays, 1, 2)
				}, nil)
				if err != nil {
					t.Fatal(err)
				}

				ctx, cancel := context.WithCancel(t.Context())
				start := len(st.log)
				st.before = func(n int) error {
					if n != start+k {
						return nil
					}
					if want == context.Canceled {
						cancel()
					}
					return want
				}
				_, err = s.Commit(ctx, "step", rebase)
				cancel()
				st.before = nil
				if requests := len(st.log) - start; requests < k {
					if err != nil || requests != 26 {
						t.Errorf("no request failed: %v after %d requests, want 26", err, requests)
					}
					break
				}
				r := st.log[start+k-1]
				what := fmt.Sprintf("%s %s fails with %q", r.method, r.key, want)
				if r.method == "HEAD" && want == failure {
					if err != nil { // the clock of the storage is not checked then
						t.Errorf("%s: %v", what, err)
					}
					continue
				}
				if !errors.Is(err, want) || st.now != 0 {
					t.Errorf("%s: the commit returns %v while %d requests run", what, err, st.now)
				}
				if got, err := other.LookupBranch(t.Context(), "main"); err != nil || got != tip {
					t.Errorf("%s: the branch is at %v, %v; want %v", what, got, err, tip)
				}
				for _, r := range st.log[start:] {
					if r.method == "PUT" && r.err == nil && strings.HasPrefix(r.key, "snapshots/") {
						checkStored(t, what, st.Memory, r.key)
					}
				}
				if _, err := s.Commit(t.Context(), "step", rebase); err != nil {
					t.Fatalf("%s: committing again: %v", what, err)
				}
				read, err := other.ReadonlySession(t.Context(), icechunk.AtBranch("main"))
				if err != nil {
					t.Fatal(err)
				}
				for a := range arrays {
					for i := range 3 {
						data, _, err := read.GetChunk(t.Context(), fmt.Sprintf("/v%02d", a), []uint32{uint32(i)})
						if err != nil || !slices.Equal(data, int32Bytes(int32(1000*a+i))) {
							t.Errorf("%s: after committing again, chunk %d of /v%02d is %v, %v", what, i, a, data, err)
						}
					}
				}
			}
		}
	})
}

// checkStored checks that the snapshot at key in st has its manifests and its
// transaction log there.
func checkStored(t *testing.T, what string, st *storage.Memory, key string) {
	t.Helper()
	repo, err := icechunk.Open(t.Context(), st, nil)
	if err != nil {
		t.Fatal(err)
	}
	id, err := icechunk.ParseSnapshotID(strings.TrimPrefix(key, "snapshots/"))
	if err != nil {
		t.Fatal(err)
	}
	snap, err := repo.Snapshot(t.Context(), id)
	if err != nil {
		t.Fatal(err)
	}
	files, err := snap.ManifestFiles()
	if err != nil {
		t.Fatal(err)
	}
	needs := []string{"transactions/" + id.String()}
	for _, f := range files {
		needs = append(needs, "manifests/"+f.ID.String())
	}
	for _, need := range needs {
		if _, err := st.Get(t.Context(), need, nil); err != nil {
			t.Errorf("%s: a snapshot is in the storage without its %s", what, need)
		}
	}
}

// gets counts the requests for the keys below prefix.
func (s *distantStore) gets(prefix string) (n int) {
	for _, r := range s.log {
		if r.method == "GET" && strings.HasPrefix(r.key, prefix) {
			n++
		}
	}
	return n
}

// chunkRefs returns the chunks of the arrays of a distantRepo on main, with
// their references.
func chunkRefs(t *testing.T, repo *icechunk.Repository, arrays int) map[string]icechunk.ChunkRef {
	t.Helper()
	s, err := repo.ReadonlySession(t.Context(), icechunk.AtBranch("main"))
	if err != nil {
		t.Fatal(err)
	}
	refs := map[string]icechunk.ChunkRef{}
	for a := range arrays {
		path := fmt.Sprintf("/v%02d", a)
		for e, err := range s.ChunkRefs(t.Context(), path) {
			if err != nil {
				t.Fatal(err)
			}
			refs[fmt.Sprint(path, e.Coords)] = *e.Ref
		}
	}
	return refs
}

// A repository does not download the manifests that it wrote: it has them for
// the reads and the commits that follow. It read each of them again (#116).
func TestCommitKeepsItsManifests(t *testing.T) {
	const arrays, splits = 3, 2
	ctx := t.Context()
	for _, c := range []struct {
		cache int64
		gets  []int // of manifests, in each round
	}{
		{0, []int{arrays * splits, 0, 0}}, // the first commit changes manifests of another handle
		{-1, []int{2 * arrays * splits, 2 * arrays * splits, 2 * arrays * splits}},
	} {
		st, repo := distantRepo(t, arrays, splits, &icechunk.Options{CacheBytes: c.cache})
		for round, want := range c.gets {
			st.log = nil
			s, err := repo.WritableSession(ctx, "main")
			if err != nil {
				t.Fatal(err)
			}
			if err := step(ctx, s, arrays, splits, 1+round); err != nil {
				t.Fatal(err)
			}
			// One chunk of each other kind.
			if err := s.SetChunk(ctx, "/v00", []uint32{9}, make([]byte, 600)); err != nil {
				t.Fatal(err)
			}
			if err := s.SetVirtualRef(ctx, "/v00", []uint32{19}, icechunk.VirtualRef{Location: "s3://bucket/key", Offset: 7, Length: 8, ETag: "tag"}); err != nil {
				t.Fatal(err)
			}
			if _, err := s.Commit(ctx, "step", nil); err != nil {
				t.Fatal(err)
			}
			refs := chunkRefs(t, repo, arrays)
			if n := st.gets("manifests/"); n != want {
				t.Errorf("CacheBytes %d, round %d: %d reads of manifests, want %d", c.cache, round, n, want)
			}
			fresh, err := icechunk.Open(ctx, st.Memory, nil)
			if err != nil {
				t.Fatal(err)
			}
			if want := chunkRefs(t, fresh, arrays); len(want) != arrays*splits*(2+round)+2 || !reflect.DeepEqual(refs, want) {
				t.Errorf("CacheBytes %d, round %d: the repository that committed has the chunks %v, and a new one %v", c.cache, round, refs, want)
			}
		}
	}
}

// The manifests of a commit that fails push nothing out of the cache, however
// often it is tried.
func TestFailedCommitLeavesCache(t *testing.T) {
	const arrays, splits = 4, 100
	ctx := t.Context()
	st, repo := distantRepo(t, arrays, splits, &icechunk.Options{CacheBytes: 150_000})
	other, err := repo.WritableSession(ctx, "main")
	if err != nil {
		t.Fatal(err)
	}
	if err := other.SetMetadata(ctx, "/other", int32Array([]uint64{10}, []uint64{1})); err != nil {
		t.Fatal(err)
	}
	if err := other.SetChunk(ctx, "/other", []uint32{3}, int32Bytes(3)); err != nil {
		t.Fatal(err)
	}
	if _, err := other.Commit(ctx, "other", nil); err != nil {
		t.Fatal(err)
	}
	read := func() (gets int) {
		t.Helper()
		st.log = nil
		if ref, err := other.ChunkRef(ctx, "/other", []uint32{3}); err != nil || ref == nil {
			t.Fatalf("the chunk is %v, %v", ref, err)
		}
		return st.gets("manifests/")
	}
	read()

	s, err := repo.WritableSession(ctx, "main")
	if err != nil {
		t.Fatal(err)
	}
	for a := range arrays { // whole new arrays, so that the commit reads nothing
		if err := s.SetMetadata(ctx, fmt.Sprintf("/w%d", a), int32Array([]uint64{10 * splits}, []uint64{1})); err != nil {
			t.Fatal(err)
		}
		for i := range uint32(10 * splits) {
			if err := s.SetChunk(ctx, fmt.Sprintf("/w%d", a), []uint32{i}, make([]byte, 40)); err != nil {
				t.Fatal(err)
			}
		}
	}
	failure := errors.New("connection reset by peer")
	for range 3 {
		st.log, st.before = nil, func(n int) error {
			st.mu.Lock()
			defer st.mu.Unlock()
			if r := st.log[n-1]; r.method == "PUT" && strings.HasPrefix(r.key, "snapshots/") {
				return failure
			}
			return nil
		}
		if _, err := s.Commit(ctx, "large", nil); !errors.Is(err, failure) {
			t.Fatalf("a commit whose snapshot cannot be written returns %v", err)
		}
		st.before = nil
	}
	if n := read(); n != 0 {
		t.Errorf("after commits that failed, a manifest that was in the cache is read %d times", n)
	}
}

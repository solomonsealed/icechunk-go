package icechunk_test

import (
	"context"
	"errors"
	"fmt"
	"iter"
	"math/rand/v2"
	"strings"
	"testing"
	"time"

	icechunk "github.com/solomonsealed/icechunk-go"
	"github.com/solomonsealed/icechunk-go/storage"
)

// rowsRepo creates a repository with so many commits on main. Each adds a row to
// the array /a, in a manifest of its own: an inline, a native and a virtual
// chunk. The tag first is on the first of them, and the branch side has a commit
// of its own on the one in the middle.
func rowsRepo(t *testing.T, commits int) *storage.Memory {
	t.Helper()
	ctx, st := t.Context(), storage.NewMemory(nil)
	repo, err := icechunk.CreateWithConfig(ctx, st, nil, &icechunk.RepositoryConfig{ManifestSplitting: []icechunk.SplitRule{{
		Arrays: icechunk.AnyArray(), Dims: []icechunk.DimSplit{{Dim: icechunk.Axis(0), NumChunks: 1}}}}})
	if err != nil {
		t.Fatal(err)
	}
	commit := func(branch string, i int) icechunk.SnapshotID {
		id, err := repo.Transaction(ctx, branch, "a row", func(s *icechunk.Session) error {
			if i == 0 {
				if err := s.SetMetadata(ctx, "/a", int32Array([]uint64{1000, 3}, []uint64{1, 1})); err != nil {
					return err
				}
			}
			row := uint32(i)
			return errors.Join(
				s.SetChunk(ctx, "/a", []uint32{row, 0}, int32Bytes(int32(i))),
				s.SetChunk(ctx, "/a", []uint32{row, 1}, make([]byte, 600+i)),
				s.SetVirtualRef(ctx, "/a", []uint32{row, 2}, icechunk.VirtualRef{Location: "s3://bucket/key", Offset: uint64(1000 * i), Length: 1000}))
		}, nil)
		if err != nil {
			t.Fatal(err)
		}
		return id
	}
	for i := range commits {
		id := commit("main", i)
		if i == 0 {
			err = repo.CreateTag(ctx, "first", id)
		}
		if i == commits/2 {
			err = repo.CreateBranch(ctx, "side", id)
			commit("side", commits)
		}
		if err != nil {
			t.Fatal(err)
		}
	}
	return st
}

// distant opens the repository in st as one whose requests take delay each. Its
// log is empty.
func distant(t *testing.T, st *storage.Memory, delay time.Duration, opts *icechunk.Options) (*distantStore, *icechunk.Repository) {
	t.Helper()
	far := &distantStore{Memory: st, delay: delay}
	repo, err := icechunk.Open(t.Context(), far, opts)
	if err != nil {
		t.Fatal(err)
	}
	far.log = nil
	return far, repo
}

// readers are calls that read many files of a rowsRepo. They return what they
// got until an error came.
var readers = map[string]func(context.Context, *icechunk.Repository) (string, error){
	"Diff": func(ctx context.Context, repo *icechunk.Repository) (string, error) {
		d, err := repo.Diff(ctx, icechunk.AtTag("first"), icechunk.AtBranch("main"))
		return fmt.Sprint(d), err
	},
	"ChunkStorageStats": func(ctx context.Context, repo *icechunk.Repository) (string, error) {
		stats, err := repo.ChunkStorageStats(ctx)
		return fmt.Sprint(stats), err
	},
	"ChunkRefs": func(ctx context.Context, repo *icechunk.Repository) (string, error) {
		s, err := repo.ReadonlySession(ctx, icechunk.AtBranch("main"))
		if err != nil {
			return "", err
		}
		var refs strings.Builder
		for e, err := range s.ChunkRefs(ctx, "/a") {
			if err != nil {
				return refs.String(), err
			}
			fmt.Fprintln(&refs, e.Coords, *e.Ref)
		}
		return refs.String(), nil
	},
	"WalkKeys": func(ctx context.Context, repo *icechunk.Repository) (string, error) {
		s, err := repo.ReadonlySession(ctx, icechunk.AtBranch("main"))
		if err != nil {
			return "", err
		}
		var keys strings.Builder
		for k, err := range s.Store().WalkKeys(ctx, "") {
			if err != nil {
				return keys.String(), err
			}
			fmt.Fprintln(&keys, k)
		}
		return keys.String(), nil
	},
	"rebase": func(ctx context.Context, repo *icechunk.Repository) (string, error) {
		first, err := repo.LookupTag(ctx, "first")
		if err != nil {
			return "", err
		}
		return "", icechunk.CheckRebase(ctx, repo, "main", first, "")
	},
	"conflict": func(ctx context.Context, repo *icechunk.Repository) (string, error) {
		first, err := repo.LookupTag(ctx, "first")
		if err != nil {
			return "", err
		}
		return "", icechunk.CheckRebase(ctx, repo, "main", first, "/a", 5, 1)
	},
}

// Calls that read many files make several requests at once, within
// Options.Concurrency. They made one after another (#126).
func TestReadRequests(t *testing.T) {
	const delay = 20 * time.Millisecond
	st := rowsRepo(t, 40)
	for _, c := range []struct {
		reader                     string
		concurrency                int
		requests, inSequence, most int
	}{
		{"Diff", 0, 42, 4, 16}, // the repo info file, 39 logs and 2 snapshots
		{"Diff", 4, 42, 12, 4},
		{"Diff", 1, 42, 42, 1},
		{"ChunkStorageStats", 0, 84, 10, 16}, // the repo info file, 42 snapshots and 41 manifests
		{"ChunkStorageStats", 1, 84, 84, 1},
		{"ChunkRefs", 0, 42, 8, 16}, // the repo info file, a snapshot and 40 manifests
		{"ChunkRefs", 4, 42, 14, 4},
		{"ChunkRefs", 1, 42, 42, 1},
		{"WalkKeys", 0, 42, 8, 16},
		{"rebase", 0, 43, 7, 16}, // the repo info file three times, a snapshot and 39 logs
		{"rebase", 1, 43, 43, 1},
	} {
		t.Run(fmt.Sprintf("%s,concurrency=%d", c.reader, c.concurrency), func(t *testing.T) {
			inBubble(t, func(t *testing.T) {
				st, repo := distant(t, st, delay, &icechunk.Options{Concurrency: c.concurrency})
				start := time.Now()
				if _, err := readers[c.reader](t.Context(), repo); err != nil {
					t.Fatal(err)
				}
				if n := int(time.Since(start) / delay); len(st.log) != c.requests || n != c.inSequence || st.most != c.most {
					t.Errorf("%d requests, %d of them one after another and at most %d at once; want %d, %d and %d", len(st.log), n, st.most, c.requests, c.inSequence, c.most)
				}
			})
		})
	}
}

// Whichever requests fail, and in whatever order they end, a call returns what
// it returns when it makes one request at a time: the same results in the same
// order, and the same error. None of its requests is left running.
func TestReadsInOrder(t *testing.T) {
	st := rowsRepo(t, 12)
	for name, read := range readers {
		t.Run(name, func(t *testing.T) {
			inBubble(t, func(t *testing.T) {
				all, repo := distant(t, st, 0, &icechunk.Options{Concurrency: 1})
				read(t.Context(), repo)
				for seed := range uint64(60) {
					rnd := rand.New(rand.NewPCG(seed, 0))
					fail := map[string]bool{}
					for range seed % 4 {
						fail[all.log[rnd.IntN(len(all.log))].key] = true
					}
					outcome := func(concurrency int) string {
						st, repo := distant(t, st, 0, &icechunk.Options{Concurrency: concurrency})
						st.before = func(n int) error {
							st.mu.Lock()
							key, delay := st.log[n-1].key, time.Duration(rnd.IntN(100))
							st.mu.Unlock()
							time.Sleep(delay)
							if fail[key] {
								return errors.New("no " + key)
							}
							return nil
						}
						got, err := read(t.Context(), repo)
						if st.now != 0 || (err == nil) != (len(fail) == 0 && name != "conflict") {
							t.Errorf("seed %d, concurrency %d: %v while %v fail, and %d requests still run", seed, concurrency, err, fail, st.now)
						}
						return fmt.Sprintf("%s\n%v", got, err)
					}
					want := outcome(1)
					for _, concurrency := range []int{2, 5, 16} {
						if got := outcome(concurrency); got != want {
							t.Errorf("seed %d, concurrency %d: %s\nwith one request at a time: %s", seed, concurrency, got, want)
						}
					}
				}
			})
		})
	}
}

// ChunkStorageStats reads all snapshots before the manifests. It still returns
// the error that it met first when it read the manifests of each snapshot
// before the next snapshot, and what it had counted until then.
func TestChunkStorageStatsErrors(t *testing.T) {
	st := rowsRepo(t, 5)
	_, repo := distant(t, st, 0, nil)
	var snapshots []string // from the tip of main on
	for si, err := range repo.Ancestry(t.Context(), icechunk.AtBranch("main")) {
		if err != nil {
			t.Fatal(err)
		}
		snapshots = append(snapshots, "snapshots/"+si.ID.String())
	}
	s, err := repo.ReadonlySession(t.Context(), icechunk.AtBranch("main"))
	if err != nil {
		t.Fatal(err)
	}
	files, err := s.Snapshot().ManifestFiles()
	if err != nil || len(files) != 5 {
		t.Fatalf("the tip has %d manifests, %v", len(files), err)
	}
	ofTip := "manifests/" + files[4].ID.String()
	for _, c := range []struct {
		fail    []string
		want    string // the file that the error is about
		inlined uint64 // 4 bytes for each manifest counted
	}{
		{[]string{snapshots[0], ofTip}, snapshots[0], 0},
		{[]string{snapshots[1], ofTip}, ofTip, 4 * 4},
		{[]string{snapshots[1]}, snapshots[1], 5 * 4},
	} {
		st, repo := distant(t, st, 0, nil)
		st.before = func(n int) error {
			st.mu.Lock()
			defer st.mu.Unlock()
			for _, key := range c.fail {
				if st.log[n-1].key == key {
					return errors.New("no " + key)
				}
			}
			return nil
		}
		if stats, err := repo.ChunkStorageStats(t.Context()); err == nil || !strings.HasSuffix(err.Error(), "no "+c.want) || stats.InlinedBytes != c.inlined {
			t.Errorf("without %q: %+v, %v; want %d inlined bytes and an error about %s", c.fail, stats, err, c.inlined, c.want)
		}
	}
}

// A loop over chunk refs that stops has read fewer manifests for nothing than
// it has got to, and leaves no request running, whatever ends it.
func TestChunkRefsStop(t *testing.T) {
	const commits = 40
	type mine struct{}
	type refs = iter.Seq2[icechunk.ChunkEntry, error]
	st := rowsRepo(t, commits)
	for name, stop := range map[string]func(refs refs, n int, cancel func()) error{
		"break": func(refs refs, n int, _ func()) error {
			for _, err := range refs {
				if n--; n == 0 || err != nil {
					return err
				}
			}
			return nil
		},
		"panic": func(refs refs, n int, _ func()) (err error) {
			defer func() {
				if r := recover(); r != (mine{}) {
					err = fmt.Errorf("the caller recovers %v, not its own panic", r)
				}
			}()
			for range refs {
				if n--; n == 0 {
					panic(mine{})
				}
			}
			return nil
		},
		"iter.Pull": func(refs refs, n int, _ func()) error {
			next, stop := iter.Pull2(refs)
			defer stop()
			for range n {
				if _, err, _ := next(); err != nil {
					return err
				}
			}
			return nil
		},
		"cancel": func(refs refs, n int, cancel func()) error {
			var last error
			for _, err := range refs {
				if n--; n == 0 {
					cancel()
				}
				last = err
			}
			if !errors.Is(last, context.Canceled) {
				return fmt.Errorf("the last error is %v", last)
			}
			return nil
		},
	} {
		t.Run(name, func(t *testing.T) {
			inBubble(t, func(t *testing.T) {
				for i := 1; i <= commits-16; i++ {
					st, repo := distant(t, st, time.Millisecond, nil)
					s, err := repo.ReadonlySession(t.Context(), icechunk.AtBranch("main"))
					if err != nil {
						t.Fatal(err)
					}
					st.log = nil
					ctx, cancel := context.WithCancel(t.Context())
					err = stop(s.ChunkRefs(ctx, "/a"), 3*i-1, cancel) // at the second chunk of manifest i
					cancel()
					if n := len(st.log); err != nil || st.now != 0 || n < i || n > min(2*i, i+16) {
						t.Errorf("stopped in manifest %d after %d requests, of which %d still run: %v", i, n, st.now, err)
					}
				}
			})
		})
	}
}

// The files that are read ahead take a bounded amount of memory. The snapshot
// tells the sizes of its manifests. For the size of a snapshot,
// ChunkStorageStats goes by those before it.
func TestReadAheadSizes(t *testing.T) {
	// most returns how many requests for files below prefix ran at once.
	most := func(t *testing.T, st *storage.Memory, reader, prefix string) (most int) {
		inBubble(t, func(t *testing.T) {
			st, repo := distant(t, st, time.Millisecond, &icechunk.Options{CacheBytes: -1}) // for 4 MiB of files ahead
			if _, err := readers[reader](t.Context(), repo); err != nil {
				t.Fatal(err)
			}
			at := map[time.Time]int{}
			for _, r := range st.log {
				if strings.HasPrefix(r.key, prefix) {
					at[r.start]++
					most = max(most, at[r.start])
				}
			}
		})
		return most
	}
	st := rowsRepo(t, 40)
	for size, want := range map[uint64]int{1: 16, 1 << 20: 4, 1<<20 + 1: 3, 2<<20 + 1: 1, 5 << 20: 1, 1 << 63: 1} {
		icechunk.SetManifestSizes(t, st, size)
		if n := most(t, st, "ChunkRefs", "manifests/"); n != want {
			t.Errorf("ChunkRefs reads %d manifests of %d bytes at once, want %d", n, size, want)
		}
	}
	for size, want := range map[int]int{100: 4, 3 << 20: 1} {
		ctx, st := t.Context(), storage.NewMemory(nil)
		repo, err := icechunk.Create(ctx, st, nil)
		if err != nil {
			t.Fatal(err)
		}
		if err := repo.CreateTag(ctx, "first", icechunk.InitialSnapshotID); err != nil {
			t.Fatal(err)
		}
		for _, a := range strings.Split("abcdefghij", "") {
			if _, err := repo.Transaction(ctx, "main", "attributes", func(s *icechunk.Session) error {
				return s.SetMetadata(ctx, "/", fmt.Appendf(nil, `{"zarr_format":3,"node_type":"group","attributes":{"a":"%s"}}`, strings.Repeat(a, size)))
			}, nil); err != nil {
				t.Fatal(err)
			}
		}
		if n := most(t, st, "ChunkStorageStats", "snapshots/"); n != want {
			t.Errorf("ChunkStorageStats reads %d snapshots of %d bytes at once, want %d", n, size, want)
		}
	}
}

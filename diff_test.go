package icechunk_test

import (
	"context"
	"errors"
	"os"
	"path/filepath"
	"reflect"
	"strings"
	"sync"
	"testing"

	icechunk "github.com/solomonsealed/icechunk-go"
	"github.com/solomonsealed/icechunk-go/storage"
)

// The diffs of a history checked with icechunk-python 2.4.2, which gives the
// same answers for the same operations, except where noted.
func TestDiff(t *testing.T) {
	ctx := context.Background()
	repo, err := icechunk.Create(ctx, storage.NewMemory(nil), nil)
	if err != nil {
		t.Fatal(err)
	}
	commit := func(branch, msg string, ops func(s *icechunk.Session) error) icechunk.SnapshotID {
		t.Helper()
		s, err := repo.WritableSession(ctx, branch)
		if err != nil {
			t.Fatal(err)
		}
		if err := ops(s); err != nil {
			t.Fatalf("%s: %v", msg, err)
		}
		id, err := s.Commit(ctx, msg, nil)
		if err != nil {
			t.Fatalf("%s: %v", msg, err)
		}
		return id
	}
	array := int32Array([]uint64{4}, []uint64{2})
	s0 := icechunk.InitialSnapshotID
	s1 := commit("main", "c1", func(s *icechunk.Session) error {
		return errors.Join(
			s.CreateGroup(ctx, "/", nil),
			s.CreateGroup(ctx, "/g", nil),
			s.SetMetadata(ctx, "/a", array),
			s.SetChunk(ctx, "/a", []uint32{0}, int32Bytes(1, 2)),
			s.SetChunk(ctx, "/a", []uint32{1}, int32Bytes(3, 4)),
		)
	})
	s2 := commit("main", "c2", func(s *icechunk.Session) error {
		return errors.Join(
			s.CreateGroup(ctx, "/tmp", nil),
			s.SetChunk(ctx, "/a", []uint32{0}, int32Bytes(9, 9)),
			s.SetMetadata(ctx, "/b", int32Array([]uint64{2}, []uint64{1})),
		)
	})
	s3 := commit("main", "c3", func(s *icechunk.Session) error {
		return errors.Join(
			s.DeleteNode(ctx, "/tmp"),
			// Back to the bytes of c1: still a written chunk.
			s.SetChunk(ctx, "/a", []uint32{0}, int32Bytes(1, 2)),
			s.SetMetadata(ctx, "/b", []byte(strings.Replace(string(int32Array([]uint64{2}, []uint64{1})), `"attributes":{}`, `"attributes":{"x":1}`, 1))),
			s.SetChunk(ctx, "/b", []uint32{0}, int32Bytes(5)),
		)
	})
	commit("main", "c4", func(s *icechunk.Session) error {
		return s.SetChunk(ctx, "/a", []uint32{1}, int32Bytes(7, 7))
	})
	s5 := commit("main", "c5", func(s *icechunk.Session) error {
		return errors.Join(
			s.DeleteNode(ctx, "/a"),
			s.SetMetadata(ctx, "/a", array),
			s.SetChunk(ctx, "/a", []uint32{0}, int32Bytes(3, 3)),
		)
	})
	if err := repo.CreateBranch(ctx, "side", s2); err != nil {
		t.Fatal(err)
	}
	s6 := commit("side", "side", func(s *icechunk.Session) error {
		return s.SetChunk(ctx, "/a", []uint32{0}, int32Bytes(0, 0))
	})

	at := icechunk.AtSnapshot
	for _, c := range []struct {
		name     string
		from, to icechunk.Version
		want     icechunk.Diff
	}{
		{"first commit", at(s0), at(s1), icechunk.Diff{
			NewGroups: []string{"/", "/g"}, NewArrays: []string{"/a"},
			UpdatedChunks: map[string][][]uint32{"/a": {{0}, {1}}},
		}},
		// /tmp, created and then deleted, is in neither snapshot. /b is
		// both new and updated. Chunk 0 of /a is listed though c3 wrote
		// back the bytes c1 wrote.
		{"two commits", at(s1), at(s3), icechunk.Diff{
			NewArrays: []string{"/b"}, UpdatedArrays: []string{"/b"},
			UpdatedChunks: map[string][][]uint32{"/a": {{0}}, "/b": {{0}}},
		}},
		{"a deletion", at(s2), at(s3), icechunk.Diff{
			DeletedGroups: []string{"/tmp"}, UpdatedArrays: []string{"/b"},
			UpdatedChunks: map[string][][]uint32{"/a": {{0}}, "/b": {{0}}},
		}},
		// Both arrays at /a are listed. Upstream lists the chunks of one of
		// them, whichever its hash map gives last: [[1]] or [[0]].
		{"an array replaced", at(s3), at(s5), icechunk.Diff{
			NewArrays: []string{"/a"}, DeletedArrays: []string{"/a"},
			UpdatedChunks: map[string][][]uint32{"/a": {{0}, {1}}},
		}},
		// The first /a is in neither snapshot, nor are the chunks c1 and
		// c4 wrote to it.
		{"the whole history", at(s0), icechunk.AtBranch("main"), icechunk.Diff{
			NewGroups: []string{"/", "/g"}, NewArrays: []string{"/a", "/b"}, UpdatedArrays: []string{"/b"},
			UpdatedChunks: map[string][][]uint32{"/a": {{0}}, "/b": {{0}}},
		}},
		{"another branch", at(s1), icechunk.AtBranch("side"), icechunk.Diff{
			NewGroups: []string{"/tmp"}, NewArrays: []string{"/b"},
			UpdatedChunks: map[string][][]uint32{"/a": {{0}}},
		}},
	} {
		got, err := repo.Diff(ctx, c.from, c.to)
		if err != nil {
			t.Errorf("%s: %v", c.name, err)
			continue
		}
		if !reflect.DeepEqual(got, c.want) {
			t.Errorf("%s:\n got %+v\nwant %+v", c.name, got, c.want)
		}
		if got.IsEmpty() {
			t.Errorf("%s: empty", c.name)
		}
	}

	for _, c := range []struct {
		name     string
		from, to icechunk.Version
		want     error
	}{
		{"the same snapshot", at(s3), at(s3), icechunk.ErrNotAncestor},
		{"the same branch", icechunk.AtBranch("main"), icechunk.AtBranch("main"), icechunk.ErrNotAncestor},
		{"backwards", at(s3), at(s1), icechunk.ErrNotAncestor},
		{"to another branch", at(s3), at(s6), icechunk.ErrNotAncestor},
		{"from a missing branch", icechunk.AtBranch("nope"), icechunk.AtBranch("main"), icechunk.ErrRefNotFound},
		{"to a missing tag", at(s0), icechunk.AtTag("nope"), icechunk.ErrRefNotFound},
		{"from a missing snapshot", at(icechunk.SnapshotID{1}), icechunk.AtBranch("main"), icechunk.ErrSnapshotNotFound},
	} {
		if _, err := repo.Diff(ctx, c.from, c.to); !errors.Is(err, c.want) {
			t.Errorf("%s: err = %v, want %v", c.name, err, c.want)
		}
	}
}

// Diff reads the repo info file, transaction logs and the two snapshots,
// and no manifest or chunk.
func TestDiffReadsOnlyLogs(t *testing.T) {
	ctx := context.Background()
	st := &recordingStorage{Storage: storage.NewLocal("testdata/upstream/test-repo-v2")}
	repo, err := icechunk.Open(ctx, st, &icechunk.Options{CacheBytes: -1})
	if err != nil {
		t.Fatal(err)
	}
	st.reset()
	d, err := repo.Diff(ctx, icechunk.AtSnapshot(icechunk.InitialSnapshotID), icechunk.AtBranch("main"))
	if err != nil {
		t.Fatal(err)
	}
	if len(d.UpdatedChunks) == 0 {
		t.Fatal("no chunks written on main")
	}
	kinds := map[string]int{}
	for _, k := range st.keys {
		kind, _, _ := strings.Cut(k, "/")
		kinds[kind]++
	}
	if want := map[string]int{"repo": 1, "transactions": 3, "snapshots": 2}; !reflect.DeepEqual(kinds, want) {
		t.Errorf("read %v, want %v: %q", kinds, want, st.keys)
	}
}

type recordingStorage struct {
	storage.Storage
	mu   sync.Mutex
	keys []string
}

func (r *recordingStorage) Get(ctx context.Context, key string, opts *storage.GetOptions) ([]byte, error) {
	r.mu.Lock()
	r.keys = append(r.keys, key)
	r.mu.Unlock()
	return r.Storage.Get(ctx, key, opts)
}

func (r *recordingStorage) reset() {
	r.mu.Lock()
	r.keys = nil
	r.mu.Unlock()
}

// As upstream, a diff skips the missing logs of ancestors that expiration
// pruned (garbage collection before icechunk 2.1.0 deleted them), and fails
// on any other missing log.
func TestDiffMissingLogs(t *testing.T) {
	ctx := context.Background()
	dir := t.TempDir()
	if err := os.CopyFS(dir, os.DirFS("testdata/upstream/expire-repo-v2-by-working-copy")); err != nil {
		t.Fatal(err)
	}
	repo, err := icechunk.Open(ctx, storage.NewLocal(dir), nil)
	if err != nil {
		t.Fatal(err)
	}
	from, to := icechunk.AtSnapshot(icechunk.InitialSnapshotID), icechunk.AtBranch("main")
	whole, err := repo.Diff(ctx, from, to)
	if err != nil {
		t.Fatal(err)
	}
	tip, err := repo.LookupBranch(ctx, "main")
	if err != nil {
		t.Fatal(err)
	}
	pruned := icechunk.PrunedLogsFor(t, dir, tip)
	if len(pruned) == 0 {
		t.Fatal("the fixture has no pruned logs on main")
	}
	for _, id := range pruned {
		if err := os.Remove(filepath.Join(dir, "transactions", id)); err != nil {
			t.Fatal(err)
		}
	}
	partial, err := repo.Diff(ctx, from, to)
	if err != nil {
		t.Fatalf("pruned logs missing: %v", err)
	}
	if reflect.DeepEqual(partial, whole) {
		t.Error("the pruned logs changed nothing")
	}
	if err := os.Remove(filepath.Join(dir, "transactions", tip.String())); err != nil {
		t.Fatal(err)
	}
	if _, err := repo.Diff(ctx, from, to); !errors.Is(err, storage.ErrNotFound) {
		t.Errorf("the tip's log missing: %v", err)
	}
}

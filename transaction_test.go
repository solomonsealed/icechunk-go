package icechunk_test

import (
	"context"
	"errors"
	"slices"
	"strings"
	"testing"

	icechunk "github.com/solomonsealed/icechunk-go"
	"github.com/solomonsealed/icechunk-go/storage"
)

func TestTransaction(t *testing.T) {
	ctx := context.Background()
	st := storage.NewMemory(nil)
	repo, err := icechunk.Create(ctx, st, nil)
	if err != nil {
		t.Fatal(err)
	}
	tip := func() icechunk.SnapshotID {
		t.Helper()
		id, err := repo.LookupBranch(ctx, "main")
		if err != nil {
			t.Fatal(err)
		}
		return id
	}
	put := func(s *icechunk.Session, path string, vals ...int32) error {
		if _, err := s.Node(path); errors.Is(err, icechunk.ErrNodeNotFound) {
			if err := s.SetMetadata(ctx, path, int32Array([]uint64{2}, []uint64{2})); err != nil {
				return err
			}
		}
		return s.SetChunk(ctx, path, []uint32{0}, int32Bytes(vals...))
	}
	calls := 0 // of the functions write returns
	write := func(path string, vals ...int32) func(s *icechunk.Session) error {
		return func(s *icechunk.Session) error {
			calls++
			if !s.Writable() || s.Branch() != "main" {
				t.Errorf("fn got a session on %q, writable %t", s.Branch(), s.Writable())
			}
			return put(s, path, vals...)
		}
	}

	// Committed with the message and options.
	id, err := repo.Transaction(ctx, "main", "first", write("/a", 1, 2), &icechunk.CommitOptions{Metadata: map[string]any{"by": "test"}})
	if err != nil || calls != 1 {
		t.Fatalf("Transaction: %v, %d calls", err, calls)
	}
	if tip() != id {
		t.Errorf("main at %s, committed %s", tip(), id)
	}
	snap, err := repo.Snapshot(ctx, id)
	if err != nil {
		t.Fatal(err)
	}
	md, _ := snap.Metadata()
	if snap.Message() != "first" || md["by"] != "test" {
		t.Errorf("commit %q %v", snap.Message(), md)
	}
	s, _ := repo.ReadonlySession(ctx, icechunk.AtBranch("main"))
	if got := readInt32s(t, s, "/a"); !slices.Equal(got, []int32{1, 2}) {
		t.Errorf("committed %v", got)
	}

	// fn fails: nothing is committed, and its error comes back as is.
	calls = 0
	boom := errors.New("boom")
	_, err = repo.Transaction(ctx, "main", "failed", func(s *icechunk.Session) error {
		if err := write("/a", 9, 9)(s); err != nil {
			return err
		}
		return boom
	}, nil)
	if err != boom || calls != 1 || tip() != id {
		t.Errorf("fn failing: %v, %d calls, main at %s", err, calls, tip())
	}

	// No changes, as Commit.
	calls = 0
	if _, err := repo.Transaction(ctx, "main", "empty", func(*icechunk.Session) error { calls++; return nil }, nil); !errors.Is(err, icechunk.ErrNoChanges) || calls != 1 {
		t.Errorf("no changes: %v, %d calls", err, calls)
	}
	empty, err := repo.Transaction(ctx, "main", "empty", func(*icechunk.Session) error { return nil }, &icechunk.CommitOptions{AllowEmpty: true})
	if err != nil || tip() != empty {
		t.Errorf("allowed empty: %v", err)
	}

	// A missing branch: fn is not called.
	calls = 0
	if _, err := repo.Transaction(ctx, "nope", "m", write("/a", 1, 1), nil); !errors.Is(err, icechunk.ErrRefNotFound) || calls != 0 {
		t.Errorf("missing branch: %v, %d calls", err, calls)
	}

	// Another commit moves the branch while fn runs: a *ConflictError, and
	// fn is not called again.
	other := func(path string) {
		t.Helper()
		o, err := repo.WritableSession(ctx, "main")
		if err != nil {
			t.Fatal(err)
		}
		if err := put(o, path, 5, 5); err != nil {
			t.Fatal(err)
		}
		if _, err := o.Commit(ctx, "other", nil); err != nil {
			t.Fatal(err)
		}
	}
	calls = 0
	_, err = repo.Transaction(ctx, "main", "conflicting", func(s *icechunk.Session) error {
		if err := write("/b", 3, 4)(s); err != nil {
			return err
		}
		other("/c")
		return nil
	}, nil)
	var conflict *icechunk.ConflictError
	if !errors.As(err, &conflict) || calls != 1 {
		t.Errorf("branch moved: %v, %d calls", err, calls)
	}

	// With Rebase, the commit is re-applied on the new tip, still without
	// calling fn again.
	calls = 0
	rebased, err := repo.Transaction(ctx, "main", "rebased", func(s *icechunk.Session) error {
		if err := write("/d", 6, 7)(s); err != nil {
			return err
		}
		other("/e")
		return nil
	}, &icechunk.CommitOptions{Rebase: true})
	if err != nil || calls != 1 || tip() != rebased {
		t.Fatalf("rebased: %v, %d calls", err, calls)
	}
	s, _ = repo.ReadonlySession(ctx, icechunk.AtBranch("main"))
	for path, want := range map[string][]int32{"/a": {1, 2}, "/c": {5, 5}, "/d": {6, 7}, "/e": {5, 5}} {
		if got := readInt32s(t, s, path); !slices.Equal(got, want) {
			t.Errorf("%s = %v, want %v", path, got, want)
		}
	}
	if _, err := s.Node("/b"); !errors.Is(err, icechunk.ErrNodeNotFound) {
		t.Errorf("/b of the conflicting transaction: %v", err)
	}
}

// The chunks of a transaction that fails stay in storage, unreferenced.
func TestTransactionLeavesUploads(t *testing.T) {
	ctx := context.Background()
	st := storage.NewMemory(nil)
	repo, err := icechunk.Create(ctx, st, nil)
	if err != nil {
		t.Fatal(err)
	}
	before, _ := repo.LookupBranch(ctx, "main")
	boom := errors.New("boom")
	_, err = repo.Transaction(ctx, "main", "m", func(s *icechunk.Session) error {
		if err := s.SetMetadata(ctx, "/big", int32Array([]uint64{1000}, []uint64{1000})); err != nil {
			return err
		}
		if err := s.SetChunk(ctx, "/big", []uint32{0}, int32Bytes(make([]int32, 1000)...)); err != nil {
			return err
		}
		return boom
	}, nil)
	if err != boom {
		t.Fatalf("err = %v", err)
	}
	if after, _ := repo.LookupBranch(ctx, "main"); after != before {
		t.Error("the branch moved")
	}
	keys, err := st.List(ctx, "")
	if err != nil {
		t.Fatal(err)
	}
	chunks := 0
	for _, k := range keys {
		if strings.HasPrefix(k, "chunks/") {
			chunks++
		}
	}
	if chunks != 1 {
		t.Errorf("%d chunk objects in %q", chunks, keys)
	}
}

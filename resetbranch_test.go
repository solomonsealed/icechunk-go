package icechunk

import (
	"bytes"
	"context"
	"errors"
	"testing"

	"github.com/solomonsealed/icechunk-go/storage"
)

// resetRepo commits c1 on main, branches scratch from it, and commits
// staged on scratch: the start of landing a scratch branch on main.
func resetRepo(t *testing.T, st storage.Storage) (r *Repository, c1, staged SnapshotID) {
	t.Helper()
	ctx := context.Background()
	r, err := Create(ctx, st, nil)
	if err != nil {
		t.Fatal(err)
	}
	c1 = resetCommit(t, r, "main", "/")
	if err := r.CreateBranch(ctx, "scratch", c1); err != nil {
		t.Fatal(err)
	}
	return r, c1, resetCommit(t, r, "scratch", "/staged")
}

// resetCommit creates the group at path on branch and commits it.
func resetCommit(t *testing.T, r *Repository, branch, path string) SnapshotID {
	t.Helper()
	ctx := context.Background()
	s, err := r.WritableSession(ctx, branch)
	if err != nil {
		t.Fatal(err)
	}
	if err := s.CreateGroup(ctx, path, nil); err != nil {
		t.Fatal(err)
	}
	id, err := s.Commit(ctx, path, nil)
	if err != nil {
		t.Fatal(err)
	}
	return id
}

func wantResetConflict(t *testing.T, err error, expected, actual SnapshotID) {
	t.Helper()
	var conflict *ConflictError
	if !errors.As(err, &conflict) || !errors.Is(err, ErrConflict) {
		t.Fatalf("reset of a branch that moved: %v, want a *ConflictError", err)
	}
	if conflict.Branch != "main" || conflict.Expected != expected || conflict.Actual != actual {
		t.Errorf("conflict = %+v, want branch main, expected %s, actual %s", conflict, expected, actual)
	}
}

// Landing a scratch branch on main with ResetBranch drops a commit made on
// main meanwhile. ResetBranchFrom, given the snapshot main was at when the
// scratch branch was made, refuses instead, as upstream's reset_branch with
// from_snapshot_id, and changes nothing.
func TestResetBranchFromRefusesMovedBranch(t *testing.T) {
	ctx := context.Background()
	mem := storage.NewMemory(nil)
	r, c1, staged := resetRepo(t, mem)
	newer := resetCommit(t, r, "main", "/newer")

	before, _, _ := mem.GetVersion(ctx, repoInfoPath)
	wantResetConflict(t, r.ResetBranchFrom(ctx, "main", staged, c1), c1, newer)
	if after, _, _ := mem.GetVersion(ctx, repoInfoPath); !bytes.Equal(after, before) {
		t.Error("the refused reset changed the repo info file")
	}
	if tip, err := r.LookupBranch(ctx, "main"); err != nil || tip != newer {
		t.Errorf("main is at %v after the refusal (%v), want %s", tip, err, newer)
	}

	// Given where main is, it resets main, as ResetBranch does.
	if err := r.ResetBranchFrom(ctx, "main", staged, newer); err != nil {
		t.Fatal(err)
	}
	if tip, err := r.LookupBranch(ctx, "main"); err != nil || tip != staged {
		t.Errorf("main is at %v (%v), want %s", tip, err, staged)
	}
	info, err := r.RepoInfo(ctx)
	if err != nil {
		t.Fatal(err)
	}
	if u := info.Updates[0]; u.Kind != "BranchReset" || u.Name != "main" || u.PreviousSnapshotID != newer {
		t.Errorf("last update = %+v, want main's reset from %s", u, newer)
	}
}

// A commit that lands on main between the reset reading the repo info file
// and replacing it: ResetBranch drops it, and ResetBranchFrom, which checks
// main again in the file it would replace, refuses.
func TestResetBranchFromConcurrentCommit(t *testing.T) {
	ctx := context.Background()
	for _, guarded := range []bool{false, true} {
		mem := storage.NewMemory(nil)
		rival, c1, staged := resetRepo(t, mem)
		st := &hookStore{Memory: mem}
		r, err := Open(ctx, st, nil)
		if err != nil {
			t.Fatal(err)
		}
		var newer SnapshotID
		st.beforePut = func(key string) {
			if key == repoInfoPath && newer == (SnapshotID{}) {
				newer = resetCommit(t, rival, "main", "/newer")
			}
		}
		if guarded {
			err = r.ResetBranchFrom(ctx, "main", staged, c1)
		} else {
			err = r.ResetBranch(ctx, "main", staged)
		}
		if newer == (SnapshotID{}) {
			t.Fatal("the rival commit did not land during the reset")
		}
		tip, lookupErr := rival.LookupBranch(ctx, "main")
		if lookupErr != nil {
			t.Fatal(lookupErr)
		}
		if !guarded {
			if err != nil || tip != staged {
				t.Fatalf("ResetBranch: %v, main at %s, want it at %s", err, tip, staged)
			}
			continue // the rival's commit is gone from main
		}
		wantResetConflict(t, err, c1, newer)
		if tip != newer {
			t.Errorf("main is at %s after the refusal, want the rival's commit %s", tip, newer)
		}
	}
}

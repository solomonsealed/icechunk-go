package icechunk

import (
	"context"
	"errors"
	"os"
	"path/filepath"
	"testing"

	"github.com/solomonsealed/icechunk-go/internal/fbs"
	"github.com/solomonsealed/icechunk-go/internal/format"
	"github.com/solomonsealed/icechunk-go/storage"
)

// reparentV1 makes parent the parent of snapshot id in the spec v1
// repository at dir, by rewriting the snapshot's file.
func reparentV1(t *testing.T, dir string, id, parent SnapshotID) {
	t.Helper()
	path := filepath.Join(dir, "snapshots", id.String())
	raw, err := os.ReadFile(path)
	if err != nil {
		t.Fatal(err)
	}
	h, buf, err := format.Decode(raw, format.FileTypeSnapshot, 0)
	if err != nil {
		t.Fatal(err)
	}
	p := fbs.GetRootAsSnapshot(buf, 0).ParentId(nil)
	if p == nil {
		t.Fatalf("snapshot %s has no parent to replace", id)
	}
	copy(p.Bytes(), parent[:])
	if raw, err = format.Encode(format.FileTypeSnapshot, h.SpecVersion, buf); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(path, raw, 0o644); err != nil {
		t.Fatal(err)
	}
}

// A spec v1 repository has no repo info file: each snapshot names its
// parent. Parents that form a cycle end an ancestry with an error once
// each snapshot of it was visited, as they do on spec v2
// (TestSnapshotParentCycles).
func TestV1SnapshotParentCycles(t *testing.T) {
	ctx := context.Background()
	open := func(dir string) *Repository {
		t.Helper()
		r, err := Open(ctx, storage.NewLocal(dir), nil)
		if err != nil {
			t.Fatal(err)
		}
		if r.spec != 1 {
			t.Fatalf("spec version %d, want 1", r.spec)
		}
		return r
	}
	var history []SnapshotID
	for si, err := range open("testdata/upstream/test-repo-v1").Ancestry(ctx, AtBranch("main")) {
		if err != nil {
			t.Fatal(err)
		}
		history = append(history, si.ID)
	}
	if len(history) < 3 {
		t.Fatalf("the fixture's main branch has %d snapshots, too few for a cycle of two", len(history))
	}
	for _, tc := range []struct {
		name          string
		child, parent SnapshotID
		visited       int
	}{
		{"a snapshot that is its own parent", history[0], history[0], 1},
		{"two snapshots that name each other", history[1], history[0], 2},
	} {
		t.Run(tc.name, func(t *testing.T) {
			dir := t.TempDir()
			if err := os.CopyFS(dir, os.DirFS("testdata/upstream/test-repo-v1")); err != nil {
				t.Fatal(err)
			}
			reparentV1(t, dir, tc.child, tc.parent)
			var seen []SnapshotID
			var last error
			for si, err := range open(dir).Ancestry(ctx, AtBranch("main")) {
				if last = err; err != nil {
					break
				}
				if seen = append(seen, si.ID); len(seen) > 2*len(history) {
					t.Fatal("the ancestry of a parent cycle does not end")
				}
			}
			if !errors.Is(last, ErrFormat) || len(seen) != tc.visited {
				t.Errorf("ancestry over a cycle: %d snapshots, then %v; want %d and ErrFormat", len(seen), last, tc.visited)
			}
		})
	}
}

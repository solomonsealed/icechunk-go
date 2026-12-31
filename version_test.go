package icechunk

import (
	"context"
	"errors"
	"fmt"
	"os"
	"reflect"
	"slices"
	"testing"

	"github.com/solomonsealed/icechunk-go/storage"
)

// AtRef selects a branch before a tag, and a tag before a snapshot id.
func TestAtRef(t *testing.T) {
	ctx := context.Background()
	v2, _, _ := flagRepo(t)
	// The package does not write spec v1: put the files of its refs.
	dir := t.TempDir()
	if err := os.CopyFS(dir, os.DirFS("testdata/upstream/test-repo-v1")); err != nil {
		t.Fatal(err)
	}
	st := storage.NewLocal(dir)
	v1, err := Open(ctx, st, nil)
	if err != nil {
		t.Fatal(err)
	}
	put := func(key func(name string) string) func(context.Context, string, SnapshotID) error {
		return func(ctx context.Context, name string, id SnapshotID) error {
			_, err := st.Put(ctx, key(name), fmt.Appendf(nil, `{"snapshot":%q}`, id), nil)
			return err
		}
	}
	for _, c := range []struct {
		name        string
		r           *Repository
		branch, tag func(ctx context.Context, name string, id SnapshotID) error
	}{
		{"spec v2", v2, v2.CreateBranch, v2.CreateTag},
		{"spec v1", v1, put(v1BranchKey), put(v1TagKey)},
	} {
		t.Run(c.name, func(t *testing.T) {
			var history []SnapshotID
			for si, err := range c.r.Ancestry(ctx, AtRef("main")) {
				if err != nil {
					t.Fatal(err)
				}
				history = append(history, si.ID)
			}
			tip, parent := history[0], history[1]
			for _, err := range []error{
				c.branch(ctx, "both", tip), c.tag(ctx, "both", parent),
				c.tag(ctx, "tag", tip),
				c.tag(ctx, tip.String(), parent), // a tag named as a snapshot id
			} {
				if err != nil {
					t.Fatal(err)
				}
			}
			for name, want := range map[string]SnapshotID{"both": tip, "tag": tip, tip.String(): parent, parent.String(): parent} {
				s, err := c.r.ReadonlySession(ctx, AtRef(name))
				if err != nil {
					t.Errorf("%s: %v", name, err)
				} else if s.SnapshotID() != want {
					t.Errorf("%s is snapshot %s, want %s", name, s.SnapshotID(), want)
				}
			}
			for name, want := range map[string]error{"none": ErrRefNotFound, SnapshotID{1}.String(): ErrSnapshotNotFound} {
				if _, err := c.r.ReadonlySession(ctx, AtRef(name)); !errors.Is(err, want) {
					t.Errorf("%s: %v, want %v", name, err, want)
				}
			}
			want, err := c.r.Diff(ctx, AtSnapshot(parent), AtBranch("main"))
			if err != nil {
				t.Fatal(err)
			}
			if d, err := c.r.Diff(ctx, AtRef(parent.String()), AtRef("tag")); err != nil || !reflect.DeepEqual(d, want) {
				t.Errorf("diff: %+v, %v, want %+v", d, err, want)
			}
		})
	}
}

// readHook is memory storage that calls afterRead after each read of the repo
// info file.
type readHook struct {
	*storage.Memory
	afterRead func()
}

func (s *readHook) Get(ctx context.Context, key string, opts *storage.GetOptions) ([]byte, error) {
	data, err := s.Memory.Get(ctx, key, opts)
	if key == repoInfoPath && s.afterRead != nil {
		s.afterRead()
	}
	return data, err
}

// The history of a branch comes from the read that finds its tip. A second read
// may not list that snapshot any more (#134).
func TestAncestryReadsRepoInfoOnce(t *testing.T) {
	ctx := context.Background()
	_, mem, c1 := flagRepo(t)
	st := &readHook{Memory: mem}
	r, err := Open(ctx, st, nil)
	if err != nil {
		t.Fatal(err)
	}
	reads := 0
	st.afterRead = func() {
		reads++
		// Somebody resets the branch, and collects the garbage.
		rewriteRepo(t, mem, func(doc *repoDoc) {
			doc.branches["main"] = InitialSnapshotID
			doc.snapshots = slices.DeleteFunc(doc.snapshots, func(s docSnapshot) bool { return s.id == c1 })
		})
	}
	var history []SnapshotID
	for si, err := range r.Ancestry(ctx, AtBranch("main")) {
		if err != nil {
			t.Fatalf("after %d reads: %v", reads, err)
		}
		history = append(history, si.ID)
	}
	if want := []SnapshotID{c1, InitialSnapshotID}; !slices.Equal(history, want) || reads != 1 {
		t.Errorf("%d reads give the history %v, want 1 and %v", reads, history, want)
	}
}

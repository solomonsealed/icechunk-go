package icechunk

import (
	"context"
	"encoding/binary"
	"errors"
	"slices"
	"strings"
	"testing"
	"time"

	flatbuffers "github.com/google/flatbuffers/go"

	"github.com/solomonsealed/icechunk-go/internal/fbs"
	"github.com/solomonsealed/icechunk-go/internal/format"
)

// As upstream since 2.4.0: an ancestry visits each snapshot at most once,
// so snapshot parents that form a cycle (in a malformed repo info file) end
// it with an error, and a rebase over them is a conflict; neither loops.
func TestSnapshotParentCycles(t *testing.T) {
	ctx := context.Background()
	r, st, c1 := flagRepo(t)
	based := flagSession(t, r) // on c1
	if err := based.CreateGroup(ctx, "/based", nil); err != nil {
		t.Fatal(err)
	}
	var tip SnapshotID
	for _, name := range []string{"/c2", "/c3"} {
		s := flagSession(t, r)
		if err := s.CreateGroup(ctx, name, nil); err != nil {
			t.Fatal(err)
		}
		id, err := s.Commit(ctx, name, nil)
		if err != nil {
			t.Fatal(err)
		}
		tip = id
	}
	// c3 → c2 → c3: the cycle leaves out c1 and the initial snapshot.
	rewriteRepo(t, st, func(doc *repoDoc) {
		i, _ := doc.snapshotIndex(tip)
		c2, _ := doc.snapshotIndex(*doc.snapshots[i].parent)
		doc.snapshots[c2].parent = &tip
	})
	r.Refresh()
	var seen []SnapshotID
	var last error
	for si, err := range r.Ancestry(ctx, AtBranch("main")) {
		if last = err; err != nil {
			break
		}
		if seen = append(seen, si.ID); len(seen) > 10 {
			t.Fatal("the ancestry of a parent cycle does not end")
		}
	}
	if !errors.Is(last, ErrFormat) || len(seen) != 4 {
		t.Errorf("ancestry over a cycle: %d snapshots, then %v; want 4 (one step per snapshot) and ErrFormat", len(seen), last)
	}
	// The history that is intact still reads.
	n := 0
	for _, err := range r.Ancestry(ctx, AtSnapshot(c1)) {
		if err != nil {
			t.Errorf("ancestry of c1: %v", err)
		}
		n++
	}
	if n != 2 {
		t.Errorf("ancestry of c1 has %d snapshots, want 2", n)
	}
	done := make(chan error, 1)
	go func() {
		_, err := based.Commit(ctx, "rebased over a cycle", &CommitOptions{Rebase: true})
		done <- err
	}()
	select {
	case err := <-done:
		if !errors.Is(err, ErrConflict) {
			t.Errorf("rebase over a cycle: %v, want ErrConflict", err)
		}
	case <-time.After(10 * time.Second):
		t.Fatal("the rebase over a parent cycle does not end")
	}
}

// As upstream since 2.4.0: an ops log entry for a status change that lacks
// the status (the schema does not require it) is malformed. The repository
// still opens and reads; nothing rewrites its repo info file.
func TestStatusChangeWithoutStatus(t *testing.T) {
	ctx := context.Background()
	r, st, c1 := flagRepo(t)
	if err := r.updateRepo(ctx, func(doc *repoDoc, backup string, now time.Time) error {
		doc.pushUpdate(docUpdate{typ: fbs.UpdateTypeRepoStatusChangedUpdate, status: doc.status,
			updatedAt: doc.nextUpdateTime(now)}, backup, doc.updatesLimit())
		return nil
	}); err != nil {
		t.Fatal(err)
	}
	raw, err := st.Get(ctx, repoInfoPath, nil)
	if err != nil {
		t.Fatal(err)
	}
	h, buf, err := format.Decode(raw, format.FileTypeRepoInfo)
	if err != nil {
		t.Fatal(err)
	}
	// Give the newest entry's payload a vtable without fields, so that it
	// has no status. The vtable is a new one at the end of the buffer: the
	// payload's own may be shared with other tables of the same layout
	// (a ref to the snapshot at index 0 is one).
	var up fbs.Update
	var payload flatbuffers.Table
	root := fbs.GetRootAsRepo(buf, 0)
	if !root.LatestUpdates(&up, 0) || up.UpdateTypeType() != fbs.UpdateTypeRepoStatusChangedUpdate || !up.UpdateType(&payload) {
		t.Fatal("the newest ops log entry is not the status change")
	}
	buf = slices.Clone(buf)
	for len(buf)%4 != 0 {
		buf = append(buf, 0)
	}
	vtable := len(buf)
	buf = binary.LittleEndian.AppendUint16(buf, 4) // the vtable's size: no field slots
	buf = binary.LittleEndian.AppendUint16(buf, 8) // the table's size
	binary.LittleEndian.PutUint32(buf[payload.Pos:], uint32(int32(payload.Pos)-int32(vtable)))
	malformed, err := format.Encode(format.FileTypeRepoInfo, h.SpecVersion, buf)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := parseRepoDoc(malformed); !errors.Is(err, ErrFormat) || !strings.Contains(err.Error(), "status change without a status") {
		t.Fatalf("strict parse of the malformed file: %v", err)
	}
	if _, err := st.Put(ctx, repoInfoPath, malformed, nil); err != nil {
		t.Fatal(err)
	}
	before := listFiles(t, st)

	opened, err := Open(ctx, st, nil)
	if err != nil {
		t.Fatalf("open: %v", err)
	}
	if tip, err := opened.LookupBranch(ctx, "main"); err != nil || tip != c1 {
		t.Errorf("main is at %v (%v), want %v", tip, err, c1)
	}
	if err := opened.CreateBranch(ctx, "b", c1); !errors.Is(err, ErrFormat) {
		t.Errorf("create branch: %v, want ErrFormat", err)
	}
	s, err := opened.WritableSession(ctx, "main")
	if err != nil {
		t.Fatalf("session: %v", err)
	}
	if err := s.CreateGroup(ctx, "/new", nil); err != nil {
		t.Fatal(err)
	}
	if _, err := s.Commit(ctx, "refused", nil); !errors.Is(err, ErrFormat) {
		t.Errorf("commit: %v, want ErrFormat", err)
	}
	after := listFiles(t, st)
	if tip, err := opened.LookupBranch(ctx, "main"); err != nil || tip != c1 {
		t.Errorf("main is at %v after the refusals (%v)", tip, err)
	}
	// The commit's own files are uploaded before the repo info update refuses.
	if slices.ContainsFunc(after, func(f string) bool {
		return !slices.Contains(before, f) && (f == repoInfoPath || strings.HasPrefix(f, overwrittenPrefix))
	}) {
		t.Errorf("the repo info file was rewritten or backed up: %v, then %v", before, after)
	}
}

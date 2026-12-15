package icechunk

import (
	"context"
	"errors"
	"slices"
	"testing"
	"time"
)

// As upstream's timestamp_after since 2.4.2: an ops log update that is not
// after the newest one goes one microsecond after it. The clock may not
// have moved (a coarse clock), may be inside the same microsecond, or may be
// behind. A newer update keeps its time. These are upstream's cases
// (test_update_timestamp_ordering).
func TestUpdateTimestampOrdering(t *testing.T) {
	const t0 = 1_000_000 // microseconds
	at := func(us int64) time.Time { return time.UnixMicro(us) }
	doc := &repoDoc{updates: []docUpdate{{updatedAt: t0}}}
	for _, c := range []struct {
		now  time.Time
		want uint64
	}{
		{at(t0), t0 + 1},
		{at(t0 + 1).Add(500 * time.Nanosecond), t0 + 2},
		{at(t0).Add(-500 * time.Millisecond), t0 + 3},
		{at(t0).Add(time.Second), t0 + 1_000_000},
	} {
		got := doc.nextUpdateTime(c.now)
		if got != c.want {
			t.Errorf("update at %d µs after an update at %d µs: dated %d, want %d", c.now.UnixMicro(), doc.updates[0].updatedAt, got, c.want)
		}
		doc.updates = append([]docUpdate{{updatedAt: got}}, doc.updates...)
	}
}

// As upstream since 2.4.2 (commit_after_parent_from_the_same_clock_tick): a
// commit on a parent dated ahead of the local clock is dated one microsecond
// after the parent, and its ops log entry one microsecond after the newest
// entry. A parent further ahead than the clock skew allowance is refused.
// Upstream refuses it too, once it finds that the new snapshot's date
// differs from the object store's clock by more than ten minutes.
func TestCommitAfterAParentFromTheFuture(t *testing.T) {
	ctx := context.Background()
	r, st, c1 := flagRepo(t)
	// futureParent moves main to a new, empty snapshot dated ahead by d,
	// and dates the newest ops log entry with it.
	futureParent := func(d time.Duration) uint64 {
		t.Helper()
		at := uint64(time.Now().Add(d).UnixMicro())
		id := randomID12()
		snap, err := encodeSnapshot(&snapshotSpec{id: id, flushedAt: at, message: "parent"})
		if err != nil {
			t.Fatal(err)
		}
		if _, err := st.Put(ctx, snapshotsPrefix+id.String(), snap, nil); err != nil {
			t.Fatal(err)
		}
		rewriteRepo(t, st, func(doc *repoDoc) {
			i, _ := doc.snapshotIndex(id)
			doc.snapshots = slices.Insert(doc.snapshots, i, docSnapshot{id: id, parent: &c1, flushedAt: at, message: "parent"})
			doc.branches["main"] = id
			doc.updates[0].updatedAt = at
		})
		r.Refresh()
		return at
	}
	commit := func() (SnapshotID, error) {
		t.Helper()
		s := flagSession(t, r)
		if err := s.CreateGroup(ctx, "/", nil); err != nil {
			t.Fatal(err)
		}
		return s.Commit(ctx, "child", nil)
	}

	parent := futureParent(5 * time.Second)
	child, err := commit()
	if err != nil {
		t.Fatal(err)
	}
	if err := r.CreateBranch(ctx, "b", child); err != nil {
		t.Fatal(err)
	}
	s, err := r.ReadonlySession(ctx, AtSnapshot(child))
	if err != nil {
		t.Fatal(err)
	}
	if got := uint64(s.Snapshot().FlushedAt().UnixMicro()); got != parent+1 {
		t.Errorf("child of a snapshot dated %d µs: dated %d", parent, got)
	}
	var got []string
	for u, err := range r.OpsLog(ctx) {
		if err != nil {
			t.Fatal(err)
		}
		if got = append(got, u.Kind); len(got) <= 2 {
			if want := parent + 3 - uint64(len(got)); uint64(u.UpdatedAt.UnixMicro()) != want {
				t.Errorf("ops log entry %d (%s), after an entry dated %d µs: dated %d, want %d", len(got)-1, u.Kind, parent, u.UpdatedAt.UnixMicro(), want)
			}
		}
	}
	if len(got) < 2 || got[0] != "BranchCreated" || got[1] != "NewCommit" {
		t.Errorf("ops log: %v, want BranchCreated and NewCommit first", got)
	}

	futureParent(maxClockSkew + time.Minute)
	if _, err := commit(); !errors.Is(err, ErrClockSkew) {
		t.Errorf("commit on a snapshot dated %s ahead: %v, want ErrClockSkew", maxClockSkew+time.Minute, err)
	}
}

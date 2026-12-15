package icechunk

import (
	"context"
	"fmt"
	"testing"
	"time"
)

var lockingGroup = []byte(`{"zarr_format":3,"node_type":"group","attributes":{}}`)

// within fails the test if f does not return within d: a deadlock.
func within(t *testing.T, d time.Duration, what string, f func() error) {
	t.Helper()
	done := make(chan error, 1)
	go func() { done <- f() }()
	select {
	case err := <-done:
		if err != nil {
			t.Fatalf("%s: %v", what, err)
		}
	case <-time.After(d):
		t.Fatalf("%s deadlocked", what)
	}
}

// Upstream 2.4.2 (#2624) fixed a deadlock in its store: a listing took the
// session's read lock twice, and a writer queued between the two waited for
// the first while the second waited for the writer. Go's sync.RWMutex makes
// a second read lock wait for a queued writer in the same way, so reads
// here must never take the session's lock while already holding it. These
// are upstream's test_list_with_concurrent_writer_does_not_deadlock, with
// the session's own writes as the writer.
func TestReadsWithConcurrentWriter(t *testing.T) {
	ctx := context.Background()
	r, _, _ := flagRepo(t)
	s := flagSession(t, r)
	for i := range 200 {
		if err := s.SetMetadata(ctx, fmt.Sprintf("/g%04d", i), lockingGroup); err != nil {
			t.Fatal(err)
		}
	}
	if err := s.SetChunk(ctx, "/x", []uint32{1}, make([]byte, 8)); err != nil {
		t.Fatal(err)
	}
	st := s.Store()
	stop, writes := make(chan struct{}), make(chan int)
	go func() {
		n := 0
		defer func() { writes <- n }()
		for {
			select {
			case <-stop:
				return
			default:
			}
			if err := s.SetMetadata(ctx, "/w", lockingGroup); err != nil {
				t.Error(err)
				return
			}
			n++
		}
	}()
	within(t, time.Minute, "reads with a concurrent writer", func() error {
		for range 500 {
			if _, err := st.ListDir(ctx, ""); err != nil {
				return err
			}
			if _, err := st.ListPrefix(ctx, ""); err != nil {
				return err
			}
			for _, err := range st.WalkKeys(ctx, "") {
				if err != nil {
					return err
				}
			}
			for _, key := range []string{"g0100/zarr.json", "x/c/0", "x/c/1"} {
				if _, err := st.Size(ctx, key); err != nil {
					return err
				}
				if _, err := st.Get(ctx, key); err != nil {
					return err
				}
			}
			for _, err := range s.ChunkRefs(ctx, "/x") {
				if err != nil {
					return err
				}
			}
		}
		return nil
	})
	close(stop)
	if n := <-writes; n == 0 {
		t.Error("the writer never wrote")
	}
}

// As upstream since 2.4.2 (test_as_bytes_with_held_read_guard): an open
// iterator holds no session lock while the loop body runs, so the body can
// write to the session.
func TestWritesInsideIterators(t *testing.T) {
	ctx := context.Background()
	r, _, _ := flagRepo(t)
	s := flagSession(t, r)
	if err := s.SetChunk(ctx, "/x", []uint32{1}, make([]byte, 8)); err != nil {
		t.Fatal(err)
	}
	within(t, 10*time.Second, "a write inside a ChunkRefs loop", func() error {
		for e, err := range s.ChunkRefs(ctx, "/x") {
			if err != nil {
				return err
			}
			if err := s.SetChunk(ctx, "/x", []uint32{e.Coords[0] + 2}, make([]byte, 8)); err != nil {
				return err
			}
		}
		return nil
	})
	within(t, 10*time.Second, "a write inside a WalkKeys loop", func() error {
		for _, err := range s.Store().WalkKeys(ctx, "") {
			if err != nil {
				return err
			}
			if err := s.Store().Set(ctx, "w/zarr.json", lockingGroup); err != nil {
				return err
			}
		}
		return nil
	})
}

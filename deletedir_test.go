package icechunk_test

import (
	"context"
	"errors"
	"slices"
	"testing"

	icechunk "github.com/solomonsealed/icechunk-go"
	"github.com/solomonsealed/icechunk-go/storage"
)

// TestStoreDeleteDir checks Store.DeleteDir and Session.DeleteNode against
// what upstream's store deletes, as icechunk-python 2.4.2 deleted it on
// the same hierarchy: a root group, an array a of 12×1 chunks, a group
// g/h, and orphans/x/child, a group whose parents were never written.
func TestStoreDeleteDir(t *testing.T) {
	ctx := context.Background()
	group := []byte(`{"zarr_format":3,"node_type":"group","attributes":{}}`)
	setup := func(t *testing.T) (*icechunk.Session, *icechunk.Store) {
		t.Helper()
		repo, err := icechunk.Create(ctx, storage.NewMemory(nil), nil)
		if err != nil {
			t.Fatal(err)
		}
		s, err := repo.WritableSession(ctx, "main")
		if err != nil {
			t.Fatal(err)
		}
		st := s.Store()
		if err := s.CreateGroup(ctx, "/", nil); err != nil {
			t.Fatal(err)
		}
		a := []byte(`{"zarr_format":3,"node_type":"array","shape":[12,2],"data_type":"int8",` +
			`"chunk_grid":{"name":"regular","configuration":{"chunk_shape":[1,2]}},` +
			`"chunk_key_encoding":{"name":"default","configuration":{"separator":"/"}},` +
			`"fill_value":0,"codecs":[{"name":"bytes"}],"attributes":{}}`)
		if err := st.Set(ctx, "a/zarr.json", a); err != nil {
			t.Fatal(err)
		}
		for i := range uint32(12) {
			if err := s.SetChunk(ctx, "/a", []uint32{i, 0}, []byte{1, 1}); err != nil {
				t.Fatal(err)
			}
		}
		if err := st.Set(ctx, "orphans/x/child/zarr.json", group); err != nil {
			t.Fatal(err)
		}
		if err := s.CreateGroup(ctx, "/g/h", nil); err != nil {
			t.Fatal(err)
		}
		return s, st
	}
	keys := func(t *testing.T, st *icechunk.Store) []string {
		t.Helper()
		k, err := st.ListPrefix(ctx, "")
		if err != nil {
			t.Fatal(err)
		}
		return k
	}
	deleted := func(before, after []string) []string {
		var out []string
		for _, k := range before {
			if !slices.Contains(after, k) {
				out = append(out, k)
			}
		}
		return out
	}
	chunks := []string{"a/c/0/0", "a/c/1/0", "a/c/10/0", "a/c/11/0", "a/c/2/0", "a/c/3/0", "a/c/4/0", "a/c/5/0", "a/c/6/0", "a/c/7/0", "a/c/8/0", "a/c/9/0"}
	everything := append(slices.Clone(chunks), "a/zarr.json", "g/h/zarr.json", "g/zarr.json", "orphans/x/child/zarr.json", "zarr.json")
	for _, c := range []struct {
		prefix string
		want   []string
	}{
		{"a/c/1", []string{"a/c/1/0"}}, // not a/c/10/0
		{"a/c/1/0", []string{"a/c/1/0"}},
		{"a/c", chunks},
		{"a/c/", chunks},
		{"/a/c/1/", []string{"a/c/1/0"}},
		{"a/x", nil},
		{"a", append(slices.Clone(chunks), "a/zarr.json")},
		{"orphans", nil}, // no node there, so nothing below it either
		{"orphans/x", nil},
		{"g", []string{"g/h/zarr.json", "g/zarr.json"}},
		{"nothing/here", nil},
		{"a/c/1/0/5", nil},
		{"", everything},
		{"a//c", nil}, // upstream takes empty and "." segments, which match nothing
		{"a/./c", nil},
	} {
		_, st := setup(t)
		before := keys(t, st)
		if err := st.DeleteDir(ctx, c.prefix); err != nil {
			t.Errorf("DeleteDir(%q): %v", c.prefix, err)
			continue
		}
		if got := deleted(before, keys(t, st)); !slices.Equal(got, c.want) {
			t.Errorf("DeleteDir(%q) deleted %q, want %q", c.prefix, got, c.want)
		}
	}

	s, st := setup(t)
	if err := st.DeleteDir(ctx, "../a"); !errors.Is(err, icechunk.ErrInvalidKey) {
		t.Errorf(`DeleteDir("../a"): %v`, err)
	}
	// Deleting a node that is not there deletes nothing below it either,
	// through the session or the store.
	before := keys(t, st)
	if err := s.DeleteNode(ctx, "/orphans"); err != nil {
		t.Fatal(err)
	}
	if err := st.Delete(ctx, "orphans/x/zarr.json"); err != nil {
		t.Fatal(err)
	}
	if got := deleted(before, keys(t, st)); len(got) != 0 {
		t.Errorf("deleting missing nodes deleted %q", got)
	}
	if _, err := s.Commit(ctx, "c", nil); err != nil {
		t.Fatal(err)
	}
	if err := st.DeleteDir(ctx, "nothing/here"); !errors.Is(err, icechunk.ErrReadOnlySession) {
		t.Errorf("DeleteDir after the commit: %v", err)
	}
}

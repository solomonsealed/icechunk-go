package icechunk

import (
	"context"
	"testing"
)

// A document passed to SetMetadata, or to the store as a zarr.json, is the
// caller's again once the call returns: the session keeps its own copy,
// for a node it creates and for one the snapshot holds, so that a caller
// that reuses its buffer does not change what is committed.
func TestSetMetadataKeepsItsOwnCopy(t *testing.T) {
	ctx := context.Background()
	group := func(note string) []byte {
		return []byte(`{"zarr_format":3,"node_type":"group","attributes":{"note":"` + note + `"}}`)
	}
	r, _, _ := flagRepo(t) // the snapshot holds the group /g and the array /x
	s := flagSession(t, r)
	want := map[string]string{}
	set := func(name, path string, doc []byte, call func([]byte) error) {
		t.Helper()
		want[path] = string(doc)
		if err := call(doc); err != nil {
			t.Fatalf("%s: %v", name, err)
		}
		for i := range doc {
			doc[i] = 'x' // the caller reuses its buffer
		}
	}
	st := s.Store()
	set("a committed array", "/x", flagArray(16), func(doc []byte) error { return s.SetMetadata(ctx, "/x", doc) })
	set("a committed group", "/g", group("changed"), func(doc []byte) error { return s.SetMetadata(ctx, "/g", doc) })
	set("a new array", "/new", flagArray(4), func(doc []byte) error { return s.SetMetadata(ctx, "/new", doc) })
	set("a new array, changed", "/new", flagArray(6), func(doc []byte) error { return s.SetMetadata(ctx, "/new", doc) })
	set("a new group", "/h", group("new"), func(doc []byte) error { return s.SetMetadata(ctx, "/h", doc) })
	set("the store", "/g/y", flagArray(2), func(doc []byte) error { return st.Set(ctx, "g/y/zarr.json", doc) })
	set("the store, if absent", "/g/z", flagArray(2), func(doc []byte) error { return st.SetIfNotExists(ctx, "g/z/zarr.json", doc) })

	check := func(when string, s *Session) {
		t.Helper()
		for path, doc := range want {
			n, err := s.Node(path)
			if err != nil {
				t.Errorf("%s: %s: %v", when, path, err)
			} else if string(n.ZarrMetadata) != doc {
				t.Errorf("%s: %s holds %.40q, want %.40q", when, path, n.ZarrMetadata, doc)
			}
		}
	}
	check("in the session", s)
	if _, err := s.Commit(ctx, "metadata", nil); err != nil {
		t.Fatal(err)
	}
	committed, err := r.ReadonlySession(ctx, AtBranch("main"))
	if err != nil {
		t.Fatal(err)
	}
	check("committed", committed)
}

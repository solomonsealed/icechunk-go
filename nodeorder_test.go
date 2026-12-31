package icechunk

import (
	"context"
	"io/fs"
	"slices"
	"strings"
	"testing"

	"github.com/solomonsealed/icechunk-go/storage"
)

// icechunk-python 0.2.0 to 1.1.2 ordered the nodes of a snapshot name by name,
// so that /a/b came before /a-b. Every node is found in such a snapshot, and
// listed in the order of its path. No icechunk-python finds all of them.
func TestNodesInTheOrderOfOldVersions(t *testing.T) {
	ctx := context.Background()
	paths := []string{"/", "/a", "/a b", "/a+", "/a-b", "/a-b/t", "/a-b/t.2m", "/a.b", "/a/b", "/a/b-c", "/a/b/c", "/a/b/t", "/a/b/t.2m", "/a0", "/ab", "/b", "/b/x", "/b/x.1", "/b/x/y"}
	st := storage.NewMemory(nil)
	r, err := Create(ctx, st, nil)
	if err != nil {
		t.Fatal(err)
	}
	id, err := r.Transaction(ctx, "main", "nodes", func(s *Session) error {
		for _, p := range paths {
			if err := s.SetMetadata(ctx, p, []byte(`{"zarr_format":3,"node_type":"group"}`)); err != nil {
				return err
			}
		}
		return nil
	}, nil)
	if err != nil {
		t.Fatal(err)
	}
	snap, err := r.Snapshot(ctx, id)
	if err != nil {
		t.Fatal(err)
	}
	nodes, err := snap.Nodes()
	if err != nil {
		t.Fatal(err)
	}
	slices.SortFunc(nodes, func(a, b *Node) int {
		return slices.Compare(strings.Split(a.Path, "/"), strings.Split(b.Path, "/"))
	})
	raw, err := encodeSnapshot(&snapshotSpec{id: id, message: "nodes", nodes: nodes})
	if err != nil {
		t.Fatal(err)
	}
	if _, err := st.Put(ctx, snapshotsPrefix+id.String(), raw, nil); err != nil {
		t.Fatal(err)
	}

	if r, err = Open(ctx, st, nil); err != nil {
		t.Fatal(err)
	}
	s, err := r.ReadonlySession(ctx, AtBranch("main"))
	if err != nil {
		t.Fatal(err)
	}
	if nodes, err = s.Nodes(); err != nil {
		t.Fatal(err)
	}
	var got []string
	for _, n := range nodes {
		got = append(got, n.Path)
	}
	if !slices.Equal(got, paths) {
		t.Errorf("Nodes = %q", got)
	}
	for i, p := range paths {
		if n, err := s.Node(p); err != nil || n.ID != nodes[i].ID {
			t.Errorf("Node(%q) = %v, %v", p, n, err)
		}
	}
	for p, want := range map[string][]string{
		"":    {"a", "a b", "a+", "a-b", "a.b", "a0", "ab", "b", "zarr.json"},
		"a":   {"b", "b-c", "zarr.json"},
		"a-b": {"t", "t.2m", "zarr.json"},
		"a/b": {"c", "t", "t.2m", "zarr.json"},
		"b":   {"x", "x.1", "zarr.json"},
		"b/x": {"y", "zarr.json"},
	} {
		if names, err := s.Store().ListDir(ctx, p); err != nil || !slices.Equal(names, want) {
			t.Errorf("ListDir(%q) = %q, %v; want %q", p, names, err, want)
		}
	}
	fsys, err := s.FS(ctx)
	if err != nil {
		t.Fatal(err)
	}
	files := 0
	err = fs.WalkDir(fsys, ".", func(name string, d fs.DirEntry, err error) error {
		if err == nil && !d.IsDir() {
			files++
			_, err = fs.ReadFile(fsys, name)
		}
		return err
	})
	if files != len(paths) || err != nil {
		t.Errorf("the file system has %d files of %d, %v", files, len(paths), err)
	}
}

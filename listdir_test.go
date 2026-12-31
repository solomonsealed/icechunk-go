package icechunk_test

import (
	"cmp"
	"context"
	"errors"
	"fmt"
	"maps"
	"math/rand/v2"
	"slices"
	"strings"
	"testing"

	icechunk "github.com/solomonsealed/icechunk-go"
	"github.com/solomonsealed/icechunk-go/storage"
)

// TestStoreListDir checks Store.ListDir for an array at the root, an array
// below it and groups, as upstream's list_dir lists them: a group's
// zarr.json and members, an array's "c" and zarr.json, and the next
// segment of the chunk keys below a prefix inside them, also for an array
// at the root (#85). Every listing matches the keys WalkKeys yields.
func TestStoreListDir(t *testing.T) {
	ctx := context.Background()
	// 4×4 int8 in 2×2 chunks of 4 bytes, keys "c/<i>/<j>".
	array := []byte(`{"zarr_format":3,"node_type":"array","shape":[4,4],"data_type":"int8",` +
		`"chunk_grid":{"name":"regular","configuration":{"chunk_shape":[2,2]}},` +
		`"chunk_key_encoding":{"name":"default","configuration":{"separator":"/"}},` +
		`"fill_value":0,"codecs":[{"name":"bytes"}],"attributes":{}}`)
	chunks := func(t *testing.T, s *icechunk.Session, path string) {
		t.Helper()
		for _, c := range [][]uint32{{0, 1}, {1, 0}, {1, 1}} {
			if err := s.SetChunk(ctx, path, c, []byte{1, 2, 3, 4}); err != nil {
				t.Fatal(err)
			}
		}
	}
	for _, tc := range []struct {
		name  string
		setup func(t *testing.T, s *icechunk.Session)
		want  map[string][]string // ListDir(prefix)
	}{{
		name: "root array",
		setup: func(t *testing.T, s *icechunk.Session) {
			if err := s.SetMetadata(ctx, "/", array); err != nil {
				t.Fatal(err)
			}
			chunks(t, s, "/")
		},
		want: map[string][]string{
			"":      {"c", "zarr.json"},
			"c":     {"0", "1"},
			"c/":    {"0", "1"},
			"/c/":   {"0", "1"},
			"c/0":   {"1"},
			"c/1/":  {"0", "1"},
			"c/0/1": nil, // a chunk key
			"c/2":   nil,
			"x":     nil,
		},
	}, {
		name: "nested array",
		setup: func(t *testing.T, s *icechunk.Session) {
			if err := s.CreateNode(ctx, "/a", array); err != nil {
				t.Fatal(err)
			}
			chunks(t, s, "/a")
		},
		want: map[string][]string{
			"":        {"a", "zarr.json"},
			"a":       {"c", "zarr.json"},
			"a/c":     {"0", "1"},
			"a/c/0":   {"1"},
			"a/c/1/":  {"0", "1"},
			"a/c/0/1": nil,
			"c":       nil, // the root is a group
			"a/x":     nil,
		},
	}, {
		name: "groups",
		setup: func(t *testing.T, s *icechunk.Session) {
			if err := s.CreateGroup(ctx, "/g/h", nil); err != nil {
				t.Fatal(err)
			}
			if err := s.CreateNode(ctx, "/g/b", array); err != nil {
				t.Fatal(err)
			}
		},
		want: map[string][]string{
			"":      {"g", "zarr.json"},
			"g":     {"b", "h", "zarr.json"},
			"g/h":   {"zarr.json"},
			"g/b":   {"c", "zarr.json"}, // without chunks, as upstream
			"g/b/c": nil,
			"g/x":   nil,
			"c":     nil,
		},
	}} {
		t.Run(tc.name, func(t *testing.T) {
			repo, err := icechunk.Create(ctx, storage.NewMemory(nil), nil)
			if err != nil {
				t.Fatal(err)
			}
			s, err := repo.WritableSession(ctx, "main")
			if err != nil {
				t.Fatal(err)
			}
			tc.setup(t, s)
			check := func(t *testing.T, st *icechunk.Store) {
				t.Helper()
				for p, want := range tc.want {
					if got, err := st.ListDir(ctx, p); err != nil || !slices.Equal(got, want) {
						t.Errorf("ListDir(%q) = %q, %v; want %q", p, got, err, want)
					}
				}
				// Each prefix of a key lists the names that follow it in
				// the keys, except that an array always lists "c".
				keys := walk(t, st, "")
				prefixes := map[string]bool{}
				for _, k := range keys {
					for i := range len(k) {
						if i == 0 || k[i-1] == '/' {
							prefixes[k[:i]] = true
						}
					}
				}
				for p := range prefixes {
					want := dirNames(keys, p)
					if n, err := st.Session().Node("/" + strings.Trim(p, "/")); err == nil && n.Type == icechunk.ArrayNode {
						want = []string{"c", "zarr.json"}
					}
					if got, err := st.ListDir(ctx, p); err != nil || !slices.Equal(got, want) {
						t.Errorf("ListDir(%q) = %q, %v; keys %q", p, got, err, keys)
					}
				}
			}
			check(t, s.Store())
			if _, err := s.Commit(ctx, tc.name, nil); err != nil {
				t.Fatal(err)
			}
			r, err := repo.ReadonlySession(ctx, icechunk.AtBranch("main"))
			if err != nil {
				t.Fatal(err)
			}
			check(t, r.Store())
		})
	}
}

// dirNames lists the names directly below prefix p (empty, or ending in
// "/") in sorted keys.
func dirNames(keys []string, p string) []string {
	var out []string
	for _, k := range keys {
		rest, ok := strings.CutPrefix(k, p)
		if !ok {
			continue
		}
		name, _, _ := strings.Cut(rest, "/")
		if !slices.Contains(out, name) {
			out = append(out, name)
		}
	}
	slices.Sort(out)
	return out
}

// ListDir, ListPrefix, WalkKeys and DeleteNode look at the nodes below a path
// only. On random hierarchies they find what a look at every node finds, also
// for siblings that sort between a node and what is below it ("a-b" comes
// before "a/b"), nodes without a parent, names that look like chunk keys, and
// what a session has created and deleted without a commit.
func TestListingsOfHierarchies(t *testing.T) {
	ctx := context.Background()
	names := []string{"a", "a-b", "a.b", "a b", "ab", "a0", "b", "c", "0", "é"}
	for seed := range uint64(30) {
		rnd := rand.New(rand.NewPCG(seed, 122))
		repo, err := icechunk.Create(ctx, storage.NewMemory(nil), nil)
		if err != nil {
			t.Fatal(err)
		}
		nodes := map[string]bool{} // the path of each node, and whether it is an array
		path := func() string {
			p := ""
			for range rnd.IntN(4) {
				p += "/" + names[rnd.IntN(len(names))]
			}
			return cmp.Or(p, "/")
		}
		under := func(p, dir string) bool { return p == dir || strings.HasPrefix(p, strings.TrimSuffix(dir, "/")+"/") }
		change := func(s *icechunk.Session, creations, deletions int) {
			for range creations {
				p, array := path(), rnd.IntN(3) == 0
				if _, taken := nodes[p]; taken {
					continue
				}
				doc := []byte(`{"zarr_format":3,"node_type":"group"}`)
				if array {
					doc = int32Array([]uint64{4}, []uint64{2})
				}
				if err := s.SetMetadata(ctx, p, doc); err != nil {
					t.Fatal(err)
				}
				if array {
					if err := s.SetChunk(ctx, p, []uint32{1}, int32Bytes(3, 4)); err != nil {
						t.Fatal(err)
					}
				}
				nodes[p] = array
			}
			for range deletions {
				p := path()
				if err := s.DeleteNode(ctx, p); err != nil {
					t.Fatal(err)
				}
				if _, there := nodes[p]; there {
					maps.DeleteFunc(nodes, func(q string, _ bool) bool { return under(q, p) })
				}
			}
		}
		check := func(when string, s *icechunk.Session) {
			t.Helper()
			keys := map[string][]string{} // of each node
			var all []string
			for p, array := range nodes {
				base := strings.TrimPrefix(p+"/", "/")
				if p == "/" {
					base = ""
				}
				keys[p] = []string{base + "zarr.json"}
				if array {
					keys[p] = append(keys[p], base+"c/1")
				}
				all = append(all, keys[p]...)
			}
			slices.Sort(all)
			for _, p := range slices.Concat(slices.Collect(maps.Keys(nodes)), []string{"/", path(), path()}) {
				var tree []string
				children := []string{"zarr.json"}
				for q := range nodes {
					if under(q, p) {
						tree = append(tree, keys[q]...)
					}
					if dir, name := q[:strings.LastIndex(q, "/")+1], q[strings.LastIndex(q, "/")+1:]; name != "" && dir == strings.TrimSuffix(p, "/")+"/" {
						children = append(children, name)
					}
				}
				slices.Sort(tree)
				slices.Sort(children)
				array, there := nodes[p]
				if got, err := s.Store().ListPrefix(ctx, p); there && err != nil || !there && p != "/" && !errors.Is(err, icechunk.ErrNodeNotFound) || err == nil && !slices.Equal(got, tree) {
					t.Errorf("seed %d, %s: ListPrefix(%q) = %q, %v; want %q", seed, when, p, got, err, tree)
				}
				if array {
					children = []string{"c", "zarr.json"}
				}
				if got, err := s.Store().ListDir(ctx, p); there && (err != nil || !slices.Equal(got, children)) {
					t.Errorf("seed %d, %s: ListDir(%q) = %q, %v; want %q", seed, when, p, got, err, children)
				}
			}
			for _, k := range slices.Concat(all, []string{"/a", "a//b", "a/./b", "c/1/c"}) {
				for i := range len(k) + 1 {
					want := slices.DeleteFunc(slices.Clone(all), func(key string) bool { return !strings.HasPrefix(key, k[:i]) })
					if got := walk(t, s.Store(), k[:i]); !slices.Equal(got, want) {
						t.Errorf("seed %d, %s: WalkKeys(%q) = %q, want %q", seed, when, k[:i], got, want)
					}
				}
			}
		}
		for commit := range 3 {
			s, err := repo.WritableSession(ctx, "main")
			if err != nil {
				t.Fatal(err)
			}
			change(s, 15, 3*commit)
			check("before a commit", s)
			if _, err := s.Commit(ctx, "nodes", &icechunk.CommitOptions{AllowEmpty: true}); err != nil {
				t.Fatal(err)
			}
			check("after a commit", s)
		}
	}
}

// Listing or deleting a group or an array costs the same however many other
// nodes there are. It decoded every node of the snapshot (#122), so that a walk
// of a hierarchy took time in proportion to the square of its size.
func TestListingCost(t *testing.T) {
	ctx := context.Background()
	costs := func(groups int) map[string]float64 {
		repo, err := icechunk.Create(ctx, storage.NewMemory(nil), nil)
		if err != nil {
			t.Fatal(err)
		}
		_, err = repo.Transaction(ctx, "main", "hierarchy", func(s *icechunk.Session) error {
			for g := range groups {
				if err := s.CreateGroup(ctx, fmt.Sprintf("/g%03d", g), nil); err != nil {
					return err
				}
				for a := range 10 {
					if err := s.SetMetadata(ctx, fmt.Sprintf("/g%03d/a%d", g, a), int32Array([]uint64{4}, []uint64{2})); err != nil {
						return err
					}
				}
			}
			return nil
		}, nil)
		if err != nil {
			t.Fatal(err)
		}
		s, err := repo.WritableSession(ctx, "main")
		if err != nil {
			t.Fatal(err)
		}
		st := s.Store()
		if err := s.CreateGroup(ctx, "/g005/new", nil); err != nil {
			t.Fatal(err)
		}
		costs := map[string]float64{}
		for name, list := range map[string]func() (int, error){
			"ListDir of a group":    func() (int, error) { names, err := st.ListDir(ctx, "g005"); return len(names), err },
			"ListPrefix of a group": func() (int, error) { keys, err := st.ListPrefix(ctx, "g005"); return len(keys), err },
			"WalkKeys of a group": func() (n int, err error) {
				for _, err := range st.WalkKeys(ctx, "g005/") {
					if err != nil {
						return n, err
					}
					n++
				}
				return n, nil
			},
			"DeleteNode of nothing": func() (int, error) { return 12, s.DeleteNode(ctx, "/g005/none") },
			"DeleteNode of an array and creating it": func() (int, error) {
				return 12, errors.Join(s.DeleteNode(ctx, "/g005/a3"), s.SetMetadata(ctx, "/g005/a3", int32Array([]uint64{4}, []uint64{2})))
			},
		} {
			costs[name] = testing.AllocsPerRun(5, func() {
				if n, err := list(); err != nil || n != 12 {
					t.Errorf("%s: %d, %v", name, n, err)
				}
			})
		}
		return costs
	}
	few, many := costs(10), costs(100)
	for name := range few {
		if many[name] > few[name]+20 {
			t.Errorf("%s makes %.0f allocations among 110 nodes, and %.0f among 1,100", name, few[name], many[name])
		}
	}
}

package icechunk_test

import (
	"context"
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

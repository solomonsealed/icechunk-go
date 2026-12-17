package icezarr_test

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"math"
	"os"
	"slices"
	"strings"
	"testing"

	icechunk "github.com/solomonsealed/icechunk-go"
	"github.com/solomonsealed/icechunk-go/icezarr"
	"github.com/solomonsealed/icechunk-go/storage"
	zarr "github.com/solomonsealed/zarr-go"
)

const testdata = "../testdata"

// fixtures are the repositories the reads are checked on.
var fixtures = []string{
	"upstream/test-repo-v2",
	"upstream/test-repo-v1",
	"upstream/split-repo-v2",
	"generated/codecs-v2",
	"generated/features-v2",
	"generated/virtual-v2",
}

// openFixture opens a fixture's main branch read-only, with the virtual
// chunk container generated/virtual-v2's chunks point into.
func openFixture(t *testing.T, fixture string) *icechunk.Session {
	t.Helper()
	ctx := context.Background()
	opts := &icechunk.Options{VirtualChunkContainers: map[string]storage.Storage{}}
	if fixture == "generated/virtual-v2" {
		var exp struct {
			Repo map[string]struct { // by branch
				Prefix string `json:"_virtual_prefix"`
			} `json:"virtual-v2"`
		}
		raw, err := os.ReadFile(testdata + "/generated/expected.json")
		if err != nil {
			t.Fatal(err)
		}
		if err := json.Unmarshal(raw, &exp); err != nil {
			t.Fatal(err)
		}
		prefix := exp.Repo["main"].Prefix
		if prefix == "" {
			t.Fatal("no _virtual_prefix for virtual-v2 in expected.json")
		}
		opts.VirtualChunkContainers[prefix] = storage.NewLocal(testdata + "/generated/virtual-data")
	}
	repo, err := icechunk.Open(ctx, storage.NewLocal(testdata+"/"+fixture), opts)
	if err != nil {
		t.Fatal(err)
	}
	s, err := repo.ReadonlySession(ctx, icechunk.AtBranch("main"))
	if err != nil {
		t.Fatal(err)
	}
	return s
}

func sameND(a, b *zarr.NDArray) bool {
	return slices.Equal(a.Shape, b.Shape) && a.DataType.Name == b.DataType.Name &&
		slices.Equal(a.Data, b.Data) && slices.Equal(a.Strings, b.Strings)
}

// Every array of every fixture reads the same through zarr-go on the
// store as through OpenArray, whole and in part.
func TestReadsLikeSession(t *testing.T) {
	ctx := context.Background()
	for _, fixture := range fixtures {
		t.Run(fixture, func(t *testing.T) {
			s := openFixture(t, fixture)
			store := icezarr.NewStore(s)
			nodes, err := s.Nodes()
			if err != nil {
				t.Fatal(err)
			}
			read := 0
			for _, n := range nodes {
				if n.Type != icechunk.ArrayNode {
					continue
				}
				want, err := icezarr.OpenArray(ctx, s, n.Path, nil)
				if err != nil {
					t.Fatal(err)
				}
				got, err := zarr.OpenArray(ctx, store, n.Path, nil)
				if err != nil {
					t.Fatalf("%s: %v", n.Path, err)
				}
				start, count := make([]uint64, len(want.Shape())), want.Shape()
				for d, size := range want.Shape() { // the middle half, rounded up
					start[d], count[d] = size/4, size-size/4-size/4
				}
				for _, region := range [][2][]uint64{{nil, nil}, {start, count}} {
					var w, g *zarr.NDArray
					var werr, gerr error
					if region[0] == nil {
						w, werr = want.ReadAll(ctx)
						g, gerr = got.ReadAll(ctx)
					} else {
						w, werr = want.Read(ctx, region[0], region[1])
						g, gerr = got.Read(ctx, region[0], region[1])
					}
					switch {
					case werr != nil && gerr != nil:
						// Both fail: test-repo-v2's virtual chunks point
						// into a bucket the test does not have.
					case werr != nil || gerr != nil:
						t.Errorf("%s %v: OpenArray: %v, zarr-go: %v", n.Path, region, werr, gerr)
					case !sameND(w, g):
						t.Errorf("%s %v: zarr-go read differs from OpenArray's", n.Path, region)
					default:
						read++
					}
				}
			}
			if read == 0 {
				t.Error("no array read")
			}
			t.Logf("%d reads compared", read)
		})
	}
}

// zarr-go finds every group and array, with their attributes, as the
// session lists them.
func TestGroupsLikeSession(t *testing.T) {
	ctx := context.Background()
	for _, fixture := range fixtures {
		t.Run(fixture, func(t *testing.T) {
			s := openFixture(t, fixture)
			nodes, err := s.Nodes()
			if err != nil {
				t.Fatal(err)
			}
			want := map[string]string{}
			for _, n := range nodes {
				attrs, err := s.Attributes(n.Path)
				if err != nil {
					t.Fatal(err)
				}
				b, _ := json.Marshal(attrs)
				want[n.Path] = fmt.Sprintf("%s %s", n.Type, b)
			}
			root, err := zarr.OpenGroup(ctx, icezarr.NewStore(s), "", nil)
			if err != nil {
				t.Fatal(err)
			}
			b, _ := json.Marshal(root.Attributes())
			got := map[string]string{"/": fmt.Sprintf("%s %s", icechunk.GroupNode, b)}
			err = root.Walk(ctx, func(rel string, n zarr.Node) error {
				switch n := n.(type) {
				case *zarr.Group:
					b, _ := json.Marshal(n.Attributes())
					got["/"+rel] = fmt.Sprintf("%s %s", icechunk.GroupNode, b)
				case *zarr.Array:
					b, _ := json.Marshal(n.Attributes())
					got["/"+rel] = fmt.Sprintf("%s %s", icechunk.ArrayNode, b)
				}
				return nil
			})
			if err != nil {
				t.Fatal(err)
			}
			for p, w := range want {
				if got[p] != w {
					t.Errorf("%s: zarr-go %q, session %q", p, got[p], w)
				}
			}
			for p := range got {
				if _, ok := want[p]; !ok {
					t.Errorf("zarr-go found %s, which the session does not have", p)
				}
			}
		})
	}
}

// The store answers as zarr-go's MemoryStore does with the same keys:
// values and byte ranges (in range or not), missing keys, and listings
// by every prefix of every key.
func TestStoreLikeMemoryStore(t *testing.T) {
	ctx := context.Background()
	for _, fixture := range []string{"upstream/test-repo-v2", "upstream/split-repo-v2", "generated/features-v2"} {
		t.Run(fixture, func(t *testing.T) {
			s := openFixture(t, fixture)
			store := icezarr.NewStore(s)
			mem := zarr.NewMemoryStore()
			keys, err := store.List(ctx, "")
			if err != nil {
				t.Fatal(err)
			}
			readable := keys[:0:0]
			for _, k := range keys {
				v, ok, err := store.Get(ctx, k, zarr.ByteRange{})
				if err != nil || !ok {
					continue // test-repo-v2's virtual chunks point into a bucket the test does not have
				}
				readable = append(readable, k)
				if err := mem.Set(ctx, k, v); err != nil {
					t.Fatal(err)
				}
			}
			if len(readable) < len(keys)/2 {
				t.Fatalf("only %d of %d keys readable", len(readable), len(keys))
			}

			// Values and ranges.
			missing := []string{"nope/zarr.json", ".zattrs", "zarr.jsonx", "group1/.zarray", "group1/big_chunks/c/99/0", "group1/big_chunks/0.0", "a//zarr.json"}
			for _, k := range append(slices.Clone(readable), missing...) {
				size := int64(len(mustGet(t, mem, k)))
				for _, r := range []zarr.ByteRange{
					{}, {Offset: 0, Length: 1}, {Offset: 1}, {Offset: size}, {Offset: size + 1},
					{Offset: 1, Length: max(size-1, 0)}, {Offset: 1, Length: size}, {Offset: size, Length: 1},
					{Offset: 1, Length: math.MaxInt64}, {Offset: -1}, {Offset: -size}, {Offset: -size - 1}, {Offset: math.MinInt64},
				} {
					wd, wok, werr := mem.Get(ctx, k, r)
					gd, gok, gerr := store.Get(ctx, k, r)
					wantRange, wTyped := errors.AsType[*zarr.RangeError](werr)
					gotRange, gTyped := errors.AsType[*zarr.RangeError](gerr)
					if wok != gok || !slices.Equal(wd, gd) || (werr == nil) != (gerr == nil) ||
						errors.Is(werr, zarr.ErrOutOfRange) != errors.Is(gerr, zarr.ErrOutOfRange) ||
						wTyped != gTyped || wTyped && *wantRange != *gotRange {
						t.Errorf("Get(%q, %v) = %d bytes, %v, %v; MemoryStore: %d bytes, %v, %v", k, r, len(gd), gok, gerr, len(wd), wok, werr)
					}
				}
			}

			// Listings.
			prefixes := map[string]bool{"": true, "nope": true, "nope/": true, "a//": true}
			for _, k := range keys {
				for i := range len(k) + 1 {
					prefixes[k[:i]] = true
				}
			}
			for p := range prefixes {
				want := filter(keys, p)
				got, err := store.List(ctx, p)
				if err != nil || !slices.Equal(got, want) {
					t.Errorf("List(%q) = %q, %v; want %q", p, got, err, want)
				}
				if p != "" && !strings.HasSuffix(p, "/") {
					continue
				}
				wantDir := dirNames(keys, p)
				if slices.Equal(wantDir, []string{"zarr.json"}) && isArray(s, p) {
					wantDir = []string{"c", "zarr.json"} // an array without chunks, listed as upstream does
				}
				gotDir, err := store.ListDir(ctx, p)
				if err != nil || !slices.Equal(gotDir, wantDir) {
					t.Errorf("ListDir(%q) = %q, %v; want %q", p, gotDir, err, wantDir)
				}
			}
		})
	}
}

func TestStoreGetPreservesReadErrors(t *testing.T) {
	ctx := t.Context()
	session := openFixture(t, "upstream/test-repo-v2")
	store := icezarr.NewStore(session)

	// This fixture references virtual objects outside its local repository.
	keys, err := store.List(ctx, "")
	if err != nil {
		t.Fatal(err)
	}
	found := false
	for _, key := range keys {
		_, ok, err := store.Get(ctx, key, zarr.ByteRange{})
		if errors.Is(err, icechunk.ErrNoVirtualContainer) {
			if ok || errors.Is(err, zarr.ErrOutOfRange) {
				t.Fatalf("Get(%q) returned %v, %v for a backing storage failure", key, ok, err)
			}
			found = true
			break
		}
	}
	if !found {
		t.Fatal("fixture has no unavailable virtual chunk")
	}

	canceled, cancel := context.WithCancel(ctx)
	cancel()
	for _, key := range []string{"zarr.json", "missing/zarr.json"} {
		_, ok, err := store.Get(canceled, key, zarr.ByteRange{Offset: math.MaxInt64})
		if ok || !errors.Is(err, context.Canceled) || errors.Is(err, zarr.ErrOutOfRange) {
			t.Errorf("canceled Get(%q) returned %v, %v", key, ok, err)
		}
	}
}

func mustGet(t *testing.T, st zarr.Store, key string) []byte {
	t.Helper()
	v, _, err := st.Get(context.Background(), key, zarr.ByteRange{})
	if err != nil {
		t.Fatal(err)
	}
	return v
}

func filter(keys []string, prefix string) []string {
	var out []string
	for _, k := range keys {
		if strings.HasPrefix(k, prefix) {
			out = append(out, k)
		}
	}
	return out
}

// dirNames lists the names directly below prefix, as MemoryStore.ListDir does.
func dirNames(keys []string, prefix string) []string {
	var out []string
	for _, k := range filter(keys, prefix) {
		name, _, _ := strings.Cut(k[len(prefix):], "/")
		if name != "" && !slices.Contains(out, name) {
			out = append(out, name)
		}
	}
	slices.Sort(out)
	return out
}

func isArray(s *icechunk.Session, prefix string) bool {
	n, err := s.Node("/" + strings.Trim(prefix, "/"))
	return err == nil && n.Type == icechunk.ArrayNode
}

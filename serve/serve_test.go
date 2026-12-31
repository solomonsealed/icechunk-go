package serve

import (
	"context"
	"encoding/json"
	"fmt"
	"maps"
	"net/url"
	"reflect"
	"strconv"
	"strings"
	"sync"
	"testing"

	icechunk "github.com/solomonsealed/icechunk-go"
	"github.com/solomonsealed/icechunk-go/storage"
)

func service(t *testing.T, fixture string) *Service {
	t.Helper()
	repo, err := icechunk.Open(context.Background(), storage.NewLocal("../testdata/"+fixture), nil)
	if err != nil {
		t.Fatal(err)
	}
	return &Service{Repo: repo}
}

func get(t *testing.T, s *Service, target string, header map[string]string) *Response {
	t.Helper()
	u, err := url.Parse(target)
	if err != nil {
		t.Fatal(err)
	}
	return s.Handle(context.Background(), &Request{Method: "GET", URL: u, Header: header})
}

func TestSummaryLogNodes(t *testing.T) {
	s := service(t, "upstream/test-repo-v2")
	r := get(t, s, "/", nil)
	var sum struct {
		Spec     int               `json:"spec_version"`
		Branches map[string]string `json:"branches"`
		Tags     map[string]string `json:"tags"`
	}
	if err := json.Unmarshal(r.Body, &sum); err != nil || r.Status != 200 || sum.Spec != 2 || len(sum.Branches) != 2 || len(sum.Tags) != 2 {
		t.Fatalf("summary %d %s", r.Status, r.Body)
	}
	r = get(t, s, "/log?ref=it%20works!&limit=2", nil)
	var log []commitJSON
	if err := json.Unmarshal(r.Body, &log); err != nil || len(log) != 2 || log[0].Message != "delete a chunk" {
		t.Fatalf("log %d %s", r.Status, r.Body)
	}
	r = get(t, s, "/nodes?ref=my-branch", nil)
	if r.Status != 200 || !strings.Contains(string(r.Body), `"path":"/group2/group3/group4/group5/inner","type":"array","shape":[10,10],"chunk_shape":[5,5],"dtype":"float32"`) {
		t.Fatalf("nodes %d %s", r.Status, r.Body)
	}
	if r := get(t, s, "/log?ref=nope", nil); r.Status != 404 {
		t.Errorf("unknown ref status %d", r.Status)
	}
}

func TestArrayEndpoint(t *testing.T) {
	s := service(t, "upstream/test-repo-v2")
	r := get(t, s, "/array/group1/small_chunks?ref=my-branch", nil)
	if r.Status != 200 || string(r.Body) != `{"shape":[5],"dtype":"int8","data":[84,84,84,84,8]}` {
		t.Fatalf("array %d %s", r.Status, r.Body)
	}
	r = get(t, s, "/array/group2/group3/group4/group5/inner?ref=my-branch&slice=2,1:3", nil)
	if r.Status != 200 || string(r.Body) != `{"shape":[2],"dtype":"float32","data":[null,null]}` {
		t.Fatalf("slice %d %s", r.Status, r.Body)
	}
	r = get(t, s, "/array/group1/small_chunks?ref=my-branch&format=binary&slice=3:", nil)
	if r.Status != 200 || string(r.Body) != "\x54\x08" || r.Header["x-shape"] != "2" || r.Header["x-dtype"] != "int8" {
		t.Fatalf("binary %d %q %v", r.Status, r.Body, r.Header)
	}
	// Steps and integer lists select like NumPy's orthogonal indexing.
	r = get(t, s, "/array/group1/small_chunks?ref=my-branch&slice=[4,0,4]", nil)
	if r.Status != 200 || string(r.Body) != `{"shape":[3],"dtype":"int8","data":[8,84,8]}` {
		t.Fatalf("list %d %s", r.Status, r.Body)
	}
	r = get(t, s, "/array/group1/small_chunks?ref=my-branch&slice=::2", nil)
	if r.Status != 200 || string(r.Body) != `{"shape":[3],"dtype":"int8","data":[84,84,8]}` {
		t.Fatalf("step %d %s", r.Status, r.Body)
	}
	if r := get(t, s, "/array/group1?ref=main", nil); r.Status != 400 {
		t.Errorf("group as array: %d %s", r.Status, r.Body)
	}
	if r := get(t, s, "/array/group1/small_chunks?slice=9", nil); r.Status != 400 {
		t.Errorf("bad slice: %d %s", r.Status, r.Body)
	}
}

func TestZarrPassthrough(t *testing.T) {
	s := service(t, "upstream/test-repo-v2")
	r := get(t, s, "/zarr/main/group1/zarr.json", nil)
	var md map[string]any
	if r.Status != 200 || r.Header["content-type"] != "application/json" || json.Unmarshal(r.Body, &md) != nil || md["node_type"] != "group" {
		t.Fatalf("zarr.json %d %s", r.Status, r.Body)
	}
	full := get(t, s, "/zarr/main/group1/big_chunks/c/1/1", nil)
	if full.Status != 200 || len(full.Body) == 0 {
		t.Fatalf("chunk %d", full.Status)
	}
	n := len(full.Body)
	for _, tc := range []struct {
		rng  string
		want string
	}{
		{"bytes=0-3", string(full.Body[:4])},
		{"bytes=4-", string(full.Body[4:])},
		{"bytes=-5", string(full.Body[n-5:])},
	} {
		r := get(t, s, "/zarr/main/group1/big_chunks/c/1/1", map[string]string{"range": tc.rng})
		if r.Status != 206 || string(r.Body) != tc.want || !strings.HasPrefix(r.Header["content-range"], "bytes ") {
			t.Errorf("range %s: %d %v", tc.rng, r.Status, r.Header)
		}
	}
	if r := get(t, s, "/zarr/main/group1/big_chunks/c/1/1", map[string]string{"range": "bytes=999999-"}); r.Status != 416 {
		t.Errorf("unsatisfiable range: %d", r.Status)
	}
	// Missing chunks are 404, which Zarr clients read as the fill value.
	if r := get(t, s, "/zarr/my-branch/group1/small_chunks/c/4", nil); r.Status != 404 {
		t.Errorf("deleted chunk: %d", r.Status)
	}
	// Snapshot-pinned URLs are immutable and cacheable.
	id, _ := s.Repo.LookupBranch(context.Background(), "main")
	r = get(t, s, "/zarr/"+id.String()+"/zarr.json", nil)
	if r.Status != 200 || !strings.Contains(r.Header["cache-control"], "immutable") {
		t.Errorf("snapshot ref: %d %v", r.Status, r.Header)
	}
	head := s.Handle(context.Background(), &Request{Method: "HEAD", URL: &url.URL{Path: "/zarr/main/zarr.json"}})
	if head.Status != 200 || head.Body != nil || head.Header["content-length"] == "" {
		t.Errorf("HEAD: %d %v", head.Status, head.Header)
	}
}

func TestRefNamesWithSlash(t *testing.T) {
	s := service(t, "generated/codecs-v2")
	if r := get(t, s, "/zarr/feature%2Fx/types/int32/zarr.json", nil); r.Status != 200 {
		t.Errorf("/zarr/feature%%2Fx: %d %s", r.Status, r.Body)
	}
	if r := get(t, s, "/array/types/int32?ref=v1/rc&slice=0,0", nil); r.Status != 200 {
		t.Errorf("?ref=v1/rc: %d %s", r.Status, r.Body)
	}
	r := get(t, s, "/", nil)
	if !strings.Contains(string(r.Body), `"feature/x"`) || !strings.Contains(string(r.Body), `"v1/rc"`) {
		t.Errorf("summary misses refs with slashes: %s", r.Body)
	}
}

func TestParseRange(t *testing.T) {
	for _, tc := range []struct {
		h       string
		size    int64
		off, n  int64
		wantErr bool
	}{
		{"bytes=0-9", 100, 0, 10, false},
		{"bytes=90-", 100, 90, 10, false},
		{"bytes=-10", 100, 90, 10, false},
		{"bytes=-500", 100, 0, 100, false},
		{"bytes=50-1000", 100, 50, 50, false},
		{"bytes=-5", 0, 0, 0, true},
		{"bytes=0-", 0, 0, 0, true},
		{"bytes=5-2", 100, 0, 0, true},
		{"bytes=0-1,4-5", 100, 0, 0, true},
	} {
		off, n, err := parseRange(tc.h, tc.size)
		if (err != nil) != tc.wantErr || (!tc.wantErr && (off != tc.off || n != tc.n)) {
			t.Errorf("parseRange(%q, %d) = %d, %d, %v", tc.h, tc.size, off, n, err)
		}
	}
}

// countingLocal is local storage that counts reads by key.
type countingLocal struct {
	*storage.Local
	mu    sync.Mutex
	reads map[string]int
}

func (c *countingLocal) Get(ctx context.Context, key string, opts *storage.GetOptions) ([]byte, error) {
	c.mu.Lock()
	c.reads[key]++
	c.mu.Unlock()
	return c.Local.Get(ctx, key, opts)
}

// The summary of a spec v2 repository reads its repo info file once, and
// gives every branch and tag in it; a spec v1 repository's still lists and
// looks up its refs.
func TestSummaryReads(t *testing.T) {
	ctx := context.Background()
	for _, tc := range []struct {
		fixture   string
		repoReads int
	}{
		{"upstream/test-repo-v2", 1},
		{"upstream/test-repo-v1", 0},
	} {
		t.Run(tc.fixture, func(t *testing.T) {
			st := &countingLocal{Local: storage.NewLocal("../testdata/" + tc.fixture), reads: map[string]int{}}
			repo, err := icechunk.Open(ctx, st, nil)
			if err != nil {
				t.Fatal(err)
			}
			want := map[string]map[string]string{"branches": {}, "tags": {}}
			for kind, lookup := range map[string]func(context.Context, string) (icechunk.SnapshotID, error){"branches": repo.LookupBranch, "tags": repo.LookupTag} {
				list := repo.ListBranches
				if kind == "tags" {
					list = repo.ListTags
				}
				names, err := list(ctx)
				if err != nil {
					t.Fatal(err)
				}
				for _, n := range names {
					id, err := lookup(ctx, n)
					if err != nil {
						t.Fatal(err)
					}
					want[kind][n] = id.String()
				}
			}
			clear(st.reads)
			r := get(t, &Service{Repo: repo}, "/", nil)
			var sum struct {
				Branches map[string]string `json:"branches"`
				Tags     map[string]string `json:"tags"`
			}
			if err := json.Unmarshal(r.Body, &sum); err != nil || r.Status != 200 {
				t.Fatalf("summary %d %s", r.Status, r.Body)
			}
			got := map[string]map[string]string{"branches": sum.Branches, "tags": sum.Tags}
			if !reflect.DeepEqual(got, want) || len(want["branches"]) != 2 || len(want["tags"]) != 2 {
				t.Errorf("summary refs %v, want %v", got, want)
			}
			if n := st.reads["repo"]; n != tc.repoReads {
				t.Errorf("summary read the repo info file %d times, want %d", n, tc.repoReads)
			}
		})
	}
}

// A request looks for its ref as a branch, a tag and a snapshot id in one read of
// a spec v2 repository's repo info file. A spec v1 repository has a file for each
// ref, and one for a deleted tag.
func TestRefReads(t *testing.T) {
	ctx := context.Background()
	for _, tc := range []struct {
		fixture, files  string // that hold the refs
		branch, tag, id int    // reads of them to find each kind of ref
	}{
		{"upstream/test-repo-v2", "repo", 1, 1, 1},
		{"upstream/test-repo-v1", "refs/", 1, 3, 3},
	} {
		t.Run(tc.fixture, func(t *testing.T) {
			st := &countingLocal{Local: storage.NewLocal("../testdata/" + tc.fixture), reads: map[string]int{}}
			repo, err := icechunk.Open(ctx, st, nil)
			if err != nil {
				t.Fatal(err)
			}
			tip, err := repo.LookupBranch(ctx, "my-branch")
			if err != nil {
				t.Fatal(err)
			}
			request := func(target string, status, reads int) string {
				t.Helper()
				clear(st.reads)
				r := get(t, &Service{Repo: repo}, target, nil)
				n := 0
				for key, k := range st.reads {
					if strings.HasPrefix(key, tc.files) {
						n += k
					}
				}
				if r.Status != status || n != reads {
					t.Errorf("GET %s: status %d after %d reads of %s, want %d after %d", target, r.Status, n, tc.files, status, reads)
				}
				return string(r.Body)
			}
			// The fixture's tag is at the tip of the branch.
			for _, path := range []string{"/zarr/%s/zarr.json", "/log?ref=%s", "/nodes?ref=%s"} {
				want := request(fmt.Sprintf(path, "my-branch"), 200, tc.branch)
				if got := request(fmt.Sprintf(path, "it%20also%20works!"), 200, tc.tag); got != want {
					t.Errorf("%s of a tag: %s, want %s", path, got, want)
				}
				if got := request(fmt.Sprintf(path, tip), 200, tc.id); got != want {
					t.Errorf("%s of a snapshot id: %s, want %s", path, got, want)
				}
				request(fmt.Sprintf(path, "none"), 404, tc.tag)
				request(fmt.Sprintf(path, icechunk.SnapshotID{1}), 404, tc.id)
			}
		})
	}
}

// HEAD on a Zarr key answers with the status and headers GET would, plus
// the length GET would send, without reading a native or inline chunk.
func TestZarrHead(t *testing.T) {
	ctx := context.Background()
	st := &countingLocal{Local: storage.NewLocal("../testdata/upstream/test-repo-v2"), reads: map[string]int{}}
	repo, err := icechunk.Open(ctx, st, nil)
	if err != nil {
		t.Fatal(err)
	}
	s := &Service{Repo: repo}
	for _, target := range []string{
		"/zarr/main/zarr.json",
		"/zarr/main/group1/zarr.json",
		"/zarr/main/group1/big_chunks/c/1/1", // native
		"/zarr/main/group1/small_chunks/c/0", // inline
		"/zarr/my-branch/group1/small_chunks/c/4",
		"/zarr/main/group1/nope/c/0",
		"/zarr/main/group1/big_chunks/c/x",
		"/zarr/nope/zarr.json",
	} {
		for _, rng := range []string{"", "bytes=0-3", "bytes=-5", "bytes=999999-"} {
			h := map[string]string{"range": rng}
			g := get(t, s, target, h)
			clear(st.reads)
			u, _ := url.Parse(target)
			r := s.Handle(ctx, &Request{Method: "HEAD", URL: u, Header: h})
			want := maps.Clone(g.Header)
			want["content-length"] = strconv.Itoa(len(g.Body))
			if r.Status != g.Status || r.Body != nil || !maps.Equal(r.Header, want) {
				t.Errorf("HEAD %s (%q): %d %v, GET: %d %v", target, rng, r.Status, r.Header, g.Status, want)
			}
			for key, n := range st.reads {
				if strings.HasPrefix(key, "chunks/") {
					t.Errorf("HEAD %s (%q) read %s %d times", target, rng, key, n)
				}
			}
		}
	}
}

// versioned is a virtual chunk source whose objects all have one version,
// checked against IfMatch as an object store does, and which counts the
// bytes it serves.
type versioned struct {
	storage.Storage
	mu      sync.Mutex
	version string
	served  int
}

func (v *versioned) Get(ctx context.Context, key string, opts *storage.GetOptions) ([]byte, error) {
	v.mu.Lock()
	defer v.mu.Unlock()
	if opts != nil && opts.IfMatch != "" {
		if opts.IfMatch != v.version {
			return nil, storage.ErrPreconditionFailed
		}
		// The version is v's, not the wrapped storage's, which would
		// compare IfMatch with its own.
		o := *opts
		o.IfMatch = ""
		opts = &o
	}
	data, err := v.Storage.Get(ctx, key, opts)
	v.served += len(data)
	return data, err
}

// HEAD on a virtual chunk reads one byte of its source object, so that it
// fails as GET does once the object has changed since it was referenced.
func TestZarrHeadVirtual(t *testing.T) {
	ctx := context.Background()
	src := &versioned{Storage: storage.NewMemory(map[string][]byte{"file.bin": make([]byte, 64)}), version: "v1"}
	repo, err := icechunk.Create(ctx, storage.NewMemory(nil), &icechunk.Options{VirtualChunkContainers: map[string]storage.Storage{"s3://bucket/": src}})
	if err != nil {
		t.Fatal(err)
	}
	sess, err := repo.WritableSession(ctx, "main")
	if err != nil {
		t.Fatal(err)
	}
	md := `{"zarr_format":3,"node_type":"array","shape":[8],"data_type":"int32",
		"chunk_grid":{"name":"regular","configuration":{"chunk_shape":[4]}},
		"chunk_key_encoding":{"name":"default","configuration":{"separator":"/"}},
		"fill_value":0,"codecs":[{"name":"bytes","configuration":{"endian":"little"}}]}`
	if err := sess.SetMetadata(ctx, "/a", []byte(md)); err != nil {
		t.Fatal(err)
	}
	if err := sess.SetVirtualRef(ctx, "/a", []uint32{1}, icechunk.VirtualRef{Location: "s3://bucket/file.bin", Offset: 16, Length: 16, ETag: "v1"}); err != nil {
		t.Fatal(err)
	}
	if _, err := sess.Commit(ctx, "virtual", nil); err != nil {
		t.Fatal(err)
	}
	s := &Service{Repo: repo}
	head := func(rng string) *Response {
		return s.Handle(ctx, &Request{Method: "HEAD", URL: &url.URL{Path: "/zarr/main/a/c/1"}, Header: map[string]string{"range": rng}})
	}
	if r := head(""); r.Status != 200 || r.Header["content-length"] != "16" || src.served != 1 {
		t.Errorf("HEAD: %d %v, %d bytes read", r.Status, r.Header, src.served)
	}
	if r := head("bytes=4-7"); r.Status != 206 || r.Header["content-length"] != "4" || r.Header["content-range"] != "bytes 4-7/16" {
		t.Errorf("ranged HEAD: %d %v", r.Status, r.Header)
	}
	src.version = "v2"
	if r := head(""); r.Status != 409 {
		t.Errorf("HEAD after the source changed: %d %v", r.Status, r.Header)
	}
	if r := get(t, s, "/zarr/main/a/c/1", nil); r.Status != 409 {
		t.Errorf("GET after the source changed: %d", r.Status)
	}
}

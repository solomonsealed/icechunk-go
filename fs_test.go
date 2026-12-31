package icechunk_test

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"io"
	"io/fs"
	"net/http"
	"net/http/httptest"
	"slices"
	"strings"
	"sync"
	"testing"
	"testing/fstest"

	icechunk "github.com/solomonsealed/icechunk-go"
	"github.com/solomonsealed/icechunk-go/icezarr"
	"github.com/solomonsealed/icechunk-go/storage"
	zarr "github.com/solomonsealed/zarr-go"
)

// fsFixture opens a fixture's main branch read-only.
func fsFixture(t *testing.T, fixture string) *icechunk.Session {
	t.Helper()
	ctx := context.Background()
	repo, err := icechunk.Open(ctx, storage.NewLocal("testdata/"+fixture), nil)
	if err != nil {
		t.Fatal(err)
	}
	s, err := repo.ReadonlySession(ctx, icechunk.AtBranch("main"))
	if err != nil {
		t.Fatal(err)
	}
	return s
}

// The file system passes fstest.TestFS, and its files are the store's
// keys, with the same bytes.
func TestFS(t *testing.T) {
	for _, fixture := range []string{
		"generated/features-v2", // odd node names, nodes without parents, a scalar array
		"generated/features-v1",
		"upstream/split-repo-v2", // chunks of several dimensions, split manifests
		"upstream/expire-repo-v2-by-working-copy",
	} {
		t.Run(fixture, func(t *testing.T) {
			t.Parallel()
			ctx := context.Background()
			s := fsFixture(t, fixture)
			fsys, err := s.FS(ctx)
			if err != nil {
				t.Fatal(err)
			}
			var keys []string
			for k, err := range s.Store().WalkKeys(ctx, "") {
				if err != nil {
					t.Fatal(err)
				}
				keys = append(keys, k)
			}
			slices.Sort(keys)
			if err := fstest.TestFS(fsys, keys...); err != nil {
				t.Fatal(err)
			}
			var files []string
			err = fs.WalkDir(fsys, ".", func(name string, d fs.DirEntry, err error) error {
				if err != nil || d.IsDir() {
					return err
				}
				files = append(files, name)
				want, err := s.Store().Get(ctx, name)
				if err != nil {
					return err
				}
				if got, err := fs.ReadFile(fsys, name); err != nil || !bytes.Equal(got, want) {
					t.Errorf("ReadFile(%s): %d bytes, %v; the store has %d", name, len(got), err, len(want))
				}
				return nil
			})
			if err != nil {
				t.Fatal(err)
			}
			slices.Sort(files)
			if !slices.Equal(files, keys) {
				t.Errorf("files %q\nkeys  %q", files, keys)
			}
			info, err := fs.Stat(fsys, "zarr.json")
			if err != nil || info.Mode() != 0o444 || !info.ModTime().Equal(s.Snapshot().FlushedAt()) {
				t.Errorf("zarr.json: %v, %v", info, err)
			}
			if info, err := fs.Stat(fsys, "."); err != nil || info.Mode() != fs.ModeDir|0o555 {
				t.Errorf(".: %v, %v", info, err)
			}
		})
	}
}

// zarr-go reads the arrays of a snapshot through its FSStore on the file
// system as icezarr reads them from the session.
func TestFSWithZarrFSStore(t *testing.T) {
	ctx := context.Background()
	s := fsFixture(t, "generated/codecs-v2")
	fsys, err := s.FS(ctx)
	if err != nil {
		t.Fatal(err)
	}
	st := zarr.NewFSStore(fsys)
	nodes, err := s.Nodes()
	if err != nil {
		t.Fatal(err)
	}
	arrays := 0
	for _, n := range nodes {
		if n.Type != icechunk.ArrayNode {
			continue
		}
		arrays++
		want, err := icezarr.OpenArray(ctx, s, n.Path, nil)
		if err != nil {
			t.Fatal(err)
		}
		got, err := zarr.OpenArray(ctx, st, strings.TrimPrefix(n.Path, "/"), nil)
		if err != nil {
			t.Errorf("%s: %v", n.Path, err)
			continue
		}
		w, err := want.ReadAll(ctx)
		if err != nil {
			t.Fatal(err)
		}
		g, err := got.ReadAll(ctx)
		if err != nil {
			t.Errorf("%s: %v", n.Path, err)
			continue
		}
		if !bytes.Equal(g.Data, w.Data) || !slices.Equal(g.Strings, w.Strings) {
			t.Errorf("%s reads differently through FSStore", n.Path)
		}
	}
	if arrays < 10 {
		t.Errorf("only %d arrays", arrays)
	}
}

// rangeStorage records the reads of chunks.
type rangeStorage struct {
	*storage.Memory
	mu    sync.Mutex
	reads []storage.ByteRange // Length -1: the whole chunk
	fail  error
}

func (r *rangeStorage) Get(ctx context.Context, key string, opts *storage.GetOptions) ([]byte, error) {
	if strings.HasPrefix(key, "chunks/") {
		r.mu.Lock()
		rg := storage.ByteRange{Length: -1}
		if opts != nil && opts.Range != nil {
			rg = *opts.Range
		}
		r.reads = append(r.reads, rg)
		fail := r.fail
		r.mu.Unlock()
		if fail != nil {
			return nil, fail
		}
	}
	return r.Memory.Get(ctx, key, opts)
}

func (r *rangeStorage) take() []storage.ByteRange {
	r.mu.Lock()
	defer r.mu.Unlock()
	out := r.reads
	r.reads = nil
	return out
}

// A repository with one native chunk of 4000 bytes at "big/c/0", whose
// byte i is i%251.
func bigChunkRepo(t *testing.T) (*rangeStorage, *icechunk.Session, []byte) {
	t.Helper()
	ctx := context.Background()
	st := &rangeStorage{Memory: storage.NewMemory(nil)}
	repo, err := icechunk.Create(ctx, st, nil)
	if err != nil {
		t.Fatal(err)
	}
	data := make([]byte, 4000)
	for i := range data {
		data[i] = byte(i % 251)
	}
	w, err := repo.WritableSession(ctx, "main")
	if err != nil {
		t.Fatal(err)
	}
	if err := w.SetMetadata(ctx, "/big", int32Array([]uint64{1000}, []uint64{1000})); err != nil {
		t.Fatal(err)
	}
	if err := w.SetChunk(ctx, "/big", []uint32{0}, data); err != nil {
		t.Fatal(err)
	}
	if _, err := w.Commit(ctx, "big", nil); err != nil {
		t.Fatal(err)
	}
	s, err := repo.ReadonlySession(ctx, icechunk.AtBranch("main"))
	if err != nil {
		t.Fatal(err)
	}
	st.take()
	return st, s, data
}

// Reads of a chunk read only the bytes asked for: a range request through
// http.FileServerFS reads its range.
func TestFSReadsRanges(t *testing.T) {
	ctx := context.Background()
	st, s, data := bigChunkRepo(t)
	fsys, err := s.FS(ctx)
	if err != nil {
		t.Fatal(err)
	}
	f, err := fsys.Open("big/c/0")
	if err != nil {
		t.Fatal(err)
	}
	defer f.Close()
	ra := f.(io.ReaderAt)
	buf := make([]byte, 10)
	if n, err := ra.ReadAt(buf, 3990); n != 10 || err != nil || !bytes.Equal(buf, data[3990:]) {
		t.Errorf("ReadAt(3990): %d, %v", n, err)
	}
	if n, err := ra.ReadAt(buf, 3995); n != 5 || err != io.EOF {
		t.Errorf("ReadAt past the end: %d, %v", n, err)
	}
	if got := st.take(); !slices.Equal(got, []storage.ByteRange{{Offset: 3990, Length: 10}, {Offset: 3995, Length: 5}}) {
		t.Errorf("ReadAt read %v", got)
	}

	srv := httptest.NewServer(http.FileServerFS(fsys))
	defer srv.Close()
	req, _ := http.NewRequest("GET", srv.URL+"/big/c/0", nil)
	req.Header.Set("Range", "bytes=1000-1099")
	resp, err := http.DefaultClient.Do(req)
	if err != nil {
		t.Fatal(err)
	}
	body, _ := io.ReadAll(resp.Body)
	resp.Body.Close()
	if resp.StatusCode != http.StatusPartialContent || !bytes.Equal(body, data[1000:1100]) {
		t.Errorf("range request: %s, %d bytes", resp.Status, len(body))
	}
	var read int64
	for _, r := range st.take() {
		read += r.Length
	}
	// The range, and the 512 bytes ServeContent sniffs for a content type.
	if read > 100+512 {
		t.Errorf("a range request of 100 bytes read %d", read)
	}
}

// Missing names are fs.ErrNotExist; storage failures are returned as
// themselves.
func TestFSErrors(t *testing.T) {
	ctx := context.Background()
	st, s, _ := bigChunkRepo(t)
	fsys, err := s.FS(ctx)
	if err != nil {
		t.Fatal(err)
	}
	for _, name := range []string{"nope", "big/c/1", "big/c/00", "big/c/0/0", "big/zarr.json/x", "big/x", "nope/zarr.json"} {
		if _, err := fsys.Open(name); !errors.Is(err, fs.ErrNotExist) {
			t.Errorf("Open(%q): %v", name, err)
		}
		if _, err := fs.Stat(fsys, name); !errors.Is(err, fs.ErrNotExist) {
			t.Errorf("Stat(%q): %v", name, err)
		}
	}
	for _, name := range []string{"/big", "big/", "./big", "big//c"} {
		if _, err := fsys.Open(name); !errors.Is(err, fs.ErrInvalid) {
			t.Errorf("Open(%q): %v", name, err)
		}
	}
	if _, err := fs.ReadFile(fsys, "big"); err == nil {
		t.Error("ReadFile of a directory")
	}
	boom := errors.New("boom")
	st.fail = boom
	if _, err := fs.ReadFile(fsys, "big/c/0"); !errors.Is(err, boom) || errors.Is(err, fs.ErrNotExist) {
		t.Errorf("ReadFile with a failing storage: %v", err)
	}
	var pe *fs.PathError
	if _, err := fs.ReadFile(fsys, "big/c/0"); !errors.As(err, &pe) || pe.Path != "big/c/0" {
		t.Errorf("not a *fs.PathError: %v", err)
	}

	w, err := s.Repository().WritableSession(ctx, "main")
	if err != nil {
		t.Fatal(err)
	}
	if _, err := w.FS(ctx); err == nil {
		t.Error("FS of a writable session")
	}
}

// Directories are the prefixes of keys: an array of no dimensions has its
// chunk at "c", an array without chunks has no "c", and a node without a
// parent group lies in a directory with no zarr.json.
func TestFSDirectories(t *testing.T) {
	ctx := context.Background()
	repo, err := icechunk.Create(ctx, storage.NewMemory(nil), nil)
	if err != nil {
		t.Fatal(err)
	}
	w, err := repo.WritableSession(ctx, "main")
	if err != nil {
		t.Fatal(err)
	}
	group := []byte(`{"zarr_format":3,"node_type":"group","attributes":{}}`)
	for _, err := range []error{
		w.SetMetadata(ctx, "/", group),
		w.SetMetadata(ctx, "/scalar", int32Array([]uint64{}, []uint64{})),
		w.SetChunk(ctx, "/scalar", []uint32{}, int32Bytes(7)),
		w.SetMetadata(ctx, "/empty", int32Array([]uint64{4}, []uint64{2})),
		w.SetMetadata(ctx, "/grid", int32Array([]uint64{4, 4}, []uint64{2, 2})),
		w.SetChunk(ctx, "/grid", []uint32{1, 0}, int32Bytes(1, 2, 3, 4)),
		w.SetChunk(ctx, "/grid", []uint32{1, 1}, int32Bytes(5, 6, 7, 8)),
		w.SetMetadata(ctx, "/orphan/child", group),
	} {
		if err != nil {
			t.Fatal(err)
		}
	}
	if _, err := w.Node("/orphan"); !errors.Is(err, icechunk.ErrNodeNotFound) {
		t.Fatalf("/orphan: %v", err)
	}
	if _, err := w.Commit(ctx, "nodes", nil); err != nil {
		t.Fatal(err)
	}
	fsys, err := w.FS(ctx)
	if err != nil {
		t.Fatal(err)
	}
	if err := fstest.TestFS(fsys, "scalar/c", "grid/c/1/0", "grid/c/1/1", "orphan/child/zarr.json"); err != nil {
		t.Fatal(err)
	}
	for dir, want := range map[string][]string{
		".":            {"empty/", "grid/", "orphan/", "scalar/", "zarr.json"},
		"scalar":       {"c", "zarr.json"},
		"empty":        {"zarr.json"},
		"grid":         {"c/", "zarr.json"},
		"grid/c":       {"1/"},
		"grid/c/1":     {"0", "1"},
		"orphan":       {"child/"},
		"orphan/child": {"zarr.json"},
	} {
		entries, err := fs.ReadDir(fsys, dir)
		if err != nil {
			t.Errorf("ReadDir(%s): %v", dir, err)
			continue
		}
		var got []string
		for _, e := range entries {
			name := e.Name()
			if e.IsDir() {
				name += "/"
			}
			got = append(got, name)
		}
		if !slices.Equal(got, want) {
			t.Errorf("ReadDir(%s) = %q, want %q", dir, got, want)
		}
	}
	for _, name := range []string{"empty/c", "grid/c/0", "grid/c/2", "scalar/c/0", "orphan/zarr.json"} {
		if _, err := fs.Stat(fsys, name); !errors.Is(err, fs.ErrNotExist) {
			t.Errorf("Stat(%s): %v", name, err)
		}
	}
	if data, err := fs.ReadFile(fsys, "scalar/c"); err != nil || !bytes.Equal(data, int32Bytes(7)) {
		t.Errorf("scalar/c: %v, %v", data, err)
	}
}

// Walking the file system finds the chunks of a directory among the sorted refs
// of a manifest. It read them all, twice, for each directory of chunks (#124), so
// that twice as many chunks took four times as long.
func TestFSWalkCost(t *testing.T) {
	ctx := context.Background()
	walk := func(days int) float64 {
		repo, err := icechunk.Create(ctx, storage.NewMemory(nil), nil)
		if err != nil {
			t.Fatal(err)
		}
		w, err := repo.WritableSession(ctx, "main")
		if err != nil {
			t.Fatal(err)
		}
		doc := fmt.Appendf(nil, `{"zarr_format":3,"node_type":"array","shape":[%d,10,5],"data_type":"uint8",
			"chunk_grid":{"name":"regular","configuration":{"chunk_shape":[1,1,1]}},
			"chunk_key_encoding":{"name":"default","configuration":{"separator":"/"}},
			"fill_value":0,"codecs":[{"name":"bytes"}],"attributes":{}}`, days)
		if err := w.CreateNode(ctx, "/a", doc); err != nil {
			t.Fatal(err)
		}
		for i := range days * 50 {
			if err := w.SetChunk(ctx, "/a", []uint32{uint32(i / 50), uint32(i / 5 % 10), uint32(i % 5)}, []byte{1}); err != nil {
				t.Fatal(err)
			}
		}
		if _, err := w.Commit(ctx, "chunks", nil); err != nil {
			t.Fatal(err)
		}
		s, err := repo.ReadonlySession(ctx, icechunk.AtBranch("main"))
		if err != nil {
			t.Fatal(err)
		}
		fsys, err := s.FS(ctx)
		if err != nil {
			t.Fatal(err)
		}
		return testing.AllocsPerRun(1, func() {
			files := 0
			err := fs.WalkDir(fsys, "a/c", func(_ string, d fs.DirEntry, err error) error {
				if err == nil && !d.IsDir() {
					files++
				}
				return err
			})
			if err != nil || files != days*50 {
				t.Errorf("%d files of %d, %v", files, days*50, err)
			}
		})
	}
	if one, two := walk(10), walk(20); two > 2.5*one {
		t.Errorf("walking 500 chunks makes %.0f allocations, and walking 1,000 makes %.0f", one, two)
	}
}

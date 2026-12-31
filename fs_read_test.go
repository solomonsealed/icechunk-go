package icechunk_test

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"io"
	"io/fs"
	"math/rand/v2"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"testing"

	icechunk "github.com/solomonsealed/icechunk-go"
	"github.com/solomonsealed/icechunk-go/storage"
)

// chunkFS returns the file system of a repository with a chunk of size bytes
// at "a/c/0", the storage that records its reads, and the bytes.
func chunkFS(t *testing.T, size int) (fs.FS, *rangeStorage, []byte) {
	t.Helper()
	ctx := context.Background()
	st := &rangeStorage{Memory: storage.NewMemory(nil)}
	repo, err := icechunk.Create(ctx, st, nil)
	if err != nil {
		t.Fatal(err)
	}
	w, err := repo.WritableSession(ctx, "main")
	if err != nil {
		t.Fatal(err)
	}
	doc := fmt.Appendf(nil, `{"zarr_format":3,"node_type":"array","shape":[%d],"data_type":"uint8",
		"chunk_grid":{"name":"regular","configuration":{"chunk_shape":[%d]}},
		"chunk_key_encoding":{"name":"default","configuration":{"separator":"/"}},
		"fill_value":0,"codecs":[{"name":"bytes"}],"attributes":{}}`, size, size)
	if err := w.CreateNode(ctx, "/a", doc); err != nil {
		t.Fatal(err)
	}
	data := make([]byte, size)
	for i := range data {
		data[i] = byte(i % 251)
	}
	if err := w.SetChunk(ctx, "/a", []uint32{0}, data); err != nil {
		t.Fatal(err)
	}
	if _, err := w.Commit(ctx, "chunk", nil); err != nil {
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
	st.take()
	return fsys, st, data
}

// A chunk that is read in order takes few requests, however its reader asks
// for it. One that reads a little of a chunk fetches little more, and no
// open file holds more than 8 MiB.
func TestFSReadAhead(t *testing.T) {
	const kib, mib = 1 << 10, 1 << 20
	fsys, st, data := chunkFS(t, 20*mib)
	srv := httptest.NewServer(http.FileServerFS(fsys))
	defer srv.Close()
	serve := func(first, last int) func() ([]byte, error) {
		return func() ([]byte, error) {
			req, err := http.NewRequest("GET", srv.URL+"/a/c/0", nil)
			if err != nil {
				return nil, err
			}
			if last < len(data)-1 {
				req.Header.Set("Range", fmt.Sprintf("bytes=%d-%d", first, last))
			}
			resp, err := http.DefaultClient.Do(req)
			if err != nil {
				return nil, err
			}
			defer resp.Body.Close()
			return io.ReadAll(resp.Body)
		}
	}
	open := func(read func(f fs.File) ([]byte, error)) func() ([]byte, error) {
		return func() ([]byte, error) {
			f, err := fsys.Open("a/c/0")
			if err != nil {
				return nil, err
			}
			defer f.Close()
			return read(f)
		}
	}
	for _, c := range []struct {
		name            string
		want            []byte
		requests, bytes int // the most that it takes
		read            func() ([]byte, error)
	}{
		{"fs.ReadFile", data, 1, 20 * mib, func() ([]byte, error) { return fs.ReadFile(fsys, "a/c/0") }},
		{"os.CopyFS", data, 3, 20 * mib, func() ([]byte, error) {
			dir := t.TempDir()
			if err := os.CopyFS(dir, fsys); err != nil {
				return nil, err
			}
			return os.ReadFile(filepath.Join(dir, "a/c/0"))
		}},
		{"io.Copy", data, 3, 20 * mib, open(func(f fs.File) ([]byte, error) {
			var b bytes.Buffer
			_, err := io.Copy(&b, f)
			return b.Bytes(), err
		})},
		{"io.ReadAll", data, 14, 20 * mib, open(func(f fs.File) ([]byte, error) { return io.ReadAll(f) })},
		// The server first reads 512 bytes to find the type of the content.
		{"http.FileServerFS", data, 15, 20*mib + 512, serve(0, 20*mib-1)},
		{"http.FileServerFS, 1 MiB", data[mib : 2*mib], 10, 2*mib + 512, serve(mib, 2*mib-1)},
		{"http.FileServerFS, 1.5 MiB", data[mib:][:1536*kib], 10, 3*mib + 512, serve(mib, 2560*kib-1)},
		{"http.FileServerFS, 100 bytes", data[mib : mib+100], 2, 612, serve(mib, mib+99)},
		{"http.FileServerFS, 100 bytes after the first 512", data[512:612], 2, 612, serve(512, 611)},
		{"the first 100 bytes", data[:100], 1, 100, open(func(f fs.File) ([]byte, error) {
			p := make([]byte, 100)
			_, err := io.ReadFull(f, p)
			return p, err
		})},
		{"100 bytes of every MiB", bytes.Repeat(data[:100], 20), 20, 2000, open(func(f fs.File) ([]byte, error) {
			var out []byte
			for i := range 20 {
				if _, err := f.(io.Seeker).Seek(int64(i*mib/251*251), io.SeekStart); err != nil {
					return nil, err
				}
				p := make([]byte, 100)
				if _, err := io.ReadFull(f, p); err != nil {
					return nil, err
				}
				out = append(out, p...)
			}
			return out, nil
		})},
	} {
		got, err := c.read()
		if err != nil || !bytes.Equal(got, c.want) {
			t.Errorf("%s: %d bytes, %v, want %d", c.name, len(got), err, len(c.want))
		}
		reads, sum := st.take(), int64(0)
		for _, r := range reads {
			sum += r.Length
			if r.Length > 8*mib && c.name != "fs.ReadFile" {
				t.Errorf("%s: a request for %d bytes", c.name, r.Length)
			}
		}
		if len(reads) > c.requests || sum > int64(c.bytes) {
			t.Errorf("%s: %d requests for %d bytes, want at most %d for %d", c.name, len(reads), sum, c.requests, c.bytes)
		}
	}
}

// Whatever was read ahead, Read, Seek, ReadAt and WriteTo work on the bytes
// where the file stands, and Read fills what it is given up to the end.
func TestFSReadAheadIsCorrect(t *testing.T) {
	fsys, _, data := chunkFS(t, 300_000)
	size := int64(len(data))
	rng := rand.New(rand.NewPCG(1, 125))
	for range 50 {
		f, err := fsys.Open("a/c/0")
		if err != nil {
			t.Fatal(err)
		}
		at := int64(0)
		var done []string
		for range 40 {
			from := func(off int64, n int) []byte { return data[min(off, size):min(off+int64(n), size)] }
			var got, want []byte
			var err, wantErr error
			n := []int{0, 1, 10, 512, 5_000, 40_000, 200_000}[rng.IntN(7)]
			switch rng.IntN(8) {
			case 0:
				done = append(done, "WriteTo")
				var b bytes.Buffer
				_, err = f.(io.WriterTo).WriteTo(&b)
				got, want = b.Bytes(), from(at, len(data))
				at = max(at, size)
			case 1:
				off := rng.Int64N(size + 100)
				done = append(done, fmt.Sprintf("ReadAt(%d, %d)", n, off))
				p := make([]byte, n)
				n, err = f.(io.ReaderAt).ReadAt(p, off)
				got, want = p[:n], from(off, len(p))
				if len(want) < len(p) {
					wantErr = io.EOF
				}
			case 2, 3:
				to := rng.Int64N(size + 100)
				if rng.IntN(2) == 0 {
					to = max(0, at+int64(rng.IntN(2*n+1)-n)) // near by
				}
				done = append(done, fmt.Sprintf("Seek(%d)", to))
				var pos int64
				if pos, err = f.(io.Seeker).Seek(to-at, io.SeekCurrent); pos != to {
					t.Fatalf("%q: at %d", done, pos)
				}
				at = to
			default:
				done = append(done, fmt.Sprintf("Read(%d)", n))
				p := make([]byte, n)
				n, err = f.Read(p)
				got, want = p[:n], from(at, len(p))
				if len(want) < len(p) {
					wantErr = io.EOF
				}
				at += int64(n)
			}
			if err != wantErr || !bytes.Equal(got, want) {
				t.Fatalf("%q: %d bytes, %v, want %d, %v", done, len(got), err, len(want), wantErr)
			}
		}
		f.Close()
	}
}

// After a request has failed, Read has returned the bytes that came before,
// and goes on from there.
func TestFSReadAheadFails(t *testing.T) {
	fsys, st, data := chunkFS(t, 100_000)
	f, err := fsys.Open("a/c/0")
	if err != nil {
		t.Fatal(err)
	}
	defer f.Close()
	var got []byte
	read := func(n int, wantErr error) {
		t.Helper()
		p := make([]byte, n)
		n, err := f.Read(p)
		if !errors.Is(err, wantErr) {
			t.Errorf("Read(%d) after %d bytes: %d, %v, want %v", len(p), len(got), n, err, wantErr)
		}
		got = append(got, p[:n]...)
	}
	read(10, nil)
	read(10, nil) // and reads ahead
	boom := errors.New("boom")
	st.fail = boom
	read(50_000, boom)
	read(50_000, boom)
	if len(got) < 30_000 {
		t.Errorf("%d bytes before the failure, want also those read ahead", len(got))
	}
	st.fail = nil
	read(50_000, nil)
	read(50_000, io.EOF)
	if !bytes.Equal(got, data) {
		t.Errorf("read %d bytes, not the %d of the chunk", len(got), len(data))
	}
}

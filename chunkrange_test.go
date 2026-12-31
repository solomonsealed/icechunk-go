package icechunk

import (
	"context"
	"errors"
	"math"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"sync/atomic"
	"testing"

	"github.com/solomonsealed/icechunk-go/storage"
	"github.com/solomonsealed/icechunk-go/storage/httpstore"
)

// countedReads counts the reads of a storage.
type countedReads struct {
	storage.Storage
	n atomic.Int32
}

func (c *countedReads) Get(ctx context.Context, key string, opts *storage.GetOptions) ([]byte, error) {
	c.n.Add(1)
	return c.Storage.Get(ctx, key, opts)
}

// A native or virtual chunk ref whose offset and length add up to more than
// an int64 holds is malformed: a storage range is an int64 offset and
// length. Reading its chunk fails with ErrFormat before any storage is asked
// for a range. A ref of 10 bytes at offset 2^63-10 asked for a range whose
// end wrapped: the memory store sliced the object with it and panicked, and
// so did the HTTP and S3 stores when the server answered 200 with the whole
// object (#94, from the 23 December 2026 review).
func TestChunkRefBeyondInt64(t *testing.T) {
	ctx := context.Background()
	type extent struct{ offset, length uint64 }
	beyond := []extent{
		{math.MaxInt64 - 9, 10}, // the review's: it ends at 2^63
		{10, math.MaxInt64 - 9},
		{math.MaxInt64, 1},
		{0, 1 << 63},
		{1 << 63, 0},
		{math.MaxUint64, 1},
		{math.MaxUint64, math.MaxUint64},
	}
	fits := []extent{
		{2, 3},                   // inside the object
		{math.MaxInt64 - 10, 10}, // outside it, in a range that ends at math.MaxInt64
	}
	object := []byte("0123456789")

	r, st, _ := flagRepo(t)
	s := flagSession(t, r)
	refs := slices.Concat(fits, beyond)
	// An array of a chunk for each ref: flagArray has 2 elements a chunk.
	if err := s.SetMetadata(ctx, "/v", flagArray(2*len(refs))); err != nil {
		t.Fatal(err)
	}
	for i, c := range refs {
		at, ref := []uint32{uint32(i)}, &ChunkRef{Kind: VirtualChunk, Location: "s3://bucket/object", Offset: c.offset, Length: c.length}
		err := s.SetVirtualRef(ctx, "/v", at, VirtualRef{Location: ref.Location, Offset: c.offset, Length: c.length})
		if i < len(fits) {
			if err != nil {
				t.Fatal(err)
			}
			continue
		}
		// SetVirtualRef refuses these and records nothing (#105). Upstream
		// stores all but the empty one, so a manifest can hold such a ref all
		// the same.
		if got, rerr := s.ChunkRef(ctx, "/v", at); err == nil || !strings.Contains(err.Error(), "ends beyond") || got != nil || rerr != nil {
			t.Errorf("SetVirtualRef of %d bytes at offset %d: %v, recorded %+v, %v", c.length, c.offset, err, got, rerr)
		}
		if err := s.setChunkRef(at, ref, func() (*Node, error) { return s.nodeLocked("/v") }); err != nil {
			t.Fatal(err)
		}
	}
	if _, err := s.Commit(ctx, "virtual refs", nil); err != nil {
		t.Fatal(err)
	}

	dir := t.TempDir()
	if err := os.WriteFile(filepath.Join(dir, "object"), object, 0o600); err != nil {
		t.Fatal(err)
	}
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		w.Write(object) // 200 with the whole object, whatever Range asks for
	}))
	defer srv.Close()
	for name, objects := range map[string]storage.Storage{
		"memory": storage.NewMemory(map[string][]byte{"object": object}),
		"local":  storage.NewLocal(dir),
		"http":   httpstore.New(srv.URL, nil),
		"s3":     httpstore.NewS3(storage.S3Config{Bucket: "bucket", Endpoint: srv.URL, AccessKeyID: "AK", SecretAccessKey: "SK"}, nil),
	} {
		reads := &countedReads{Storage: objects}
		opened, err := Open(ctx, st, &Options{VirtualChunkContainers: map[string]storage.Storage{"s3://bucket/": reads}})
		if err != nil {
			t.Fatal(err)
		}
		sess, err := opened.ReadonlySession(ctx, AtBranch("main"))
		if err != nil {
			t.Fatal(err)
		}
		if data, _, err := sess.GetChunk(ctx, "/v", []uint32{0}); err != nil || string(data) != "234" {
			t.Errorf("%s: 3 bytes at offset 2: %q, %v", name, data, err)
		}
		// The store is asked for this one, and refuses it.
		if data, _, err := sess.GetChunk(ctx, "/v", []uint32{1}); err == nil || errors.Is(err, ErrFormat) {
			t.Errorf("%s: a ref that ends at math.MaxInt64: %q, %v: want the store's error", name, data, err)
		}
		asked := reads.n.Load()
		for i, c := range beyond {
			data, _, err := sess.GetChunk(ctx, "/v", []uint32{uint32(len(fits) + i)})
			if !errors.Is(err, ErrFormat) || !strings.Contains(err.Error(), "ends beyond") || data != nil {
				t.Errorf("%s: %d bytes at offset %d: %q, %v: want ErrFormat", name, c.length, c.offset, data, err)
			}
		}
		if refused := reads.n.Load() - asked; asked != int32(len(fits)) || refused != 0 {
			t.Errorf("%s: %d reads for the %d refs that fit, %d for those that do not", name, asked, len(fits), refused)
		}
	}

	// A native ref is checked as a virtual one is. An inline ref has no
	// range.
	id := ChunkID{1}
	if _, err := st.Put(ctx, chunksPrefix+id.String(), object, nil); err != nil {
		t.Fatal(err)
	}
	if data, err := r.fetchChunk(ctx, &ChunkRef{Kind: NativeChunk, ID: id, Offset: 2, Length: 3}, 0, -1); err != nil || string(data) != "234" {
		t.Errorf("native ref of 3 bytes at offset 2: %q, %v", data, err)
	}
	for _, c := range beyond {
		data, err := r.fetchChunk(ctx, &ChunkRef{Kind: NativeChunk, ID: id, Offset: c.offset, Length: c.length}, 0, -1)
		if !errors.Is(err, ErrFormat) || !strings.Contains(err.Error(), "ends beyond") || data != nil {
			t.Errorf("native ref of %d bytes at offset %d: %q, %v: want ErrFormat", c.length, c.offset, data, err)
		}
	}
	if data, err := r.fetchChunk(ctx, &ChunkRef{Kind: InlineChunk, Inline: object, Offset: math.MaxUint64, Length: math.MaxUint64}, 2, 3); err != nil || string(data) != "234" {
		t.Errorf("inline ref: %q, %v", data, err)
	}
}

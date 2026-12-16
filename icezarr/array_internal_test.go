package icezarr

import (
	"bytes"
	"context"
	"errors"
	"strings"
	"testing"

	icechunk "github.com/solomonsealed/icechunk-go"
	"github.com/solomonsealed/icechunk-go/storage"
	zarr "github.com/solomonsealed/zarr-go"
)

// TestWriteRetriesOnceWhenMetadataChanges: a chunk written while the
// array's zarr.json changes is checked against the new zarr.json and
// written again, once.
func TestWriteRetriesOnceWhenMetadataChanges(t *testing.T) {
	ctx := context.Background()
	repo, err := icechunk.Create(ctx, storage.NewMemory(nil), nil)
	if err != nil {
		t.Fatal(err)
	}
	s, err := repo.WritableSession(ctx, "main")
	if err != nil {
		t.Fatal(err)
	}
	spec := zarr.ArraySpec{Shape: []uint64{4}, ChunkShape: []uint64{2}, DataType: "uint8"}
	if _, err := CreateArray(ctx, s, "a", spec, nil); err != nil {
		t.Fatal(err)
	}
	c, err := newChunkSource(s, "a")
	if err != nil {
		t.Fatal(err)
	}
	// doc returns the array's zarr.json with chunks of chunk elements and
	// attribute k set to v.
	doc := func(v int, chunk uint64) []byte {
		sp := spec
		sp.ChunkShape = []uint64{chunk}
		sp.Attributes = map[string]any{"k": v}
		b, err := sp.Metadata()
		if err != nil {
			t.Fatal(err)
		}
		return b
	}
	// write writes chunk 0, the zarr.json changing before each of the
	// first changes attempts to record it.
	version := 0
	write := func(changes int, chunk uint64) (attempts int, err error) {
		err = c.write(ctx, func(zarrJSON []byte) error {
			attempts++
			if attempts <= changes {
				version++
				if err := s.SetMetadata(ctx, "/a", doc(version, chunk)); err != nil {
					t.Fatal(err)
				}
			}
			return c.h.SetChunk(ctx, []uint32{0}, []byte{1, 2}, zarrJSON)
		})
		return attempts, err
	}

	if n, err := write(0, 2); err != nil || n != 1 {
		t.Errorf("unchanged: %d attempts, %v", n, err)
	}
	if n, err := write(1, 2); err != nil || n != 2 {
		t.Errorf("changed once: %d attempts, %v", n, err)
	}
	if n, err := write(2, 2); !errors.Is(err, icechunk.ErrMetadataChanged) || n != 2 {
		t.Errorf("changed twice: %d attempts, %v", n, err)
	}
	// A zarr.json that lays chunks out otherwise is refused on the retry.
	if n, err := write(1, 4); err == nil || !strings.Contains(err.Error(), "reopen the array") || n != 1 {
		t.Errorf("chunk layout changed: %d attempts, %v", n, err)
	}
	if data, _, err := c.h.GetChunk(ctx, []uint32{0}); err != nil || !bytes.Equal(data, []byte{1, 2}) {
		t.Errorf("chunk 0: %v, %v", data, err)
	}
}

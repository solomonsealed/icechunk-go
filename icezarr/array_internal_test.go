package icezarr

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"slices"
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

// TestRepairKeepsConcurrentChanges: the repair stored before the first
// write replaces only the zarr.json it was made from. A zarr.json changed
// meanwhile is repaired in its turn, once; an array that replaced the
// array is left as it is, and the write fails.
func TestRepairKeepsConcurrentChanges(t *testing.T) {
	ctx := context.Background()
	// stored is a uint8 array of shape [4] with a chunk size of 0, which
	// zarr-go reads as 1 and stores repaired before the first write.
	stored := func(attrs string) []byte {
		return []byte(`{"zarr_format":3,"node_type":"array","shape":[4],"data_type":"uint8",` +
			`"chunk_grid":{"name":"regular","configuration":{"chunk_shape":[0]}},` +
			`"chunk_key_encoding":{"name":"default","configuration":{"separator":"/"}},` +
			`"fill_value":0,"codecs":[{"name":"bytes"}],"attributes":` + attrs + `}`)
	}
	other, err := zarr.ArraySpec{Shape: []uint64{8}, ChunkShape: []uint64{4}, DataType: "float64"}.Metadata()
	if err != nil {
		t.Fatal(err)
	}
	for _, c := range []struct {
		name string
		// change changes /a before the i-th repair is stored, from 1.
		change func(s *icechunk.Session, i int) error
		err    error
		// check checks the zarr.json of /a after the write.
		check func(doc []byte) error
	}{
		{
			name: "attributes set",
			change: func(s *icechunk.Session, i int) error {
				if i > 1 {
					return nil
				}
				return s.SetMetadata(ctx, "/a", stored(`{"set":"concurrently"}`))
			},
			check: func(doc []byte) error {
				m, err := zarr.ParseMetadata(doc)
				if err != nil {
					return err
				}
				var attrs struct {
					Attributes map[string]any `json:"attributes"`
				}
				if err := json.Unmarshal(doc, &attrs); err != nil {
					return err
				}
				if m.RepairPending() || !slices.Equal(m.ChunkShape, []uint64{1}) || attrs.Attributes["set"] != "concurrently" {
					return fmt.Errorf("not the concurrent change, repaired: %s", doc)
				}
				return nil
			},
		},
		{
			name: "attributes set before each repair",
			change: func(s *icechunk.Session, i int) error {
				return s.SetMetadata(ctx, "/a", stored(fmt.Sprintf(`{"i":%d}`, i)))
			},
			err: icechunk.ErrMetadataChanged,
			check: func(doc []byte) error {
				if !bytes.Equal(doc, stored(`{"i":2}`)) {
					return fmt.Errorf("not the last change: %s", doc)
				}
				return nil
			},
		},
		{
			name: "array replaced",
			change: func(s *icechunk.Session, i int) error {
				if err := s.DeleteNode(ctx, "/a"); err != nil {
					return err
				}
				return s.CreateNode(ctx, "/a", other)
			},
			err: icechunk.ErrNodeNotFound,
			check: func(doc []byte) error {
				if !bytes.Equal(doc, other) {
					return fmt.Errorf("not the new array's: %s", doc)
				}
				return nil
			},
		},
	} {
		t.Run(c.name, func(t *testing.T) {
			repo, err := icechunk.Create(ctx, storage.NewMemory(nil), nil)
			if err != nil {
				t.Fatal(err)
			}
			s, err := repo.WritableSession(ctx, "main")
			if err != nil {
				t.Fatal(err)
			}
			if err := s.SetMetadata(ctx, "/a", stored(`{}`)); err != nil {
				t.Fatal(err)
			}
			a, err := OpenArray(ctx, s, "/a", nil)
			if err != nil {
				t.Fatal(err)
			}
			repairs := 0
			testHookBeforeRepair = func() {
				repairs++
				if err := c.change(s, repairs); err != nil {
					t.Error(err)
				}
			}
			t.Cleanup(func() { testHookBeforeRepair = nil })
			one, err := zarr.FromSlice([]uint64{1}, []uint8{7})
			if err != nil {
				t.Fatal(err)
			}
			err = a.Write(ctx, []uint64{0}, one)
			if c.err == nil && err != nil || !errors.Is(err, c.err) {
				t.Errorf("write: %v, want %v", err, c.err)
			}
			n, err := s.Node("/a")
			if err != nil {
				t.Fatal(err)
			}
			if err := c.check(n.ZarrMetadata); err != nil {
				t.Errorf("zarr.json after the write: %v", err)
			}
		})
	}
}

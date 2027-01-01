package icezarr

import (
	"bytes"
	"cmp"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"math"
	"sync"
	"sync/atomic"

	icechunk "github.com/solomonsealed/icechunk-go"
	zarr "github.com/solomonsealed/zarr-go"
)

// OpenArray opens the array at path of the session for typed,
// region-based reads (and, in a writable session, writes). The array
// stays bound to the node it was opened on (see icechunk.ArrayHandle):
// after a commit it reads what the commit stored, and once the session
// deletes the node, or replaces it with another at the same path, reads
// and writes through it fail with icechunk.ErrNodeNotFound. Arrays opened
// through a Store are bound to their path instead. With nil opts, the
// array reads and writes with the repository's Options.Concurrency.
func OpenArray(ctx context.Context, s *icechunk.Session, path string, opts *zarr.Options) (*zarr.Array, error) {
	src, err := newChunkSource(s, path)
	if err != nil {
		return nil, err
	}
	if opts == nil {
		opts = &zarr.Options{Concurrency: s.Repository().Options().Concurrency}
	}
	return zarr.NewArrayFromMetadata(src.meta, src, opts)
}

// CreateArray creates an array from a spec, with any missing parent
// groups (see icechunk.Session.CreateNode), and opens it as OpenArray
// does. As with upstream's store, any chunk key encoding is accepted, but
// chunks can be written through the array only under the "default" one
// with separator "/".
func CreateArray(ctx context.Context, s *icechunk.Session, path string, spec zarr.ArraySpec, opts *zarr.Options) (*zarr.Array, error) {
	doc, err := spec.Metadata()
	if err != nil {
		return nil, err
	}
	if err := s.CreateNode(ctx, path, doc); err != nil {
		return nil, err
	}
	return OpenArray(ctx, s, path, opts)
}

// chunkSource adapts an array handle to zarr.ChunkWriter. Before writing,
// it checks the array's zarr.json, and has the handle record a chunk only
// under the zarr.json it checked.
type chunkSource struct {
	h    *icechunk.ArrayHandle
	meta *zarr.Metadata // as the array was opened
	doc  []byte         // the zarr.json meta was read from

	// vetted is the last zarr.json that vet accepted for writes.
	vetted atomic.Pointer[[]byte]
	// prepMu serializes the writes that find their array's zarr.json
	// changed, so that a repair is stored once (see prepareWrite).
	prepMu sync.Mutex
}

func newChunkSource(s *icechunk.Session, path string) (*chunkSource, error) {
	h, err := s.ArrayHandle(path)
	if err != nil {
		return nil, err
	}
	n, err := h.Node()
	if err != nil {
		return nil, err
	}
	meta, err := zarr.ParseMetadata(n.ZarrMetadata)
	if err != nil {
		return nil, err
	}
	return &chunkSource{h: h, meta: meta, doc: n.ZarrMetadata}, nil
}

// prepareWrite runs before a chunk is written or deleted through the
// array, and returns the zarr.json to write it under. When the node's
// zarr.json is not the one last vetted, the session may have replaced it
// since the array was opened: vet then checks it again. And, as
// zarr-python 3.4.2 does through upstream's store, a stored document whose
// repair moves chunks (a chunk size of 0 read as 1, or as the inner chunk
// size of a shard; see zarr.Metadata.RepairPending) is stored repaired
// before the first chunk, so that readers of the stored document find the
// chunks written under the repaired one.
func (c *chunkSource) prepareWrite(ctx context.Context) ([]byte, error) {
	n, err := c.h.Node()
	if err != nil {
		return nil, err
	}
	if c.isVetted(n.ZarrMetadata) {
		return n.ZarrMetadata, nil
	}
	c.prepMu.Lock()
	defer c.prepMu.Unlock()
	if n, err = c.h.Node(); err != nil { // another write may have stored the repair
		return nil, err
	}
	m, err := c.vet(n)
	if err != nil {
		return nil, err
	}
	if !m.RepairPending() {
		return n.ZarrMetadata, nil
	}
	doc, err := m.Document()
	if err != nil {
		return nil, err
	}
	if testHookBeforeRepair != nil {
		testHookBeforeRepair()
	}
	// Stored only over the zarr.json it repairs: one the session changed
	// since is vetted again (see write), and an array that replaced this
	// one is left alone.
	if err := c.h.SetMetadata(ctx, doc, n.ZarrMetadata); err != nil {
		return nil, err
	}
	if n, err = c.h.Node(); err != nil {
		return nil, err
	}
	if m, err = c.vet(n); err != nil {
		return nil, err
	}
	if m.RepairPending() {
		return nil, fmt.Errorf("icezarr: array %s: its zarr.json was replaced during the write; write again", n.Path)
	}
	return n.ZarrMetadata, nil
}

// testHookBeforeRepair, if not nil, runs just before prepareWrite stores
// a repair: tests change the array there.
var testHookBeforeRepair func()

// vet checks that n, the array's node, lays out chunks as it did when the
// array was opened, under keys upstream's store can address (see
// checkChunkKeys), and returns its metadata. Writes skip vetting while the
// zarr.json stays one that vet accepted and that needs no repair stored.
func (c *chunkSource) vet(n *icechunk.Node) (*zarr.Metadata, error) {
	m := c.meta
	if !bytes.Equal(n.ZarrMetadata, c.doc) {
		var err error
		if m, err = zarr.ParseMetadata(n.ZarrMetadata); err != nil {
			return nil, fmt.Errorf("icezarr: array %s: %w", n.Path, err)
		}
		was, err := chunkLayout(c.meta)
		is, err2 := chunkLayout(m)
		if err := cmp.Or(err, err2); err != nil {
			return nil, fmt.Errorf("icezarr: array %s: %w", n.Path, err)
		}
		if is != was {
			return nil, fmt.Errorf("icezarr: array %s: its zarr.json has changed since the array was opened; reopen the array to write to it", n.Path)
		}
	}
	if err := checkChunkKeys(n.Path, m); err != nil {
		return nil, err
	}
	if !m.RepairPending() {
		c.vetted.Store(&n.ZarrMetadata)
	}
	return m, nil
}

func (c *chunkSource) isVetted(doc []byte) bool {
	v := c.vetted.Load()
	return v != nil && bytes.Equal(*v, doc)
}

// write records a chunk write or deletion under the zarr.json prepareWrite
// returns. If the zarr.json changes before the write, or the repair
// prepareWrite stores, is recorded, it is checked again and the write
// retried, once.
func (c *chunkSource) write(ctx context.Context, record func(zarrJSON []byte) error) error {
	for retried := false; ; retried = true {
		doc, err := c.prepareWrite(ctx)
		if err == nil {
			err = record(doc)
		}
		if retried || !errors.Is(err, icechunk.ErrMetadataChanged) {
			return err
		}
	}
}

// checkChunkKeys refuses arrays whose chunks zarr clients would look for
// under keys other than "<path>/c/<i>/<j>": upstream's store addresses
// chunks only by those keys (the "default" chunk key encoding with "/"),
// and refuses any other.
func checkChunkKeys(path string, m *zarr.Metadata) error {
	if k := m.ChunkKeyEncoding; k.Name != "default" || k.Separator != "/" {
		return fmt.Errorf("%w: array %s: Icechunk stores chunks only under the \"default\" chunk key encoding with separator \"/\", not %q with %q", icechunk.ErrInvalidMetadata, path, k.Name, cmp.Or(k.Template, k.Separator))
	}
	return nil
}

// chunkLayout describes where an array's chunks lie: its chunk grid and the
// inner chunk shape of a sharded array. The grid is as zarr-go writes it,
// which is the same for equal grids and names a run of equal chunks once: a
// rectilinear grid can have more chunks than anyone could list.
func chunkLayout(m *zarr.Metadata) (string, error) {
	raw, err := m.Document()
	if err != nil {
		return "", err
	}
	var doc struct {
		ChunkGrid json.RawMessage `json:"chunk_grid"`
	}
	if err := json.Unmarshal(raw, &doc); err != nil {
		return "", err
	}
	b := bytes.NewBuffer(doc.ChunkGrid)
	for _, c := range m.Codecs {
		if c.Name == "sharding_indexed" {
			var cfg struct {
				ChunkShape []uint64 `json:"chunk_shape"`
			}
			json.Unmarshal(c.Configuration, &cfg)
			fmt.Fprint(b, " ", cfg.ChunkShape)
			break
		}
	}
	return b.String(), nil
}

// chunkIndices converts zarr's chunk coordinates to Icechunk's.
func chunkIndices(coords []uint64) ([]uint32, error) {
	out := make([]uint32, len(coords))
	for i, c := range coords {
		if c > math.MaxUint32 {
			return nil, fmt.Errorf("icezarr: chunk coordinate %d out of range", c)
		}
		out[i] = uint32(c)
	}
	return out, nil
}

func (c *chunkSource) GetChunk(ctx context.Context, coords []uint64, r zarr.ByteRange) ([]byte, bool, error) {
	idx, err := chunkIndices(coords)
	if err != nil {
		return nil, false, err
	}
	length := r.Length
	if length == 0 { // to the end, or a suffix
		length = -1
	}
	return c.h.GetChunkRange(ctx, idx, r.Offset, length)
}

// SetChunk and DeleteChunk make chunkSource a zarr.ChunkWriter.
func (c *chunkSource) SetChunk(ctx context.Context, coords []uint64, data []byte) error {
	idx, err := chunkIndices(coords)
	if err != nil {
		return err
	}
	return c.write(ctx, func(doc []byte) error { return c.h.SetChunk(ctx, idx, data, doc) })
}

func (c *chunkSource) DeleteChunk(ctx context.Context, coords []uint64) error {
	idx, err := chunkIndices(coords)
	if err != nil {
		return err
	}
	return c.write(ctx, func(doc []byte) error { return c.h.DeleteChunk(ctx, idx, doc) })
}

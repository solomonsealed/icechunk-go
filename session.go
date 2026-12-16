package icechunk

import (
	"bytes"
	"cmp"
	"context"
	"encoding/json"
	"fmt"
	"iter"
	"math"
	"sort"
	"strings"
	"sync"
	"sync/atomic"

	"github.com/solomonsealed/icechunk-go/internal/pyjson"
	zarr "github.com/solomonsealed/zarr-go"
)

// Session is a view of one snapshot. Read-only sessions come from
// Repository.ReadonlySession; writable ones from Repository.WritableSession,
// whose reads include the session's uncommitted changes. Sessions are safe
// for concurrent use.
type Session struct {
	repo *Repository
	snap *Snapshot
	id   SnapshotID

	// Writable sessions only.
	branch string
	mu     sync.RWMutex
	cs     *changeSet // nil when read-only (or after a successful commit)
	// gen counts the changes to what the session's nodes are: nodes
	// created, changed or deleted, and commits. Array handles look their
	// node up again when it moves (see chunkSource). Guarded by mu.
	gen uint64
	// config is the repository's stored config when the session started.
	config any
}

// Writable reports whether the session accepts changes.
func (s *Session) Writable() bool {
	s.mu.RLock()
	defer s.mu.RUnlock()
	return s.cs != nil
}

// Branch returns the branch a writable session commits to.
func (s *Session) Branch() string { return s.branch }

// SnapshotID returns the id of the snapshot being read (for a writable
// session: its base snapshot, or the new one after Commit).
func (s *Session) SnapshotID() SnapshotID {
	s.mu.RLock()
	defer s.mu.RUnlock()
	return s.id
}

// Snapshot returns the decoded snapshot (see SnapshotID).
func (s *Session) Snapshot() *Snapshot {
	s.mu.RLock()
	defer s.mu.RUnlock()
	return s.snap
}

// Repository returns the repository the session reads from.
func (s *Session) Repository() *Repository { return s.repo }

// Node returns the array or group at path ("/", "/a/b" or "a/b").
func (s *Session) Node(path string) (*Node, error) { return s.node(path) }

// Nodes returns all arrays and groups, sorted by path. Nodes may share the
// slices they hold (see Snapshot.Nodes): treat them as read-only.
func (s *Session) Nodes() ([]*Node, error) { return s.nodes() }

func (s *Session) arrayNode(path string) (*Node, error) {
	n, err := s.node(path)
	if err != nil {
		return nil, err
	}
	if n.Type != ArrayNode {
		return nil, fmt.Errorf("%w: %s", ErrNotAnArray, n.Path)
	}
	return n, nil
}

// ChunkRef returns the reference for the chunk at coords of the array at
// path, or nil if that chunk was never written (readers use the fill value).
func (s *Session) ChunkRef(ctx context.Context, path string, coords []uint32) (*ChunkRef, error) {
	n, err := s.arrayNode(path)
	if err != nil {
		return nil, err
	}
	return s.chunkRef(ctx, n, coords)
}

func (s *Session) chunkRef(ctx context.Context, n *Node, coords []uint32) (*ChunkRef, error) {
	if ref, edited := s.sessionChunk(n, coords); edited {
		return ref, nil
	}
	return s.storedChunkRef(ctx, n, coords)
}

// storedChunkRef looks a chunk up in the manifests of n, leaving out the
// session's edits.
func (s *Session) storedChunkRef(ctx context.Context, n *Node, coords []uint32) (*ChunkRef, error) {
	a := n.Array
	if len(a.Manifests) == 0 || !a.validChunkCoord(coords) {
		return nil, nil
	}
	for i := range a.Manifests {
		mr := &a.Manifests[i]
		if !mr.contains(coords) {
			continue
		}
		m, err := s.repo.manifest(s.repo.reqArray(ctx, n.Path), mr.ID)
		if err != nil {
			return nil, err
		}
		ref, found, err := m.lookup(n.ID, coords)
		if err != nil || found {
			return ref, err
		}
		// Extents of an array's manifests never overlap: not found means absent.
		return nil, nil
	}
	return nil, nil
}

// GetChunk returns the encoded bytes of a chunk. ok is false when the chunk
// was never written.
func (s *Session) GetChunk(ctx context.Context, path string, coords []uint32) (data []byte, ok bool, err error) {
	return s.GetChunkRange(ctx, path, coords, 0, -1)
}

// GetChunkRange returns length encoded bytes of a chunk starting at offset
// (length < 0 reads to the end). ok is false when the chunk was never written.
func (s *Session) GetChunkRange(ctx context.Context, path string, coords []uint32, offset, length int64) ([]byte, bool, error) {
	n, err := s.arrayNode(path)
	if err != nil {
		return nil, false, err
	}
	ref, err := s.chunkRef(ctx, n, coords)
	if err != nil || ref == nil {
		return nil, false, err
	}
	data, err := s.repo.fetchChunk(s.repo.reqChunk(ctx, n.Path, coords), ref, offset, length)
	return data, err == nil, err
}

// ChunkEntry pairs chunk coordinates with their reference.
type ChunkEntry struct {
	Coords []uint32
	Ref    *ChunkRef
}

// ChunkRefs yields every written chunk of the array at path. Each manifest's
// refs come out in coordinate order.
func (s *Session) ChunkRefs(ctx context.Context, path string) iter.Seq2[ChunkEntry, error] {
	return s.chunkRefs(ctx, path, nil)
}

// chunkRefs is ChunkRefs, skipping the manifests that hold no chunk whose
// leading coordinates are lead.
func (s *Session) chunkRefs(ctx context.Context, path string, lead []uint32) iter.Seq2[ChunkEntry, error] {
	return func(yield func(ChunkEntry, error) bool) {
		n, err := s.arrayNode(path)
		if err != nil {
			yield(ChunkEntry{}, err)
			return
		}
		// Session edits replace what the manifests hold for those chunks.
		var edits map[string]chunkEntry
		isNew := false
		s.mu.RLock()
		if s.cs != nil {
			edits = make(map[string]chunkEntry, len(s.cs.chunks[n.ID]))
			for k, e := range s.cs.chunks[n.ID] {
				edits[k] = e
			}
			if nn, ok := s.cs.newNodes[n.Path]; ok && nn.ID == n.ID {
				isNew = true
			}
		}
		s.mu.RUnlock()
		stop := fmt.Errorf("stop")
		if !isNew {
			for i := range n.Array.Manifests {
				mr := &n.Array.Manifests[i]
				if !mr.contains(lead) {
					continue
				}
				m, err := s.repo.manifest(s.repo.reqArray(ctx, n.Path), mr.ID)
				if err != nil {
					yield(ChunkEntry{}, err)
					return
				}
				err = m.forEach(n.ID, func(coords []uint32, ref *ChunkRef) error {
					if !mr.contains(coords) || !n.Array.validChunkCoord(coords) {
						return nil
					}
					if _, edited := edits[coordsKey(coords)]; edited {
						return nil
					}
					if !yield(ChunkEntry{Coords: coords, Ref: ref}, nil) {
						return stop
					}
					return nil
				})
				if err == stop {
					return
				}
				if err != nil {
					yield(ChunkEntry{}, err)
					return
				}
			}
		}
		for _, e := range sortedEdits(edits) {
			if e.ref == nil || !n.Array.validChunkCoord(e.coords) {
				continue
			}
			if !yield(ChunkEntry{Coords: e.coords, Ref: e.ref}, nil) {
				return
			}
		}
	}
}

func sortedEdits(m map[string]chunkEntry) []chunkEntry {
	out := make([]chunkEntry, 0, len(m))
	for _, e := range m {
		out = append(out, e)
	}
	sort.Slice(out, func(i, j int) bool { return compareCoords(out[i].coords, out[j].coords) < 0 })
	return out
}

// OpenArray opens the array at path for typed, region-based reads (and,
// in a writable session, writes). The array stays bound to the node it was
// opened on: after a commit it reads what the commit stored, and once the
// session deletes the node, or replaces it with another at the same path,
// reads and writes through it fail with ErrNodeNotFound.
func (s *Session) OpenArray(ctx context.Context, path string) (*zarr.Array, error) {
	n, err := s.arrayNode(path)
	if err != nil {
		return nil, err
	}
	meta, err := zarr.ParseMetadata(n.ZarrMetadata)
	if err != nil {
		return nil, err
	}
	src := &chunkSource{s: s, id: n.ID, path: n.Path, meta: meta, doc: n.ZarrMetadata, layout: chunkLayout(meta)}
	return zarr.NewArrayFromMetadata(meta, src, &zarr.Options{Concurrency: s.repo.opts.Concurrency})
}

// Attributes returns the attributes of the array or group at path, as
// zarr-python reads them: integers exact (as int64, as uint64 above
// int64's range, or as json.Number beyond 64 bits), other numbers as
// float64, Python's bare NaN, Infinity and -Infinity included.
func (s *Session) Attributes(path string) (map[string]any, error) {
	n, err := s.node(path)
	if err != nil {
		return nil, err
	}
	attrs, err := pyjson.Attributes(n.ZarrMetadata)
	if err != nil {
		return nil, fmt.Errorf("%w: %s: %v", ErrInvalidMetadata, n.Path, err)
	}
	return attrs, nil
}

// chunkSource adapts one array node to zarr.ChunkSource. It stays bound to
// the node the array was opened on, not to its path: once that node is
// deleted, or replaced by another at the same path, reads and writes
// through it fail with ErrNodeNotFound. It follows the node across the
// session's commits, so that an array opened before a commit reads what the
// commit stored, as one opened after it does.
type chunkSource struct {
	s      *Session
	id     NodeID
	path   string
	meta   *zarr.Metadata // as the array was opened
	doc    []byte         // the zarr.json meta was read from
	layout string         // chunkLayout(meta)

	// cur is the node as of a generation of the session (Session.gen).
	cur atomic.Pointer[genNode]
	// vetted is the last zarr.json that vet accepted for writes.
	vetted atomic.Pointer[[]byte]
	// prepMu serializes the writes that find their array's zarr.json
	// changed, so that a repair is stored once (see prepareWrite).
	prepMu sync.Mutex
}

// node returns the array's node as the session now sees it.
func (c *chunkSource) node() (*Node, error) {
	c.s.mu.RLock()
	defer c.s.mu.RUnlock()
	return c.nodeLocked()
}

// nodeLocked is node, for callers holding the session's lock.
func (c *chunkSource) nodeLocked() (*Node, error) {
	s := c.s
	if g := c.cur.Load(); g != nil && g.gen == s.gen {
		return g.n, nil
	}
	n, err := s.nodeLocked(c.path)
	if err != nil {
		return nil, err
	}
	if n.ID != c.id {
		return nil, c.replaced()
	}
	c.cur.Store(&genNode{n: n, gen: s.gen})
	return n, nil
}

func (c *chunkSource) replaced() error {
	return fmt.Errorf("%w: %s was replaced since the array was opened", ErrNodeNotFound, c.path)
}

// prepareWrite runs before a chunk is written or deleted through the array
// and returns the array's node. When the node's zarr.json is not the one
// last vetted, the session may have replaced it since the array was opened:
// vet then checks it again. And, as zarr-python 3.4.2 does through
// upstream's store, a stored document whose repair moves chunks (a chunk
// size of 0 read as 1, or as the inner chunk size of a shard; see
// zarr.Metadata.RepairPending) is stored repaired before the first chunk,
// so that readers of the stored document find the chunks written under the
// repaired one.
func (c *chunkSource) prepareWrite(ctx context.Context) (*Node, error) {
	n, err := c.node()
	if err != nil || c.isVetted(n) {
		return n, err
	}
	c.prepMu.Lock()
	defer c.prepMu.Unlock()
	if n, err = c.node(); err != nil { // another write may have stored the repair
		return nil, err
	}
	m, err := c.vet(n)
	if err != nil || !m.RepairPending() {
		return n, err
	}
	doc, err := m.Document()
	if err != nil {
		return nil, err
	}
	if err := c.s.SetMetadata(ctx, n.Path, doc); err != nil {
		return nil, err
	}
	if n, err = c.node(); err != nil {
		return nil, err
	}
	_, err = c.vet(n)
	return n, err
}

// vet checks that n, the array's node, lays out chunks as it did when the
// array was opened, under keys upstream's store can address (see
// checkChunkKeys), and returns its metadata. Writes skip vetting while the
// zarr.json stays one that vet accepted and that needs no repair stored.
func (c *chunkSource) vet(n *Node) (*zarr.Metadata, error) {
	m := c.meta
	if !bytes.Equal(n.ZarrMetadata, c.doc) {
		var err error
		if m, err = zarr.ParseMetadata(n.ZarrMetadata); err != nil {
			return nil, fmt.Errorf("icechunk: array %s: %w", n.Path, err)
		}
		if chunkLayout(m) != c.layout {
			return nil, fmt.Errorf("icechunk: array %s: its zarr.json has changed since the array was opened; reopen the array to write to it", n.Path)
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

func (c *chunkSource) isVetted(n *Node) bool {
	v := c.vetted.Load()
	return v != nil && bytes.Equal(*v, n.ZarrMetadata)
}

// checkWrite accepts the node a chunk written through the array is about to
// be recorded on, which the session's lock keeps from changing meanwhile:
// it must be the array's own, its zarr.json vetted.
func (c *chunkSource) checkWrite(n *Node) error {
	if n.ID != c.id {
		return c.replaced()
	}
	if c.isVetted(n) {
		return nil
	}
	m, err := c.vet(n)
	if err == nil && m.RepairPending() {
		err = fmt.Errorf("icechunk: array %s: its zarr.json was replaced during the write; write again", n.Path)
	}
	return err
}

// checkChunkKeys refuses arrays whose chunks zarr clients would look for
// under keys other than "<path>/c/<i>/<j>": upstream's store addresses
// chunks only by those keys (the "default" chunk key encoding with "/"),
// and refuses any other.
func checkChunkKeys(path string, m *zarr.Metadata) error {
	if k := m.ChunkKeyEncoding; k.Name != "default" || k.Separator != "/" {
		return fmt.Errorf("%w: array %s: Icechunk stores chunks only under the \"default\" chunk key encoding with separator \"/\", not %q with %q", ErrInvalidMetadata, path, k.Name, cmp.Or(k.Template, k.Separator))
	}
	return nil
}

// chunkLayout describes where an array's chunks lie: its regular chunk
// shape, or the chunk edges along each axis of a rectilinear grid, and the
// inner chunk shape of a sharded array.
func chunkLayout(m *zarr.Metadata) string {
	var b strings.Builder
	if grid := m.GridShape(); len(m.ChunkShape) == len(grid) {
		fmt.Fprint(&b, m.ChunkShape)
	} else {
		for d := range grid {
			coords := make([]uint64, len(grid))
			b.WriteString("[")
			for i := range grid[d] {
				coords[d] = i
				_, shape := m.ChunkBounds(coords)
				fmt.Fprint(&b, " ", shape[d])
			}
			b.WriteString("]")
		}
	}
	for _, c := range m.Codecs {
		if c.Name == "sharding_indexed" {
			var cfg struct {
				ChunkShape []uint64 `json:"chunk_shape"`
			}
			json.Unmarshal(c.Configuration, &cfg)
			fmt.Fprint(&b, " ", cfg.ChunkShape)
			break
		}
	}
	return b.String()
}

// chunkIndices converts zarr's chunk coordinates to Icechunk's.
func chunkIndices(coords []uint64) ([]uint32, error) {
	out := make([]uint32, len(coords))
	for i, c := range coords {
		if c > math.MaxUint32 {
			return nil, fmt.Errorf("icechunk: chunk coordinate %d out of range", c)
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
	// The node and the session's edit of the chunk are read together, so
	// that a commit in between cannot hide the chunk from both.
	c.s.mu.RLock()
	n, err := c.nodeLocked()
	var ref *ChunkRef
	edited := false
	if err == nil {
		ref, edited = c.s.sessionChunkLocked(n, idx)
	}
	c.s.mu.RUnlock()
	if err == nil && !edited {
		ref, err = c.s.storedChunkRef(ctx, n, idx)
	}
	if err != nil || ref == nil {
		return nil, false, err
	}
	// Chunk sizes are known from the manifest, so suffix ranges (for
	// shard indexes) need no extra request.
	off, length := r.Offset, r.Length
	if off < 0 {
		length = -off
		off += int64(ref.Size()) // out of range if the suffix is longer than the chunk
	} else if length == 0 {
		length = -1
	}
	data, err := c.s.repo.fetchChunk(c.s.repo.reqChunk(ctx, n.Path, idx), ref, off, length)
	return data, err == nil, err
}

// SetChunk and DeleteChunk make chunkSource a zarr.ChunkWriter for
// writable sessions.
func (c *chunkSource) SetChunk(ctx context.Context, coords []uint64, data []byte) error {
	idx, err := chunkIndices(coords)
	if err != nil {
		return err
	}
	n, err := c.prepareWrite(ctx)
	if err != nil {
		return err
	}
	return c.s.putChunk(ctx, n, idx, data, c.checkWrite)
}

func (c *chunkSource) DeleteChunk(ctx context.Context, coords []uint64) error {
	idx, err := chunkIndices(coords)
	if err != nil {
		return err
	}
	n, err := c.prepareWrite(ctx)
	if err != nil {
		return err
	}
	if err := c.s.checkCoords(n, idx); err != nil {
		return err
	}
	return c.s.setChunkRef(n.Path, idx, nil, c.checkWrite)
}

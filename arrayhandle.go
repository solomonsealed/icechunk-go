package icechunk

import (
	"bytes"
	"context"
	"fmt"
	"sync/atomic"
)

// ArrayHandle reads and writes the chunks of one array of a session, for
// array libraries to build on (package icezarr builds zarr-go arrays on
// it). It is bound to the array's node, not to its path: once the session
// deletes the node, or replaces it with another at the same path, reads
// and writes through the handle fail with ErrNodeNotFound. It follows the
// node across the session's commits, so that a handle made before a
// commit reads what the commit stored, as one made after it does. It is
// safe for concurrent use.
type ArrayHandle struct {
	s    *Session
	id   NodeID
	path string
	// cur is the node as of a generation of the session (Session.gen).
	cur atomic.Pointer[genNode]
}

type genNode struct {
	n   *Node
	gen uint64
}

// ArrayHandle returns a handle on the array now at path.
func (s *Session) ArrayHandle(path string) (*ArrayHandle, error) {
	n, err := s.arrayNode(path)
	if err != nil {
		return nil, err
	}
	return &ArrayHandle{s: s, id: n.ID, path: n.Path}, nil
}

// Session returns the session the handle reads and writes.
func (h *ArrayHandle) Session() *Session { return h.s }

// Path returns the path of the handle's array, such as "/a/b".
func (h *ArrayHandle) Path() string { return h.path }

// Node returns the handle's array as the session now sees it, with its
// current zarr.json and shape, or ErrNodeNotFound once it is deleted or
// replaced. The slices of the node are read-only (see Session.Node).
func (h *ArrayHandle) Node() (*Node, error) {
	n, err := h.node()
	if err != nil {
		return nil, err
	}
	return n.clone(), nil
}

// node is Node, whose result the callers must not change.
func (h *ArrayHandle) node() (*Node, error) {
	h.s.mu.RLock()
	defer h.s.mu.RUnlock()
	return h.nodeLocked()
}

// nodeLocked is node, for callers holding the session's lock.
func (h *ArrayHandle) nodeLocked() (*Node, error) {
	s := h.s
	if g := h.cur.Load(); g != nil && g.gen == s.gen {
		return g.n, nil
	}
	n, err := s.chunkNodeLocked(h.path)
	if err != nil {
		return nil, err
	}
	if n.ID != h.id {
		return nil, h.replaced()
	}
	h.cur.Store(&genNode{n: n, gen: s.gen})
	return n, nil
}

func (h *ArrayHandle) replaced() error {
	return fmt.Errorf("%w: %s was replaced since its handle was made", ErrNodeNotFound, h.path)
}

// GetChunk returns the encoded bytes of the chunk at coords. ok is false
// when the chunk was never written.
func (h *ArrayHandle) GetChunk(ctx context.Context, coords []uint32) (data []byte, ok bool, err error) {
	return h.GetChunkRange(ctx, coords, 0, -1)
}

// GetChunkRange returns length encoded bytes of the chunk at coords
// starting at offset (length < 0 reads to the end), or, for a negative
// offset, its last -offset bytes, whatever length. ok is false when the
// chunk was never written.
func (h *ArrayHandle) GetChunkRange(ctx context.Context, coords []uint32, offset, length int64) ([]byte, bool, error) {
	// The node and the session's edit of the chunk are read together, so
	// that a commit in between cannot hide the chunk from both.
	h.s.mu.RLock()
	n, err := h.nodeLocked()
	var ref *ChunkRef
	edited := false
	if err == nil {
		ref, edited = h.s.sessionChunkLocked(n, coords)
	}
	h.s.mu.RUnlock()
	if err == nil && !edited {
		ref, err = h.s.storedChunkRef(ctx, n, coords)
	}
	if err != nil || ref == nil {
		return nil, false, err
	}
	// Chunk sizes are known from the manifest, so suffix ranges (for
	// shard indexes) need no extra request.
	if offset < 0 {
		length = -offset
		offset += int64(ref.Size()) // out of range if the suffix is longer than the chunk
	}
	data, err := h.s.repo.fetchChunk(h.s.repo.reqChunk(ctx, n.Path, coords), ref, offset, length)
	return data, err == nil, err
}

// SetChunk stores the encoded bytes of the chunk at coords, as
// Session.SetChunk does. When zarrJSON is not nil, the chunk is stored
// only if the array's zarr.json is then exactly zarrJSON, as the caller
// encoded the chunk for, and the write fails with ErrMetadataChanged
// otherwise. Both checks, that the path still holds the handle's array
// and that its zarr.json is zarrJSON, are made under the session's lock,
// together with recording the chunk.
func (h *ArrayHandle) SetChunk(ctx context.Context, coords []uint32, data, zarrJSON []byte) error {
	n, err := h.node()
	if err != nil {
		return err
	}
	return h.s.putChunk(ctx, n, coords, data, h.find(coords, zarrJSON))
}

// DeleteChunk removes the chunk at coords, so that readers see the fill
// value, with the checks of SetChunk.
func (h *ArrayHandle) DeleteChunk(ctx context.Context, coords []uint32, zarrJSON []byte) error {
	if _, err := h.s.writable(); err != nil {
		return err
	}
	n, err := h.node()
	if err != nil {
		return err
	}
	if err := h.s.checkCoords(n, coords); err != nil {
		return err
	}
	return h.s.setChunkRef(coords, nil, h.find(coords, zarrJSON))
}

// SetMetadata stores zarrJSON, an array's zarr.json, as the zarr.json of
// the handle's array, as Session.SetMetadata does. When expected is not
// nil, it is stored only if the array's zarr.json is then exactly
// expected, as the caller made zarrJSON from, and the write fails with
// ErrMetadataChanged otherwise. As with SetChunk, both checks, that the
// path still holds the handle's array and that its zarr.json is expected,
// are made under the session's lock, together with storing zarrJSON.
func (h *ArrayHandle) SetMetadata(ctx context.Context, zarrJSON, expected []byte) error {
	return h.s.setMetadata(h.path, zarrJSON, h.checkNode(expected))
}

// find returns the node a chunk is about to be recorded on: the handle's own,
// with zarr.json zarrJSON (if not nil) and coords inside its grid.
func (h *ArrayHandle) find(coords []uint32, zarrJSON []byte) func() (*Node, error) {
	return func() (*Node, error) {
		cur, err := h.nodeLocked()
		if err != nil {
			return nil, err
		}
		if err := h.checkNode(zarrJSON)(cur); err != nil {
			return nil, err
		}
		return cur, h.s.checkCoords(cur, coords)
	}
}

// checkNode accepts the handle's own node, with zarr.json zarrJSON (if not
// nil).
func (h *ArrayHandle) checkNode(zarrJSON []byte) func(*Node) error {
	return func(cur *Node) error {
		if cur.ID != h.id {
			return h.replaced()
		}
		if zarrJSON != nil && !bytes.Equal(cur.ZarrMetadata, zarrJSON) {
			return fmt.Errorf("%w: the zarr.json of %s is not the one the write was made for", ErrMetadataChanged, h.path)
		}
		return nil
	}
}

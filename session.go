package icechunk

import (
	"context"
	"fmt"
	"iter"
	"sort"
	"sync"

	"github.com/solomonsealed/icechunk-go/internal/pyjson"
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
	// node up again when it moves (see ArrayHandle). Guarded by mu.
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

// Node returns the array or group at path ("/", "/a/b" or "a/b"). The session
// may share the slices that the node holds: treat them as read-only.
func (s *Session) Node(path string) (*Node, error) {
	n, err := s.node(path)
	if err != nil {
		return nil, err
	}
	return n.clone(), nil
}

// Nodes returns all arrays and groups, sorted by path. Nodes may share the
// slices they hold (see Snapshot.Nodes): treat them as read-only.
func (s *Session) Nodes() ([]*Node, error) { return s.nodes() }

func (s *Session) arrayNode(path string) (*Node, error) {
	path, err := normalizePath(path)
	if err != nil {
		return nil, err
	}
	s.mu.RLock()
	defer s.mu.RUnlock()
	return s.arrayNodeLocked(path)
}

// arrayNodeLocked is arrayNode, for callers holding s.mu, with path normalized.
func (s *Session) arrayNodeLocked(path string) (*Node, error) {
	n, err := s.chunkNodeLocked(path)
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
	_, ref, err := s.lookupChunk(ctx, path, coords)
	return ref, err
}

// lookupChunk returns the array at path and the reference for its chunk at
// coords, nil if that was never written. The array and the session's edit of
// the chunk are read under one hold of the lock. With a commit in between, the
// array would lack the manifests that the commit wrote, and the session the
// edits that it held until then.
func (s *Session) lookupChunk(ctx context.Context, path string, coords []uint32) (*Node, *ChunkRef, error) {
	path, err := normalizePath(path)
	if err != nil {
		return nil, nil, err
	}
	s.mu.RLock()
	n, err := s.arrayNodeLocked(path)
	var ref *ChunkRef
	edited := false
	if err == nil {
		ref, edited = s.sessionChunkLocked(n, coords)
	}
	s.mu.RUnlock()
	if err == nil && !edited {
		ref, err = s.storedChunkRef(ctx, n, coords)
	}
	return n, ref, err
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
// (length < 0 reads to the end), or, for a negative offset, its last -offset
// bytes, whatever length. ok is false when the chunk was never written.
func (s *Session) GetChunkRange(ctx context.Context, path string, coords []uint32, offset, length int64) ([]byte, bool, error) {
	n, ref, err := s.lookupChunk(ctx, path, coords)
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
//
// It reads the manifests ahead of the loop, up to Options.Concurrency at a time.
// It starts with one, and reads one more at a time for each that the loop has
// finished, so that a loop that stops early has read less than twice the
// manifests that it needed. The manifests held for the loop, with the one that
// it is at, have files of at most an eighth of Options.CacheBytes together, or
// 4 MiB if that is more, unless a single one is larger. In memory a manifest
// takes 2 to 10 times the size of its file. When the loop ends, for whatever
// reason, the requests that are still under way are cancelled.
func (s *Session) ChunkRefs(ctx context.Context, path string) iter.Seq2[ChunkEntry, error] {
	return s.chunkRefs(ctx, path, nil)
}

// chunkRefs is ChunkRefs, skipping the stored chunks whose leading
// coordinates are not lead. The session's own edits all come.
func (s *Session) chunkRefs(ctx context.Context, path string, lead []uint32) iter.Seq2[ChunkEntry, error] {
	return func(yield func(ChunkEntry, error) bool) {
		path, err := normalizePath(path)
		if err != nil {
			yield(ChunkEntry{}, err)
			return
		}
		// Session edits replace what the manifests hold for those chunks.
		// They are read together with the array, as in lookupChunk.
		var edits map[string]chunkEntry
		isNew := false
		s.mu.RLock()
		n, err := s.arrayNodeLocked(path)
		if err != nil {
			s.mu.RUnlock()
			yield(ChunkEntry{}, err)
			return
		}
		if s.cs != nil {
			edits = make(map[string]chunkEntry, len(s.cs.chunks[n.ID]))
			for k, e := range s.cs.chunks[n.ID] {
				edits[k] = e
			}
			if nn, ok := s.cs.newNodes[n.Path]; ok && nn.ID == n.ID {
				isNew = true
			}
		}
		snap := s.snap
		s.mu.RUnlock()
		stop := fmt.Errorf("stop")
		if !isNew {
			var refs []*ManifestRef
			for i := range n.Array.Manifests {
				if mr := &n.Array.Manifests[i]; mr.contains(lead) {
					refs = append(refs, mr)
				}
			}
			next, stopReads := aheadFrom(ctx, len(refs), 1, s.repo.requests(), s.repo.aheadBytes(), func(i int) int64 { return snap.manifestSize(refs[i].ID) },
				func(ctx context.Context, i int) (*Manifest, error) {
					return s.repo.manifest(s.repo.reqArray(ctx, n.Path), refs[i].ID)
				})
			defer stopReads()
			for _, mr := range refs {
				m, err := next()
				if err != nil {
					yield(ChunkEntry{}, err)
					return
				}
				err = m.forEachUnder(n.ID, lead, func(coords []uint32, ref *ChunkRef) error {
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

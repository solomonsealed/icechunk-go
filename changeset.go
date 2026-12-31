package icechunk

import (
	"bytes"
	"cmp"
	"context"
	"crypto/rand"
	"encoding/binary"
	"encoding/json"
	"errors"
	"fmt"
	"math"
	"reflect"
	"regexp"
	"sort"
	"strings"
	"time"
	"unicode/utf8"

	"github.com/solomonsealed/icechunk-go/storage"
)

var (
	// ErrReadOnlySession is returned when writing through a read-only
	// session (or one that has already committed).
	ErrReadOnlySession = errors.New("icechunk: session is read-only")
	// ErrReadOnlyStorage means the repository's storage cannot be written
	// (it does not implement storage.Writer).
	ErrReadOnlyStorage = errors.New("icechunk: storage does not support writes")
	// ErrAlreadyExists means a node or ref already exists.
	ErrAlreadyExists = errors.New("icechunk: already exists")
	// ErrInvalidChunkCoords means chunk coordinates are outside the array's chunk grid.
	ErrInvalidChunkCoords = errors.New("icechunk: invalid chunk coordinates")
	// ErrInvalidMetadata means a zarr.json that upstream's store refuses
	// (not JSON, an unknown node type, or a chunk grid it cannot read), or
	// a zarr write to an array whose chunk keys it cannot address (any
	// chunk key encoding but "default" with "/").
	ErrInvalidMetadata = errors.New("icechunk: invalid zarr.json")
)

// changeSet records a session's uncommitted edits, with upstream's
// semantics: nodes created in the session are tracked by path and never
// appear as updated or deleted; deleting them simply forgets them.
type changeSet struct {
	newNodes      map[string]*Node      // path -> node created in this session
	updatedGroups map[NodeID][]byte     // existing groups with new zarr.json
	updatedArrays map[NodeID]*arrayEdit // existing arrays with new zarr.json
	deleted       map[NodeID]*Node      // existing nodes deleted in this session
	chunks        map[NodeID]map[string]chunkEntry
}

type arrayEdit struct {
	userData []byte
	shape    []DimensionShape
	dims     []string
}

func newChangeSet() *changeSet {
	return &changeSet{
		newNodes:      map[string]*Node{},
		updatedGroups: map[NodeID][]byte{},
		updatedArrays: map[NodeID]*arrayEdit{},
		deleted:       map[NodeID]*Node{},
		chunks:        map[NodeID]map[string]chunkEntry{},
	}
}

func (cs *changeSet) isEmpty() bool {
	return len(cs.newNodes) == 0 && len(cs.updatedGroups) == 0 && len(cs.updatedArrays) == 0 &&
		len(cs.deleted) == 0 && len(cs.chunks) == 0
}

func coordsKey(coords []uint32) string {
	return string(appendCoordsKey(make([]byte, 0, 4*len(coords)), coords))
}

// appendCoordsKey appends coordsKey(coords) to b.
func appendCoordsKey(b []byte, coords []uint32) []byte {
	for _, c := range coords {
		b = binary.BigEndian.AppendUint32(b, c)
	}
	return b
}

func randomNodeID() NodeID {
	var id NodeID
	rand.Read(id[:])
	return id
}

func randomID12() ObjectID12 {
	var id ObjectID12
	rand.Read(id[:])
	return id
}

// halfPair finds, as its group, the escape of half a surrogate pair in JSON,
// such as "\ud800". The other alternatives are what looks like one but is not:
// an escaped backslash before the letters, and a whole pair.
var halfPair = regexp.MustCompile(`\\\\|\\u[dD][89abAB]..\\u[dD][c-fC-F]|(\\u[dD][89a-fA-F])`)

// parseNodeMetadata reads what Icechunk itself needs from a zarr.json: the
// node type and, for arrays, the shape in chunks and the dimension names.
// Codecs, data types and chunk key encodings are not validated, as upstream
// does not either.
func parseNodeMetadata(doc []byte) (NodeType, *arrayEdit, error) {
	var m struct {
		NodeType  string   `json:"node_type"`
		Shape     []uint64 `json:"shape"`
		ChunkGrid struct {
			Name          string          `json:"name"`
			Configuration json.RawMessage `json:"configuration"`
		} `json:"chunk_grid"`
		DimensionNames json.RawMessage `json:"dimension_names"`
	}
	if err := json.Unmarshal(doc, &m); err != nil {
		return 0, nil, fmt.Errorf("%w: %v", ErrInvalidMetadata, err)
	}
	var names []*string
	if len(m.DimensionNames) > 0 {
		if err := json.Unmarshal(m.DimensionNames, &names); err != nil {
			return 0, nil, fmt.Errorf("%w: dimension_names: %v", ErrInvalidMetadata, err)
		}
	}
	if !utf8.Valid(doc) {
		// Upstream stores such an attribute, but zarr-python cannot read
		// the document then.
		return 0, nil, fmt.Errorf("%w: %w", ErrInvalidMetadata, ErrNotUTF8)
	}
	switch m.NodeType {
	case "group":
		return GroupNode, nil, nil
	case "array":
	default:
		return 0, nil, fmt.Errorf("%w: node_type must be \"array\" or \"group\", not %q", ErrInvalidMetadata, m.NodeType)
	}
	num, err := numChunks(m.ChunkGrid.Name, m.ChunkGrid.Configuration, m.Shape)
	if err != nil {
		return 0, nil, err
	}
	edit := &arrayEdit{userData: doc, shape: make([]DimensionShape, len(m.Shape))}
	for d, n := range m.Shape {
		if num[d] > 1<<32-1 {
			return 0, nil, fmt.Errorf("%w: too many chunks along dimension %d", ErrInvalidMetadata, d)
		}
		edit.shape[d] = DimensionShape{ArrayLength: n, NumChunks: uint32(num[d])}
	}
	if names != nil {
		// As upstream, which stores the names by themselves: half a pair
		// is no UTF-8, and Unmarshal made it U+FFFD.
		for _, match := range halfPair.FindAllSubmatch(m.DimensionNames, -1) {
			if match[1] != nil {
				return 0, nil, fmt.Errorf("%w: %w: dimension_names %s", ErrInvalidMetadata, ErrNotUTF8, m.DimensionNames)
			}
		}
		edit.dims = make([]string, len(names))
		for i, name := range names {
			if name != nil {
				edit.dims[i] = *name
			}
		}
	}
	return ArrayNode, edit, nil
}

// numChunks counts the chunks along each axis of a chunk grid as upstream
// does (ArrayMetadata::num_chunks), accepting and refusing the same
// documents. Regular chunk sizes must be integers >= 0; a size of 0 gives
// no chunks (zarr-python 3.4.2 reads it as 1 and stores that before writing
// chunks, as arrays from icezarr.OpenArray do). Rectilinear axes must be
// lists of edge lengths, each any number (zarr-python 3.2 wrote integral
// floats) or a run [length, count] whose count is an integer >= 0.
func numChunks(grid string, config json.RawMessage, shape []uint64) ([]uint64, error) {
	var cfg map[string]json.RawMessage
	if json.Unmarshal(config, &cfg) != nil || cfg == nil {
		return nil, fmt.Errorf("%w: unsupported chunk grid configuration %s", ErrInvalidMetadata, config)
	}
	var num []uint64
	switch grid {
	case "regular":
		sizes, ok := jsonArray(cfg["chunk_shape"])
		if !ok {
			return nil, fmt.Errorf("%w: cannot parse chunk_shape for regular chunk grid", ErrInvalidMetadata)
		}
		// Upstream pairs sizes with axes, so extra sizes are ignored.
		for d := 0; d < len(sizes) && d < len(shape); d++ {
			var c uint64
			if json.Unmarshal(sizes[d], &c) != nil {
				return nil, fmt.Errorf("%w: cannot parse chunk_shape for regular chunk grid: %s", ErrInvalidMetadata, sizes[d])
			}
			if c > 0 {
				num = append(num, (shape[d]+c-1)/c)
			} else {
				num = append(num, 0)
			}
		}
	case "rectilinear":
		axes, ok := jsonArray(cfg["chunk_shapes"])
		if !ok {
			return nil, fmt.Errorf("%w: cannot parse chunk_shapes for rectilinear chunk grid", ErrInvalidMetadata)
		}
		for _, axis := range axes {
			edges, ok := jsonArray(axis)
			if !ok {
				return nil, fmt.Errorf("%w: cannot parse chunk_shapes for rectilinear chunk grid: %s", ErrInvalidMetadata, axis)
			}
			var n uint64
			for _, e := range edges {
				if run, ok := jsonArray(e); ok {
					var count uint64
					if len(run) < 2 || json.Unmarshal(run[1], &count) != nil {
						return nil, fmt.Errorf("%w: cannot parse chunk_shapes for rectilinear chunk grid: %s", ErrInvalidMetadata, e)
					}
					n += count
				} else if isJSONNumber(e) {
					n++
				} else {
					return nil, fmt.Errorf("%w: cannot parse chunk_shapes for rectilinear chunk grid: %s", ErrInvalidMetadata, e)
				}
			}
			num = append(num, n)
		}
	default:
		return nil, fmt.Errorf("%w: unsupported chunk grid %q: only regular and rectilinear chunk grids are supported", ErrInvalidMetadata, grid)
	}
	if len(num) != len(shape) {
		return nil, fmt.Errorf("%w: the chunk grid has %d dimensions, shape has %d", ErrInvalidMetadata, len(num), len(shape))
	}
	return num, nil
}

// jsonArray splits a JSON array into its elements; ok is false for any
// other value (null included).
func jsonArray(raw json.RawMessage) ([]json.RawMessage, bool) {
	raw = bytes.TrimSpace(raw)
	if len(raw) == 0 || raw[0] != '[' {
		return nil, false
	}
	var out []json.RawMessage
	if json.Unmarshal(raw, &out) != nil {
		return nil, false
	}
	return out, true
}

// isJSONNumber reports whether a JSON value is a number.
func isJSONNumber(raw json.RawMessage) bool {
	raw = bytes.TrimSpace(raw)
	return len(raw) > 0 && (raw[0] == '-' || raw[0] >= '0' && raw[0] <= '9')
}

// ---------------------------------------------------------------------------
// Session reads that see uncommitted changes

// node returns the node at path as the session currently sees it.
func (s *Session) node(path string) (*Node, error) {
	path, err := normalizePath(path)
	if err != nil {
		return nil, err
	}
	s.mu.RLock()
	defer s.mu.RUnlock()
	return s.nodeLocked(path)
}

// nodeLocked is node, for callers holding s.mu, with path normalized.
func (s *Session) nodeLocked(path string) (*Node, error) {
	return s.findNode(path, s.snap.Node)
}

// chunkNodeLocked is nodeLocked for reading and writing chunks. Each needs the
// node of its array, so the repository caches those. Other lookups leave the
// cache alone: walking a hierarchy looks each of its nodes up once. The node
// may be shared: callers must not change it.
func (s *Session) chunkNodeLocked(path string) (*Node, error) {
	return s.findNode(path, func(path string) (*Node, error) { return s.repo.node(s.id, s.snap, path) })
}

// findNode returns the node at path with the session's changes. stored looks
// it up in the session's snapshot.
func (s *Session) findNode(path string, stored func(path string) (*Node, error)) (*Node, error) {
	if s.cs == nil {
		return stored(path)
	}
	if n, ok := s.cs.newNodes[path]; ok {
		return n, nil
	}
	n, err := stored(path)
	if err != nil {
		return nil, err
	}
	return s.cs.overlay(n)
}

// overlay applies session edits to a node from the base snapshot.
func (cs *changeSet) overlay(n *Node) (*Node, error) {
	if _, gone := cs.deleted[n.ID]; gone {
		return nil, fmt.Errorf("%w: %s", ErrNodeNotFound, n.Path)
	}
	if md, ok := cs.updatedGroups[n.ID]; ok {
		c := *n
		c.ZarrMetadata = md
		return &c, nil
	}
	if e, ok := cs.updatedArrays[n.ID]; ok {
		c := *n
		a := *n.Array
		c.ZarrMetadata, a.Shape, a.DimensionNames = e.userData, e.shape, e.dims
		c.Array = &a
		return &c, nil
	}
	return n, nil
}

// nodes returns every node as the session sees it, sorted by path.
func (s *Session) nodes() ([]*Node, error) {
	s.mu.RLock()
	defer s.mu.RUnlock()
	return s.nodesLocked("")
}

// tree returns the nodes at path and below it as the session sees them,
// sorted by path.
func (s *Session) tree(path string) ([]*Node, error) {
	s.mu.RLock()
	defer s.mu.RUnlock()
	return s.treeLocked(path)
}

// treeLocked is tree, for callers holding s.mu, with path normalized.
func (s *Session) treeLocked(path string) ([]*Node, error) {
	if path == "/" {
		return s.nodesLocked("")
	}
	below, err := s.nodesLocked(path + "/")
	if err != nil {
		return nil, err
	}
	n, err := s.nodeLocked(path)
	if errors.Is(err, ErrNodeNotFound) {
		return below, nil
	}
	if err != nil {
		return nil, err
	}
	return append([]*Node{n}, below...), nil
}

// nodesLocked returns the nodes whose path begins with prefix as the session
// sees them, sorted by path, for callers holding s.mu.
func (s *Session) nodesLocked(prefix string) ([]*Node, error) {
	base, err := s.snap.nodesUnder(prefix)
	if err != nil || s.cs == nil {
		return base, err
	}
	out := make([]*Node, 0, len(base))
	for _, n := range base {
		if _, replaced := s.cs.newNodes[n.Path]; replaced {
			continue
		}
		o, err := s.cs.overlay(n)
		if errors.Is(err, ErrNodeNotFound) {
			continue
		}
		out = append(out, o)
	}
	for _, n := range s.cs.newNodes {
		if strings.HasPrefix(n.Path, prefix) {
			out = append(out, n)
		}
	}
	sort.Slice(out, func(i, j int) bool { return out[i].Path < out[j].Path })
	return out, nil
}

// children returns the names of the nodes directly below base, which is "/"
// or the path of a group and "/", as the session sees them.
func (s *Session) children(base string) ([]string, error) {
	s.mu.RLock()
	defer s.mu.RUnlock()
	var names []string
	err := s.snap.children(base, func(name string, id NodeID) {
		if s.cs == nil || s.cs.deleted[id] == nil {
			names = append(names, name)
		}
	})
	if err != nil || s.cs == nil {
		return names, err
	}
	for path := range s.cs.newNodes {
		if name, ok := strings.CutPrefix(path, base); ok && name != "" && !strings.Contains(name, "/") {
			names = append(names, name)
		}
	}
	return names, nil
}

// sessionChunkLocked returns the session's edit for a chunk, if any, for
// callers that have held s.mu since they looked n up.
func (s *Session) sessionChunkLocked(n *Node, coords []uint32) (ref *ChunkRef, edited bool) {
	if s.cs == nil {
		return nil, false
	}
	if e, ok := s.cs.chunks[n.ID][coordsKey(coords)]; ok {
		return e.ref, true
	}
	if _, isNew := s.cs.newNodes[n.Path]; isNew && s.cs.newNodes[n.Path].ID == n.ID {
		return nil, true // a new array has no chunks besides session ones
	}
	return nil, false
}

// ---------------------------------------------------------------------------
// Mutations

func (s *Session) writable() (storage.Writer, error) {
	s.mu.RLock()
	readOnly := s.cs == nil
	s.mu.RUnlock()
	if readOnly {
		return nil, ErrReadOnlySession
	}
	w, ok := s.repo.storage.(storage.Writer)
	if !ok {
		return nil, ErrReadOnlyStorage
	}
	return w, nil
}

// SetMetadata creates or updates the array or group at path from its
// zarr.json document, like writing "<path>/zarr.json" to a Zarr store.
// Like upstream's store, it creates no parents and accepts a path below
// an array; CreateNode refuses both.
func (s *Session) SetMetadata(ctx context.Context, path string, zarrJSON []byte) error {
	return s.setMetadata(path, zarrJSON, nil)
}

// setMetadata is SetMetadata. If check is not nil, the document is stored
// only over a node at path that check accepts, checked under the lock
// that stores it.
func (s *Session) setMetadata(path string, zarrJSON []byte, check func(*Node) error) error {
	if _, err := s.writable(); err != nil {
		return err
	}
	path, err := normalizePath(path)
	if err != nil {
		return err
	}
	typ, edit, err := parseNodeMetadata(zarrJSON)
	if err != nil {
		return err
	}
	doc := append([]byte(nil), zarrJSON...)
	if edit != nil {
		edit.userData = doc // not the caller's buffer, which it may reuse
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.cs == nil {
		return ErrReadOnlySession
	}
	existing, err := s.nodeLocked(path)
	if check != nil {
		if err != nil {
			return err
		}
		if err := check(existing); err != nil {
			return err
		}
	}
	s.gen++
	switch {
	case errors.Is(err, ErrNodeNotFound):
		if err := checkUTF8("node path", path); err != nil {
			return err
		}
		n := &Node{ID: randomNodeID(), Path: path, Type: typ, ZarrMetadata: doc}
		if typ == ArrayNode {
			n.Array = &ArrayInfo{Shape: edit.shape, DimensionNames: edit.dims}
		}
		s.cs.newNodes[path] = n
		return nil
	case err != nil:
		return err
	case existing.Type != typ:
		return fmt.Errorf("%w: %s is a %s", ErrAlreadyExists, path, existing.Type)
	case bytes.Equal(existing.ZarrMetadata, doc):
		return nil
	}
	if n, isNew := s.cs.newNodes[path]; isNew {
		c := *n
		c.ZarrMetadata = doc
		if typ == ArrayNode {
			c.Array = &ArrayInfo{Shape: edit.shape, DimensionNames: edit.dims}
		}
		s.cs.newNodes[path] = &c
		return nil
	}
	if typ == GroupNode {
		s.cs.updatedGroups[existing.ID] = doc
	} else {
		s.cs.updatedArrays[existing.ID] = edit
	}
	return nil
}

// CreateGroup creates a group with the given attributes (nil for none),
// creating missing parent groups as zarr-python does (see CreateNode).
func (s *Session) CreateGroup(ctx context.Context, path string, attributes map[string]any) error {
	if attributes == nil {
		attributes = map[string]any{}
	}
	doc, err := json.Marshal(map[string]any{"zarr_format": 3, "node_type": "group", "attributes": attributes})
	if err != nil {
		return err
	}
	if err := checkValueUTF8("attribute", reflect.ValueOf(attributes)); err != nil {
		return err
	}
	return s.CreateNode(ctx, path, doc)
}

// CreateNode creates the array or group that zarrJSON describes at path,
// with any missing parent groups, as zarr-python creates nodes. It fails
// with ErrAlreadyExists if a node is at path, or if a parent is an array.
// A parent is created only where the path is still free, in one step, so
// that a parent created at the same time is kept, as zarr-python keeps
// it. Two creates of path itself are not atomic: each checks that the
// path is free, then writes. SetMetadata writes a zarr.json whatever the
// path holds, and creates no parents.
func (s *Session) CreateNode(ctx context.Context, path string, zarrJSON []byte) error {
	if _, _, err := parseNodeMetadata(zarrJSON); err != nil {
		return err
	}
	if _, err := s.node(path); err == nil {
		return fmt.Errorf("%w: %s", ErrAlreadyExists, path)
	} else if !errors.Is(err, ErrNodeNotFound) {
		return err
	}
	if err := checkUTF8("node path", path); err != nil {
		return err // before its parents are created
	}
	if err := s.ensureParents(path); err != nil {
		return err
	}
	return s.SetMetadata(ctx, path, zarrJSON)
}

// ensureParents creates the missing ancestor groups of path, as empty
// groups. They are looked up and created under one lock, as zarr-python
// creates parents with set_if_not_exists, which icechunk-python's store
// makes atomic within a session: a parent created meanwhile is kept, not
// replaced.
func (s *Session) ensureParents(path string) error {
	if _, err := s.writable(); err != nil {
		return err
	}
	path, err := normalizePath(path)
	if err != nil {
		return err
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.cs == nil {
		return ErrReadOnlySession // committed meanwhile
	}
	for _, parent := range ancestors(path) {
		n, err := s.nodeLocked(parent)
		switch {
		case errors.Is(err, ErrNodeNotFound):
			s.gen++
			doc := []byte(`{"zarr_format":3,"node_type":"group","attributes":{}}`)
			s.cs.newNodes[parent] = &Node{ID: randomNodeID(), Path: parent, Type: GroupNode, ZarrMetadata: doc}
		case err != nil:
			return err
		case n.Type != GroupNode:
			return fmt.Errorf("%w: %s is an array, not a group", ErrAlreadyExists, parent)
		}
	}
	return nil
}

// DeleteNode deletes the array or group at path; deleting a group deletes
// everything below it. Deleting a missing node is not an error, and
// deletes nothing, as upstream's session has it: not even nodes below the
// path, which writing a zarr.json without its parents leaves.
func (s *Session) DeleteNode(ctx context.Context, path string) error {
	if _, err := s.writable(); err != nil {
		return err
	}
	path, err := normalizePath(path)
	if err != nil {
		return err
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.cs == nil {
		return ErrReadOnlySession // committed meanwhile
	}
	if _, err := s.nodeLocked(path); errors.Is(err, ErrNodeNotFound) {
		return nil
	} else if err != nil {
		return err
	}
	nodes, err := s.treeLocked(path)
	if err != nil {
		return err
	}
	s.gen++
	for _, n := range nodes {
		if nn, isNew := s.cs.newNodes[n.Path]; isNew && nn.ID == n.ID {
			delete(s.cs.newNodes, n.Path)
		} else {
			s.cs.deleted[n.ID] = n
			delete(s.cs.updatedGroups, n.ID)
			delete(s.cs.updatedArrays, n.ID)
		}
		delete(s.cs.chunks, n.ID)
	}
	return nil
}

func (s *Session) checkCoords(n *Node, coords []uint32) error {
	if !n.Array.validChunkCoord(coords) {
		return fmt.Errorf("%w: %v for array %s with %d dimensions", ErrInvalidChunkCoords, coords, n.Path, len(n.Array.Shape))
	}
	return nil
}

// setChunkRef records ref (nil for a deleted chunk) as the chunk at coords
// of the array that find returns: writes are checked under the same lock
// that records them.
func (s *Session) setChunkRef(coords []uint32, ref *ChunkRef, find func() (*Node, error)) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.cs == nil {
		return ErrReadOnlySession
	}
	cur, err := find()
	if err != nil {
		return err
	}
	m := s.cs.chunks[cur.ID]
	if m == nil {
		m = map[string]chunkEntry{}
		s.cs.chunks[cur.ID] = m
	}
	m[coordsKey(coords)] = chunkEntry{coords: append([]uint32(nil), coords...), ref: ref}
	return nil
}

// inlineThreshold is the largest chunk stored inside manifests (upstream's
// inline_chunk_threshold_bytes, default 512).
func (r *Repository) inlineThreshold() int {
	r.mu.Lock()
	info := r.info
	r.mu.Unlock()
	if r.spec >= 2 {
		if info != nil {
			if cfg, ok := info.Config.(map[string]any); ok {
				switch v := cfg["inline_chunk_threshold_bytes"].(type) {
				case uint64:
					return int(v)
				case int64:
					return int(v)
				}
			}
		}
	}
	return 512
}

// SetChunk stores the encoded bytes of one chunk. Small chunks are kept
// inline in the manifest; others are uploaded right away to chunks/.
func (s *Session) SetChunk(ctx context.Context, path string, coords []uint32, data []byte) error {
	if _, err := s.writable(); err != nil {
		return err
	}
	n, err := s.arrayNode(path)
	if err != nil {
		return err
	}
	return s.putChunk(ctx, n, coords, data, s.sameNode(n))
}

// sameNode finds n again, and fails if another node replaced it (see
// setChunkRef).
func (s *Session) sameNode(n *Node) func() (*Node, error) {
	return func() (*Node, error) {
		cur, err := s.chunkNodeLocked(n.Path)
		if err == nil && cur.ID != n.ID {
			err = fmt.Errorf("%w: %s was replaced in this session", ErrNodeNotFound, n.Path)
		}
		return cur, err
	}
}

// putChunk is SetChunk on array n. The chunk is recorded if find returns the
// array's node then (see setChunkRef).
func (s *Session) putChunk(ctx context.Context, n *Node, coords []uint32, data []byte, find func() (*Node, error)) error {
	w, err := s.writable()
	if err != nil {
		return err
	}
	if err := s.checkCoords(n, coords); err != nil {
		return err
	}
	if len(data) == 0 {
		return fmt.Errorf("icechunk: refusing to store an empty chunk at %v of %s (use DeleteChunk)", coords, n.Path)
	}
	var ref *ChunkRef
	if len(data) <= s.repo.inlineThreshold() {
		ref = &ChunkRef{Kind: InlineChunk, Inline: append([]byte(nil), data...)}
	} else {
		id := randomID12()
		if _, err := w.Put(s.repo.reqChunk(ctx, n.Path, coords), chunksPrefix+id.String(), data, s.repo.writeSettings().chunk()); err != nil {
			return fmt.Errorf("icechunk: writing chunk: %w", err)
		}
		ref = &ChunkRef{Kind: NativeChunk, ID: id, Length: uint64(len(data))}
	}
	return s.setChunkRef(coords, ref, find)
}

// DeleteChunk removes a chunk; readers then see the fill value.
func (s *Session) DeleteChunk(ctx context.Context, path string, coords []uint32) error {
	if _, err := s.writable(); err != nil {
		return err
	}
	n, err := s.arrayNode(path)
	if err != nil {
		return err
	}
	if err := s.checkCoords(n, coords); err != nil {
		return err
	}
	return s.setChunkRef(coords, nil, s.sameNode(n))
}

// VirtualRef points a chunk at a byte range of an external object.
type VirtualRef struct {
	// Location is an absolute URL such as "s3://bucket/file.nc". Readers
	// need a virtual chunk container for its prefix in the repository
	// config (set with icechunk-python), or their own mapping.
	Location       string
	Offset, Length uint64
	// Optional checksum: the object's ETag, or a time it was last known
	// unmodified at. Readers refuse the chunk if the object changed.
	ETag         string
	LastModified time.Time
}

// SetVirtualRef stores a virtual chunk reference. One that ends beyond
// math.MaxInt64 is refused: reading its chunk would fail with ErrFormat.
// Upstream stores it unless it is empty. Its readers add Offset and Length as
// uint64, and where that wraps they can return other bytes of the object for
// part of the chunk.
func (s *Session) SetVirtualRef(ctx context.Context, path string, coords []uint32, v VirtualRef) error {
	if _, err := s.writable(); err != nil {
		return err
	}
	if !strings.Contains(v.Location, "://") {
		return fmt.Errorf("icechunk: virtual chunk location %q is not an absolute URL", v.Location)
	}
	if err := cmp.Or(checkUTF8("virtual chunk location", v.Location), checkUTF8("virtual chunk ETag", v.ETag)); err != nil {
		return err
	}
	if v.Offset > math.MaxInt64 || v.Length > math.MaxInt64-v.Offset {
		return fmt.Errorf("icechunk: virtual chunk of %d bytes at offset %d ends beyond the largest int64", v.Length, v.Offset)
	}
	n, err := s.arrayNode(path)
	if err != nil {
		return err
	}
	if err := s.checkCoords(n, coords); err != nil {
		return err
	}
	ref := &ChunkRef{Kind: VirtualChunk, Location: v.Location, Offset: v.Offset, Length: v.Length, ETag: v.ETag}
	if v.ETag == "" && !v.LastModified.IsZero() {
		ref.LastModified = v.LastModified.UTC().Truncate(time.Second)
	}
	return s.setChunkRef(coords, ref, s.sameNode(n))
}

// HasUncommittedChanges reports whether the session has edits to commit.
func (s *Session) HasUncommittedChanges() bool {
	s.mu.RLock()
	defer s.mu.RUnlock()
	if s.cs == nil {
		return false
	}
	return !s.cs.isEmpty()
}

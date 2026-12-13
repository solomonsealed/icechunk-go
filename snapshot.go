package icechunk

import (
	"bytes"
	"fmt"
	"sort"
	"strings"
	"time"

	flatbuffers "github.com/google/flatbuffers/go"

	"github.com/solomonsealed/icechunk-go/internal/fbs"
	"github.com/solomonsealed/icechunk-go/internal/format"
)

// NodeType distinguishes groups from arrays.
type NodeType uint8

const (
	GroupNode NodeType = iota + 1
	ArrayNode
)

func (t NodeType) String() string {
	switch t {
	case GroupNode:
		return "group"
	case ArrayNode:
		return "array"
	}
	return "unknown"
}

// Node is an array or group in a snapshot.
type Node struct {
	ID   NodeID
	Path string
	Type NodeType
	// ZarrMetadata is the node's zarr.json document, verbatim.
	ZarrMetadata []byte
	// Array is set for array nodes only.
	Array *ArrayInfo
}

// ArrayInfo is the Icechunk-level description of an array node.
type ArrayInfo struct {
	Shape []DimensionShape
	// DimensionNames has one entry per dimension ("" when unnamed), or is
	// nil when the array has no dimension names.
	DimensionNames []string
	// Manifests lists the manifest files holding this array's chunk refs and
	// the region of the chunk grid each covers.
	Manifests []ManifestRef
}

// DimensionShape describes one dimension of an array.
type DimensionShape struct {
	ArrayLength uint64
	NumChunks   uint32
}

// ChunkRange is the half-open range [From, To) of chunk indices.
type ChunkRange struct {
	From, To uint32
}

// ManifestRef points at a manifest covering a region of an array's chunk grid.
// Empty Extents cover the whole grid.
type ManifestRef struct {
	ID      ManifestID
	Extents []ChunkRange
}

func (m *ManifestRef) contains(coords []uint32) bool {
	for i, r := range m.Extents {
		if i >= len(coords) {
			break
		}
		if coords[i] < r.From || coords[i] >= r.To {
			return false
		}
	}
	return true
}

// validChunkCoord mirrors upstream's ArrayShape::valid_chunk_coord.
func (a *ArrayInfo) validChunkCoord(coords []uint32) bool {
	if len(coords) != len(a.Shape) {
		return false
	}
	for i, d := range a.Shape {
		limit := d.NumChunks
		if limit == 0 {
			limit = 1
		}
		if coords[i] > limit-1 {
			return false
		}
	}
	return true
}

// ManifestFileInfo summarizes a manifest file referenced by a snapshot.
type ManifestFileInfo struct {
	ID           ManifestID
	SizeBytes    uint64
	NumChunkRefs uint32
}

// Snapshot is a decoded snapshot file. Nodes are decoded on demand straight
// from the flatbuffer, so large hierarchies stay cheap. They were checked
// for their required fields when the file was parsed, all of them.
type Snapshot struct {
	header format.Header
	buf    []byte
	root   *fbs.Snapshot

	// Scalar fields decoded up front, so that their accessors cannot hit a
	// corrupt buffer after a successful parse.
	id        SnapshotID
	parent    *SnapshotID
	flushedAt time.Time
	message   string
	numNodes  int
}

func parseSnapshot(raw []byte, limit int64) (s *Snapshot, err error) {
	defer recoverFormat(&err)
	h, buf, err := format.Decode(raw, format.FileTypeSnapshot, limit)
	if err != nil {
		return nil, err
	}
	root := fbs.GetRootAsSnapshot(buf, 0)
	whole(root.CheckRequired())
	s = &Snapshot{header: h, buf: buf, root: root}
	s.id = idFrom12(root.Id(nil))
	if p := root.ParentId(nil); p != nil {
		pid := idFrom12(p)
		s.parent = &pid
	}
	s.flushedAt = microsToTime(root.FlushedAt())
	s.message = string(root.Message())
	s.numNodes = root.NodesLength()
	return s, nil
}

// ID returns the snapshot id.
func (s *Snapshot) ID() SnapshotID { return s.id }

// SpecVersion returns the on-disk spec version this file was written with.
func (s *Snapshot) SpecVersion() int { return int(s.header.SpecVersion) }

// Implementation returns the name of the library that wrote the file.
func (s *Snapshot) Implementation() string { return s.header.Implementation }

// ParentID returns the parent recorded in the file. Only spec v1 snapshots
// record parents; in v2 the snapshot graph lives in the repo info file.
func (s *Snapshot) ParentID() (SnapshotID, bool) {
	if s.parent == nil {
		return SnapshotID{}, false
	}
	return *s.parent, true
}

// FlushedAt returns the commit time.
func (s *Snapshot) FlushedAt() time.Time { return s.flushedAt }

// Message returns the commit message.
func (s *Snapshot) Message() string { return s.message }

// Metadata returns the commit properties.
func (s *Snapshot) Metadata() (md map[string]any, err error) {
	defer recoverFormat(&err)
	return decodeMetadataItems(s.buf, s.root.MetadataLength(), s.root.Metadata, s.header.SpecVersion)
}

// ManifestFiles lists every manifest file referenced by the snapshot.
func (s *Snapshot) ManifestFiles() (out []ManifestFileInfo, err error) {
	defer recoverFormat(&err)
	if n := s.root.ManifestFilesV2Length(); n > 0 {
		var mf fbs.ManifestFileInfoV2
		for i := 0; i < n; i++ {
			s.root.ManifestFilesV2(&mf, i)
			out = append(out, ManifestFileInfo{ID: idFrom12(mf.Id(nil)), SizeBytes: mf.SizeBytes(), NumChunkRefs: mf.NumChunkRefs()})
		}
		return out, nil
	}
	var mf fbs.ManifestFileInfo
	for i := 0; i < s.root.ManifestFilesLength(); i++ {
		s.root.ManifestFiles(&mf, i)
		out = append(out, ManifestFileInfo{ID: idFrom12(mf.Id(nil)), SizeBytes: mf.SizeBytes(), NumChunkRefs: mf.NumChunkRefs()})
	}
	return out, nil
}

// info returns the commit summary; parent comes from the file (v1 only).
func (s *Snapshot) info() (SnapshotInfo, error) {
	md, err := s.Metadata()
	if err != nil {
		return SnapshotInfo{}, err
	}
	si := SnapshotInfo{ID: s.ID(), FlushedAt: s.FlushedAt(), Message: s.Message(), Metadata: md}
	if p, ok := s.ParentID(); ok {
		si.ParentID = &p
	}
	return si, nil
}

// NumNodes returns the number of arrays and groups.
func (s *Snapshot) NumNodes() int { return s.numNodes }

// Node returns the node at an absolute path (e.g. "/", "/group/array"). Its
// slices are read-only, as those of the nodes of Nodes are.
func (s *Snapshot) Node(path string) (n *Node, err error) {
	defer recoverFormat(&err)
	path, err = normalizePath(path)
	if err != nil {
		return nil, err
	}
	key := []byte(path)
	count := s.root.NodesLength()
	var ns fbs.NodeSnapshot
	i := sort.Search(count, func(i int) bool {
		s.root.Nodes(&ns, i)
		return bytes.Compare(ns.Path(), key) >= 0
	})
	if i < count {
		s.root.Nodes(&ns, i)
		if bytes.Equal(ns.Path(), key) {
			d := nodeDecoder{buf: s.buf, budget: len(s.buf)}
			return d.node(&ns)
		}
	}
	return nil, fmt.Errorf("%w: %s", ErrNodeNotFound, path)
}

// Nodes returns every node, sorted by path.
//
// A snapshot may store once a string or a vector that several of its nodes
// hold. Those nodes then share the slice it decodes to (see nodeDecoder):
// treat the slices of a node as read-only, or copy them. No writer stores
// anything but the names of dimensions that way.
func (s *Snapshot) Nodes() (out []*Node, err error) {
	defer recoverFormat(&err)
	count := vecLen(s.root.NodesLength(), s.buf)
	out = make([]*Node, 0, count)
	d := nodeDecoder{buf: s.buf, budget: len(s.buf)}
	var ns fbs.NodeSnapshot
	for i := 0; i < count; i++ {
		s.root.Nodes(&ns, i)
		n, err := d.node(&ns)
		if err != nil {
			return nil, err
		}
		out = append(out, n)
	}
	return out, nil
}

// A nodeDecoder turns the nodes of a snapshot into Nodes, in time and memory
// that its size bounds.
//
// Two offsets of a flatbuffer may point at the same string or vector, so that
// the size of a snapshot does not bound what its nodes hold: a file of 83 kB
// in which 5,000 offsets point at one array of 5,000 manifest refs holds
// 25,000,000 of them, a gigabyte when each node gets its own. The strings
// and vectors of a snapshot that shares none lie side by side, and add up to
// less than its size. So the decoder counts the bytes of those it decodes,
// and once they exceed the size of the snapshot it remembers what each one
// decodes to from then on, by where it starts, and decodes it once. A
// snapshot that shares nothing pays for the count alone.
//
// What is remembered is handed out again, so that the nodes of a snapshot
// that shares a vector share the slice it decoded to. A slice has no room
// to spare, so appending to one copies it.
//
// Upstream writes each dimension name once per snapshot, the one sharing
// its files have. A name decodes to a string, which cannot change.
//
// Strings and vectors that overlap without starting at the same place are
// different ones here, and each of them is decoded.
type nodeDecoder struct {
	buf []byte
	// budget is how many bytes of strings and vectors may still be decoded
	// before the decoder starts to remember them.
	budget  int
	sharing bool

	// What the strings and vectors decoded to since sharing was set, by
	// where they start. A string is a path or a dimension name.
	strings   map[int]string
	userData  map[int][]byte
	shapes    map[int][]DimensionShape
	shapesV2  map[int][]DimensionShape
	names     map[int][]string
	manifests map[int][]ManifestRef
	extents   map[int][]ChunkRange
}

// spend counts the size bytes of a string or vector that was decoded, and
// reports whether the decoder is to remember what it decoded to.
func (d *nodeDecoder) spend(size int) bool {
	if d.sharing {
		return true
	}
	d.budget -= size
	d.sharing = d.budget < 0
	return false
}

// remember keeps v as what the string or vector that starts at a position
// decoded to. Nothing is kept for a negative position: that of a field its
// table lacks, or of one whose decoding began before the decoder remembered.
func remember[T any](m *map[int]T, at int, v T) {
	if at < 0 {
		return
	}
	if *m == nil {
		*m = make(map[int]T)
	}
	(*m)[at] = v
}

// count guards an allocation for the n elements of size bytes each that a
// vector claims to have: they cannot take more room than the snapshot. It
// panics, which recoverFormat turns into an ErrFormat error.
func (d *nodeDecoder) count(n, size int) int {
	if n < 0 || n > len(d.buf)/size {
		panic(fmt.Sprintf("vector length %d exceeds buffer size %d", n, len(d.buf)))
	}
	return n
}

func (d *nodeDecoder) node(ns *fbs.NodeSnapshot) (*Node, error) {
	// The node is allocated before what it holds: a listing of groups was
	// measured 8% slower the other way round.
	n := &Node{}
	n.Path = d.path(ns)
	n.ZarrMetadata = d.userDataOf(ns)
	copy(n.ID[:], ns.Id(nil).Bytes())
	var t flatbuffers.Table
	ns.NodeData(&t)
	switch ns.NodeDataType() {
	case fbs.NodeDataGroup:
		n.Type = GroupNode
	case fbs.NodeDataArray:
		n.Type = ArrayNode
		var a fbs.ArrayNodeData
		a.Init(t.Bytes, t.Pos)
		shape, err := d.shape(&a, n.Path)
		if err != nil {
			return nil, err
		}
		n.Array = &ArrayInfo{Shape: shape, DimensionNames: d.dimensionNames(&a), Manifests: d.manifestRefs(&a)}
	default:
		return nil, fmt.Errorf("%w: node %s has unknown type %d", ErrFormat, n.Path, ns.NodeDataType())
	}
	return n, nil
}

// Each of the methods below decodes one string or vector. While the decoder
// remembers, it first asks where that one starts, and hands out what it
// decoded to before if it has.

func (d *nodeDecoder) path(ns *fbs.NodeSnapshot) string {
	at := -1
	if d.sharing {
		at = ns.PathAt()
		if s, ok := d.strings[at]; ok {
			return s
		}
	}
	s := string(ns.Path())
	if d.spend(len(s)) {
		remember(&d.strings, at, s)
	}
	return s
}

// name decodes the name of a dimension, to "" when it has none.
func (d *nodeDecoder) name(dn *fbs.DimensionName) string {
	at := -1
	if d.sharing {
		at = dn.NameAt()
		if s, ok := d.strings[at]; ok {
			return s
		}
	}
	s := string(dn.Name())
	if d.spend(len(s)) {
		remember(&d.strings, at, s)
	}
	return s
}

// userDataOf copies a node's user data, to nil when it is empty.
func (d *nodeDecoder) userDataOf(ns *fbs.NodeSnapshot) []byte {
	at := -1
	if d.sharing {
		at = ns.UserDataAt()
		if v, ok := d.userData[at]; ok {
			return v
		}
	}
	b := ns.UserDataBytes()
	var out []byte
	if len(b) > 0 {
		out = make([]byte, len(b))
		copy(out, b)
	}
	if d.spend(len(b)) {
		remember(&d.userData, at, out)
	}
	return out
}

// shape decodes an array's shape, to nil when it has no dimensions.
func (d *nodeDecoder) shape(a *fbs.ArrayNodeData, path string) ([]DimensionShape, error) {
	// shape_v2 is absent in v1 snapshots; the v1 shape is [] for v2 snapshots
	// (and for scalars in v1), so branch on shape_v2's presence.
	var out []DimensionShape
	at := -1
	if a.HasShapeV2() {
		if d.sharing {
			at = a.ShapeV2At()
			if v, ok := d.shapesV2[at]; ok {
				return v, nil
			}
		}
		n := d.count(a.ShapeV2Length(), 4)
		if n > 0 {
			out = make([]DimensionShape, n)
		}
		var e fbs.DimensionShapeV2
		for i := range out {
			a.ShapeV2(&e, i)
			out[i] = DimensionShape{ArrayLength: e.ArrayLength(), NumChunks: e.NumChunks()}
		}
		if d.spend(4 * n) {
			remember(&d.shapesV2, at, out)
		}
		return out, nil
	}
	if d.sharing {
		at = a.ShapeAt()
		if v, ok := d.shapes[at]; ok {
			return v, nil
		}
	}
	n := d.count(a.ShapeLength(), 16)
	if n > 0 {
		out = make([]DimensionShape, n)
	}
	var e fbs.DimensionShape
	for i := range out {
		a.Shape(&e, i)
		var nc uint64
		switch {
		case e.ChunkLength() == 0 && e.ArrayLength() != 0:
			return nil, fmt.Errorf("%w: array %s has chunk_length 0", ErrFormat, path)
		case e.ChunkLength() != 0:
			nc = (e.ArrayLength() + e.ChunkLength() - 1) / e.ChunkLength()
		}
		out[i] = DimensionShape{ArrayLength: e.ArrayLength(), NumChunks: uint32(nc)}
	}
	if d.spend(16 * n) {
		remember(&d.shapes, at, out)
	}
	return out, nil
}

// dimensionNames decodes an array's dimension names, to nil when it has
// none.
func (d *nodeDecoder) dimensionNames(a *fbs.ArrayNodeData) []string {
	n := d.count(a.DimensionNamesLength(), 4)
	if n == 0 {
		return nil
	}
	at := -1
	if d.sharing {
		at = a.DimensionNamesAt()
		if v, ok := d.names[at]; ok {
			return v
		}
	}
	out := make([]string, n)
	var e fbs.DimensionName
	for i := range out {
		a.DimensionNames(&e, i)
		out[i] = d.name(&e)
	}
	if d.spend(4 * n) {
		remember(&d.names, at, out)
	}
	return out
}

// manifestRefs decodes an array's manifest refs, to nil when it has none.
func (d *nodeDecoder) manifestRefs(a *fbs.ArrayNodeData) []ManifestRef {
	at := -1
	if d.sharing {
		at = a.ManifestsAt()
		if v, ok := d.manifests[at]; ok {
			return v
		}
	}
	n := d.count(a.ManifestsLength(), 4)
	var out []ManifestRef
	if n > 0 {
		out = make([]ManifestRef, n)
	}
	var e fbs.ManifestRef
	for i := range out {
		a.Manifests(&e, i)
		out[i] = ManifestRef{ID: idFrom12(e.ObjectId(nil)), Extents: d.ranges(&e)}
	}
	if d.spend(4 * n) {
		remember(&d.manifests, at, out)
	}
	return out
}

// ranges decodes the extents of a manifest ref, to nil when it has none.
func (d *nodeDecoder) ranges(mr *fbs.ManifestRef) []ChunkRange {
	at := -1
	if d.sharing {
		at = mr.ExtentsAt()
		if v, ok := d.extents[at]; ok {
			return v
		}
	}
	n := d.count(mr.ExtentsLength(), 8)
	var out []ChunkRange
	if n > 0 {
		out = make([]ChunkRange, n)
	}
	var e fbs.ChunkIndexRange
	for i := range out {
		mr.Extents(&e, i)
		out[i] = ChunkRange{From: e.From(), To: e.To()}
	}
	if d.spend(8 * n) {
		remember(&d.extents, at, out)
	}
	return out
}

// normalizePath turns "a/b", "/a/b/" or "" into the canonical "/a/b" or "/".
func normalizePath(p string) (string, error) {
	p = strings.Trim(p, "/")
	if p == "" {
		return "/", nil
	}
	for _, seg := range strings.Split(p, "/") {
		if seg == "" || seg == "." || seg == ".." {
			return "", fmt.Errorf("icechunk: invalid node path %q", p)
		}
	}
	return "/" + p, nil
}

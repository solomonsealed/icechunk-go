package icechunk

import (
	"bytes"
	"errors"
	"fmt"
	"math"
	"slices"
	"sort"
	"strings"
	"sync"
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

// clone returns a copy of n that shares its slices.
func (n *Node) clone() *Node {
	c := *n
	if n.Array != nil {
		a := *n.Array
		c.Array = &a
	}
	return &c
}

// size returns about how many bytes a cache entry with n takes.
func (n *Node) size() int64 {
	size := 400 + len(n.Path) + len(n.ZarrMetadata) // 400 for the structs, the cache's own included
	if a := n.Array; a != nil {
		size += 16*len(a.Shape) + 16*len(a.DimensionNames) + 40*len(a.Manifests)
		for _, name := range a.DimensionNames {
			size += len(name)
		}
		for _, mr := range a.Manifests {
			size += 8 * len(mr.Extents)
		}
	}
	return int64(size)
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

	// byPath returns the nodes in the order of their paths. The first call
	// looks at every node, so only listings and lookups that find nothing ask
	// for it.
	byPath func() sortedNodes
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
	s.byPath = sync.OnceValue(func() sortedNodes { return sortNodes(root, len(buf)) })
	return s, nil
}

// sortedNodes are the nodes of a snapshot in the order of their paths.
type sortedNodes struct {
	root  *fbs.Snapshot
	order []int // their indices in the snapshot, or nil if that has them in order
}

// sortNodes returns the nodes of a snapshot of size bytes in order. The format
// wants them stored that way, but icechunk-python 0.2.0 to 1.1.2 compared paths
// name by name instead of byte by byte, and stored /a/b before /a-b.
func sortNodes(root *fbs.Snapshot, size int) sortedNodes {
	stored := sortedNodes{root: root}
	n := root.NodesLength()
	sorted := true
	var ns fbs.NodeSnapshot
	var last []byte
	for i := range n {
		root.Nodes(&ns, i)
		path := ns.Path()
		if size -= len(path); size < 0 {
			// Nodes share paths, which no writer does. Comparing them may
			// take time far beyond the size of the file.
			return stored
		}
		sorted = sorted && bytes.Compare(last, path) <= 0
		last = path
	}
	if sorted {
		return stored
	}
	order := make([]int, n)
	for i := range order {
		order[i] = i
	}
	slices.SortStableFunc(order, func(i, j int) int {
		root.Nodes(&ns, i)
		path := ns.Path()
		root.Nodes(&ns, j)
		return bytes.Compare(path, ns.Path())
	})
	return sortedNodes{root: root, order: order}
}

// at sets ns to node i.
func (sn sortedNodes) at(ns *fbs.NodeSnapshot, i int) {
	if sn.order != nil {
		i = sn.order[i]
	}
	sn.root.Nodes(ns, i)
}

// first returns the index of the first node whose path is not before path.
func (sn sortedNodes) first(path string) int {
	var ns fbs.NodeSnapshot
	return sort.Search(sn.root.NodesLength(), func(i int) bool {
		sn.at(&ns, i)
		return string(ns.Path()) >= path
	})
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
	// The items of one vector have a name each: none is remembered ahead.
	d := newMetadataDecoder(s.buf, 0)
	return d.decode(d.items(s.root.MetadataLength(), s.root.Metadata, s.root.MetadataAt), s.header.SpecVersion)
}

// ManifestFiles lists every manifest file referenced by the snapshot.
func (s *Snapshot) ManifestFiles() (out []ManifestFileInfo, err error) {
	defer recoverFormat(&err)
	n, file := s.manifestFiles()
	for i := range n {
		out = append(out, file(i))
	}
	return out, nil
}

// manifestFiles returns how many manifest files the snapshot lists, and a
// function that decodes what it says of the i-th one.
func (s *Snapshot) manifestFiles() (n int, file func(i int) ManifestFileInfo) {
	if n := s.root.ManifestFilesV2Length(); n > 0 {
		return n, func(i int) ManifestFileInfo {
			var mf fbs.ManifestFileInfoV2
			s.root.ManifestFilesV2(&mf, i)
			return ManifestFileInfo{ID: idFrom12(mf.Id(nil)), SizeBytes: mf.SizeBytes(), NumChunkRefs: mf.NumChunkRefs()}
		}
	}
	return s.root.ManifestFilesLength(), func(i int) ManifestFileInfo {
		var mf fbs.ManifestFileInfo
		s.root.ManifestFiles(&mf, i)
		return ManifestFileInfo{ID: idFrom12(mf.Id(nil)), SizeBytes: mf.SizeBytes(), NumChunkRefs: mf.NumChunkRefs()}
	}
}

// manifestSize returns the size of the file of manifest id, for ahead. The
// format has the files sorted by id. One that is not found there counts as larger
// than any other.
func (s *Snapshot) manifestSize(id ManifestID) int64 {
	size := uint64(math.MaxInt64)
	func() {
		var err error
		defer recoverFormat(&err)
		n, file := s.manifestFiles()
		i := sort.Search(n, func(i int) bool { f := file(i); return bytes.Compare(f.ID[:], id[:]) >= 0 })
		if i < n && file(i).ID == id {
			size = file(i).SizeBytes
		}
	}()
	return fileSize(size)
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
	// A node that is found among the nodes as they are stored is the right
	// one, whether all of them are in order or not.
	n, err = s.nodeIn(sortedNodes{root: s.root}, path)
	if errors.Is(err, ErrNodeNotFound) {
		if nodes := s.byPath(); nodes.order != nil {
			return s.nodeIn(nodes, path)
		}
	}
	return n, err
}

// nodeIn looks a normalized path up among nodes.
func (s *Snapshot) nodeIn(nodes sortedNodes, path string) (*Node, error) {
	if i := nodes.first(path); i < s.root.NodesLength() {
		var ns fbs.NodeSnapshot
		if nodes.at(&ns, i); string(ns.Path()) == path {
			d := nodeDecoder{buf: s.buf, sharer: sharerOf(s.buf)}
			return d.node(&ns)
		}
	}
	return nil, fmt.Errorf("%w: %s", ErrNodeNotFound, path)
}

// children calls yield with the name and the id of each node directly below
// base, which is "/" or the path of a group and "/". It decodes nothing else
// of them, and steps over what is below them.
func (s *Snapshot) children(base string, yield func(name string, id NodeID)) (err error) {
	defer recoverFormat(&err)
	d := nodeDecoder{buf: s.buf, sharer: sharerOf(s.buf)}
	nodes := s.byPath()
	var ns fbs.NodeSnapshot
	for i := nodes.first(base); i < s.root.NodesLength(); i++ {
		nodes.at(&ns, i)
		name, ok := strings.CutPrefix(d.path(&ns), base)
		if !ok {
			break
		}
		if child, _, deeper := strings.Cut(name, "/"); deeper {
			// '0' is the byte after '/'. max keeps the loop from going back in
			// a file whose nodes share paths, which may be out of order.
			i = max(i, nodes.first(base+child+"0")-1)
		} else if name != "" {
			var id NodeID
			copy(id[:], ns.Id(nil).Bytes())
			yield(name, id)
		}
	}
	return nil
}

// Nodes returns every node, sorted by path.
//
// A snapshot may store once a string or a vector that several of its nodes
// hold. Those nodes then share the slice it decodes to (see nodeDecoder):
// treat the slices of a node as read-only, or copy them. No writer stores
// anything but the names of dimensions that way.
func (s *Snapshot) Nodes() ([]*Node, error) { return s.nodesUnder("") }

// nodesUnder is Nodes for the nodes whose path begins with prefix.
func (s *Snapshot) nodesUnder(prefix string) (out []*Node, err error) {
	defer recoverFormat(&err)
	d := nodeDecoder{buf: s.buf, sharer: sharerOf(s.buf)}
	nodes := s.byPath()
	first, start := nodes.first(prefix), []byte(prefix)
	var ns fbs.NodeSnapshot
	count := sort.Search(vecLen(s.root.NodesLength(), s.buf)-first, func(i int) bool {
		nodes.at(&ns, first+i)
		return !bytes.HasPrefix(ns.Path(), start)
	})
	out = make([]*Node, 0, count)
	for i := range count {
		nodes.at(&ns, first+i)
		n, err := d.node(&ns)
		if err != nil {
			return nil, err
		}
		out = append(out, n)
	}
	return out, nil
}

// A nodeDecoder turns the nodes of a snapshot into Nodes, in time and memory
// that its size bounds: it decodes once a string or a vector that several
// nodes hold (see sharer), and those nodes share the slice it decoded to. A
// slice has no room to spare, so appending to one copies it.
//
// Upstream writes each dimension name once per snapshot, the one sharing
// that the nodes of its files have. A name decodes to a string, which cannot
// change.
type nodeDecoder struct {
	buf []byte
	sharer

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

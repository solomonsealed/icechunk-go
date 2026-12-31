package icechunk

import (
	"bytes"
	"encoding/binary"
	"errors"
	"fmt"
	"math/rand/v2"
	"os"
	"path/filepath"
	"reflect"
	"runtime"
	"slices"
	"sort"
	"strings"
	"testing"
	"unsafe"

	flatbuffers "github.com/google/flatbuffers/go"

	"github.com/solomonsealed/icechunk-go/internal/fbs"
	"github.com/solomonsealed/icechunk-go/internal/format"
)

// referenceNodes decodes the nodes of a snapshot's payload as Nodes did
// before it decoded anything once: with the generated accessors, every node
// on its own.
func referenceNodes(buf []byte) (out []*Node, err error) {
	defer recoverFormat(&err)
	root := fbs.GetRootAsSnapshot(buf, 0)
	out = make([]*Node, 0, vecLen(root.NodesLength(), buf))
	var ns fbs.NodeSnapshot
	for i := 0; i < root.NodesLength(); i++ {
		root.Nodes(&ns, i)
		n, err := referenceNode(&ns)
		if err != nil {
			return nil, err
		}
		out = append(out, n)
	}
	return out, nil
}

func referenceNode(ns *fbs.NodeSnapshot) (*Node, error) {
	n := &Node{
		Path:         string(ns.Path()),
		ZarrMetadata: append([]byte(nil), ns.UserDataBytes()...),
	}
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
		info := &ArrayInfo{}
		if a.HasShapeV2() {
			var d fbs.DimensionShapeV2
			for i := 0; i < a.ShapeV2Length(); i++ {
				a.ShapeV2(&d, i)
				info.Shape = append(info.Shape, DimensionShape{ArrayLength: d.ArrayLength(), NumChunks: d.NumChunks()})
			}
		} else {
			var d fbs.DimensionShape
			for i := 0; i < a.ShapeLength(); i++ {
				a.Shape(&d, i)
				var nc uint64
				switch {
				case d.ChunkLength() == 0 && d.ArrayLength() != 0:
					return nil, fmt.Errorf("%w: array %s has chunk_length 0", ErrFormat, n.Path)
				case d.ChunkLength() != 0:
					nc = (d.ArrayLength() + d.ChunkLength() - 1) / d.ChunkLength()
				}
				info.Shape = append(info.Shape, DimensionShape{ArrayLength: d.ArrayLength(), NumChunks: uint32(nc)})
			}
		}
		if count := vecLen(a.DimensionNamesLength(), a.Table().Bytes); count > 0 {
			var dn fbs.DimensionName
			info.DimensionNames = make([]string, count)
			for i := 0; i < count; i++ {
				a.DimensionNames(&dn, i)
				info.DimensionNames[i] = string(dn.Name())
			}
		}
		var mr fbs.ManifestRef
		var r fbs.ChunkIndexRange
		for i := 0; i < a.ManifestsLength(); i++ {
			a.Manifests(&mr, i)
			ref := ManifestRef{ID: idFrom12(mr.ObjectId(nil))}
			for j := 0; j < mr.ExtentsLength(); j++ {
				mr.Extents(&r, j)
				ref.Extents = append(ref.Extents, ChunkRange{From: r.From(), To: r.To()})
			}
			info.Manifests = append(info.Manifests, ref)
		}
		n.Array = info
	default:
		return nil, fmt.Errorf("%w: node %s has unknown type %d", ErrFormat, n.Path, ns.NodeDataType())
	}
	return n, nil
}

// referenceSize is how many bytes the nodes of referenceNodes take, give or
// take what the allocator rounds up: found by counting, without decoding.
func referenceSize(buf []byte) (size uint64) {
	root := fbs.GetRootAsSnapshot(buf, 0)
	var ns fbs.NodeSnapshot
	var a fbs.ArrayNodeData
	var dn fbs.DimensionName
	var mr fbs.ManifestRef
	for i := 0; i < root.NodesLength(); i++ {
		root.Nodes(&ns, i)
		size += uint64(unsafe.Sizeof(Node{})) + uint64(len(ns.Path())+ns.UserDataLength())
		var t flatbuffers.Table
		if ns.NodeDataType() != fbs.NodeDataArray || !ns.NodeData(&t) {
			continue
		}
		a.Init(t.Bytes, t.Pos)
		dims := a.ShapeLength()
		if a.HasShapeV2() {
			dims = a.ShapeV2Length()
		}
		size += uint64(unsafe.Sizeof(ArrayInfo{})) + uint64(dims)*uint64(unsafe.Sizeof(DimensionShape{}))
		for j := 0; j < a.DimensionNamesLength(); j++ {
			a.DimensionNames(&dn, j)
			size += uint64(unsafe.Sizeof("")) + uint64(len(dn.Name()))
		}
		for j := 0; j < a.ManifestsLength(); j++ {
			a.Manifests(&mr, j)
			size += uint64(unsafe.Sizeof(ManifestRef{})) + uint64(mr.ExtentsLength())*uint64(unsafe.Sizeof(ChunkRange{}))
		}
	}
	return size
}

// decodeWith decodes the nodes of a snapshot's payload with a decoder.
func decodeWith(buf []byte, d *nodeDecoder) (out []*Node, err error) {
	defer recoverFormat(&err)
	root := fbs.GetRootAsSnapshot(buf, 0)
	out = make([]*Node, 0, vecLen(root.NodesLength(), buf))
	var ns fbs.NodeSnapshot
	for i := 0; i < root.NodesLength(); i++ {
		root.Nodes(&ns, i)
		n, err := d.node(&ns)
		if err != nil {
			return nil, err
		}
		out = append(out, n)
	}
	return out, nil
}

// An offsetAt is an offset of a flatbuffer: where it is, and where the
// string, vector or table it points to starts.
type offsetAt struct{ at, to flatbuffers.UOffsetT }

// The kinds of offset that the nodes of a snapshot hold, as nodeOffsets
// names them.
var offsetKinds = []string{
	"node", "path", "user_data", "array data", "shape", "dimension_names", "dimension name", "name",
	"manifests", "manifest ref", "extents", "shape_v2", "shape_v2 dimension",
}

// nodeOffsets lists the offsets that the nodes of a snapshot's payload hold,
// by kind: those to the nodes, and those to each string, vector and table of
// a node.
func nodeOffsets(buf []byte) map[string][]offsetAt {
	out := map[string][]offsetAt{}
	field := func(kind string, tab flatbuffers.Table, slot flatbuffers.VOffsetT) (flatbuffers.UOffsetT, bool) {
		o := flatbuffers.UOffsetT(tab.Offset(slot))
		if o == 0 {
			return 0, false
		}
		at := tab.Pos + o
		out[kind] = append(out[kind], offsetAt{at, tab.Indirect(at)})
		return tab.Indirect(at), true
	}
	// The tables that the elements of the vector in a slot point to.
	elements := func(vector, kind string, tab flatbuffers.Table, slot flatbuffers.VOffsetT) (tables []flatbuffers.Table) {
		start, ok := field(vector, tab, slot)
		if !ok {
			return nil
		}
		for i := flatbuffers.UOffsetT(0); i < flatbuffers.UOffsetT(binary.LittleEndian.Uint32(buf[start:])); i++ {
			at := start + 4 + 4*i
			to := at + flatbuffers.UOffsetT(binary.LittleEndian.Uint32(buf[at:]))
			out[kind] = append(out[kind], offsetAt{at, to})
			tables = append(tables, flatbuffers.Table{Bytes: buf, Pos: to})
		}
		return tables
	}
	root := fbs.GetRootAsSnapshot(buf, 0).Table()
	for _, node := range elements("", "node", root, 8) {
		field("path", node, 6)
		field("user_data", node, 8)
		if fbs.NodeData(node.GetByte(node.Pos+flatbuffers.UOffsetT(node.Offset(10)))) != fbs.NodeDataArray {
			continue
		}
		to, _ := field("array data", node, 12)
		array := flatbuffers.Table{Bytes: buf, Pos: to}
		field("shape", array, 4)
		for _, name := range elements("dimension_names", "dimension name", array, 6) {
			field("name", name, 4)
		}
		for _, ref := range elements("manifests", "manifest ref", array, 8) {
			field("extents", ref, 6)
		}
		elements("shape_v2", "shape_v2 dimension", array, 10)
	}
	delete(out, "")
	return out
}

// shareAll returns a copy of a flatbuffer in which every one of some offsets
// points where the farthest of them does: all of them still point forward,
// as the offsets of a flatbuffer do.
func shareAll(buf []byte, offsets []offsetAt) []byte {
	out := slices.Clone(buf)
	var to flatbuffers.UOffsetT
	for _, o := range offsets {
		to = max(to, o.to)
	}
	for _, o := range offsets {
		binary.LittleEndian.PutUint32(out[o.at:], uint32(to-o.at))
	}
	return out
}

// v1Snapshot is the payload of a snapshot of n arrays as spec version 1 has
// them: their shape is a vector of structs, and they have no shape_v2. The
// first array has dims dimensions and the others one.
func v1Snapshot(n, dims int) []byte {
	b := flatbuffers.NewBuilder(1024)
	nodes := make([]flatbuffers.UOffsetT, n)
	for i := range nodes {
		d := 1
		if i == 0 {
			d = dims
		}
		fbs.ArrayNodeDataStartShapeVector(b, d)
		for j := d - 1; j >= 0; j-- {
			fbs.CreateDimensionShape(b, uint64(100*i+10*j+1), uint64(j%7+1))
		}
		shape := b.EndVector(d)
		manifests := offsetVector(b, nil)
		fbs.ArrayNodeDataStart(b)
		fbs.ArrayNodeDataAddShape(b, shape)
		fbs.ArrayNodeDataAddManifests(b, manifests)
		data := fbs.ArrayNodeDataEnd(b)
		path := b.CreateString(fmt.Sprintf("/v1-%06d", i))
		userData := b.CreateByteVector([]byte(`{"zarr_format":3}`))
		fbs.NodeSnapshotStart(b)
		fbs.NodeSnapshotAddId(b, createID8(b, NodeID{1, byte(i), byte(i >> 8)}))
		fbs.NodeSnapshotAddPath(b, path)
		fbs.NodeSnapshotAddUserData(b, userData)
		fbs.NodeSnapshotAddNodeDataType(b, fbs.NodeDataArray)
		fbs.NodeSnapshotAddNodeData(b, data)
		nodes[i] = fbs.NodeSnapshotEnd(b)
	}
	fbs.SnapshotStartManifestFilesVector(b, 0)
	files := b.EndVector(0)
	metadata := metadataVector(b, nil)
	message := b.CreateString("spec version 1")
	nodesVector := offsetVector(b, nodes)
	fbs.SnapshotStart(b)
	fbs.SnapshotAddId(b, createID12(b, ObjectID12{1}))
	fbs.SnapshotAddNodes(b, nodesVector)
	fbs.SnapshotAddFlushedAt(b, 1700000000000000)
	fbs.SnapshotAddMessage(b, message)
	fbs.SnapshotAddMetadata(b, metadata)
	fbs.SnapshotAddManifestFiles(b, files)
	b.FinishWithFileIdentifier(fbs.SnapshotEnd(b), fileIdentifier)
	return b.FinishedBytes()
}

// payloadOf encodes nodes as this writer does and returns the payload.
func payloadOf(t *testing.T, nodes []*Node) []byte {
	t.Helper()
	raw, err := encodeSnapshot(&snapshotSpec{id: SnapshotID{1}, message: "nodes", nodes: nodes})
	if err != nil {
		t.Fatal(err)
	}
	_, buf, err := format.Decode(raw, format.FileTypeSnapshot, 0)
	if err != nil {
		t.Fatal(err)
	}
	return buf
}

// variedNodes are groups and arrays that differ from each other in every
// string and vector they hold: n of them, the first an array.
func variedNodes(n int) []*Node {
	nodes := make([]*Node, n)
	for i := range nodes {
		node := &Node{ID: NodeID{3, byte(i), byte(i >> 8)}, Path: fmt.Sprintf("/varied/%04d", i), Type: GroupNode}
		node.ZarrMetadata = []byte(fmt.Sprintf(`{"zarr_format":3,"attributes":{"n":%d}}`, i))
		if i%5 != 4 {
			node.Type = ArrayNode
			node.Array = &ArrayInfo{}
			for j := 0; j < i%4; j++ {
				node.Array.Shape = append(node.Array.Shape, DimensionShape{ArrayLength: uint64(1000*i + j), NumChunks: uint32(i + j)})
			}
			if i%3 != 2 {
				node.Array.DimensionNames = make([]string, i%4)
				for j := range node.Array.DimensionNames {
					if (i+j)%4 != 3 { // The others have no name.
						node.Array.DimensionNames[j] = fmt.Sprintf("dimension-%d-%d", i%7, j)
					}
				}
			}
			for j := 0; j < (i+2)%5; j++ {
				ref := ManifestRef{ID: ManifestID{byte(i), byte(j)}}
				for k := 0; k < (i+j)%4; k++ {
					ref.Extents = append(ref.Extents, ChunkRange{From: uint32(i + k), To: uint32(i + j + k + 1)})
				}
				node.Array.Manifests = append(node.Array.Manifests, ref)
			}
		}
		nodes[i] = node
	}
	return nodes
}

// fixtureSnapshots returns the payload and the spec version of every
// snapshot in the fixture repositories, by file name.
func fixtureSnapshots(t *testing.T) (payloads map[string][]byte, specs map[string]uint8) {
	t.Helper()
	payloads, specs = map[string][]byte{}, map[string]uint8{}
	for _, pattern := range []string{"testdata/upstream/*/snapshots/*", "testdata/generated/*/snapshots/*"} {
		names, err := filepath.Glob(pattern)
		if err != nil {
			t.Fatal(err)
		}
		for _, name := range names {
			raw, err := os.ReadFile(name)
			if err != nil {
				t.Fatal(err)
			}
			h, buf, err := format.Decode(raw, format.FileTypeSnapshot, 0)
			if err != nil {
				t.Fatalf("%s: %v", name, err)
			}
			payloads[name], specs[name] = buf, h.SpecVersion
		}
	}
	if len(payloads) < 60 {
		t.Fatalf("found %d snapshots in the fixtures", len(payloads))
	}
	return payloads, specs
}

// exact reports the first slice of some nodes that could be appended to
// without being copied.
func exact(nodes []*Node) string {
	for i, n := range nodes {
		spare := cap(n.ZarrMetadata) != len(n.ZarrMetadata)
		if a := n.Array; a != nil {
			spare = spare || cap(a.Shape) != len(a.Shape) || cap(a.DimensionNames) != len(a.DimensionNames) || cap(a.Manifests) != len(a.Manifests)
			for _, ref := range a.Manifests {
				spare = spare || cap(ref.Extents) != len(ref.Extents)
			}
		}
		if spare {
			return fmt.Sprintf("node %d (%s) holds a slice with room to spare", i, n.Path)
		}
	}
	return ""
}

// Nodes and Node decode a snapshot to what they decoded it to before they
// decoded anything once, whatever its offsets share and whenever the decoder
// starts to remember: every snapshot of the fixture repositories, which
// upstream wrote in spec versions 1 and 2, and snapshots from this writer,
// as they are and with all the offsets of each kind pointing at one string,
// vector or table.
func TestNodesDecodeAsBefore(t *testing.T) {
	payloads, specs := fixtureSnapshots(t)
	fixtures := len(payloads)
	payloads["varied nodes"], specs["varied nodes"] = payloadOf(t, variedNodes(60)), writeSpecVersion
	payloads["nodes of 1000"], specs["nodes of 1000"] = payloadOf(t, variedNodes(1000)), writeSpecVersion
	payloads["spec version 1"], specs["spec version 1"] = v1Snapshot(40, 5), 1

	files, nodes, remembered := 0, 0, 0
	held, shared, started := map[string]int{}, map[string]int{}, map[string]int{}
	for name, payload := range payloads {
		kinds := nodeOffsets(payload)
		for _, kind := range offsetKinds {
			held[kind] += len(kinds[kind])
		}
		for _, kind := range append([]string{""}, offsetKinds...) {
			buf, what := payload, name
			if kind != "" {
				if len(kinds[kind]) < 2 {
					continue
				}
				buf, what = shareAll(payload, kinds[kind]), fmt.Sprintf("%s with one %s", name, kind)
				shared[kind]++
			}
			want, err := referenceNodes(buf)
			if err != nil {
				t.Errorf("%s: %v", what, err)
				continue
			}
			files++
			nodes += len(want)

			s, err := parseSnapshot(stored(t, format.FileTypeSnapshot, specs[name], buf), 0)
			if err != nil {
				t.Errorf("%s: %v", what, err)
				continue
			}
			got, err := s.Nodes()
			if err != nil || !reflect.DeepEqual(got, want) {
				t.Errorf("%s: Nodes differs (%v)", what, err)
			}
			if why := exact(got); why != "" {
				t.Errorf("%s: Nodes: %s", what, why)
			}
			// Node finds the first node of a path that sorts at or after it.
			for i, n := range want {
				if i > 0 && n.Path == want[i-1].Path {
					continue
				}
				first := sort.Search(len(want), func(j int) bool { return want[j].Path >= n.Path })
				got, err := s.Node(n.Path)
				if first == len(want) || want[first].Path != n.Path {
					if err == nil {
						t.Errorf("%s: Node(%q) found a node", what, n.Path)
					}
				} else if err != nil || !reflect.DeepEqual(got, want[first]) {
					t.Errorf("%s: Node(%q) differs (%v)", what, n.Path, err)
				}
			}

			// A decoder that remembers from the start, and ones that start
			// to after so many bytes.
			for _, c := range []struct {
				when   string
				budget int
				start  bool
			}{
				{"remembering from the start", 0, true},
				{"remembering after a byte", 0, false},
				{"remembering after 64 bytes", 64, false},
				{"remembering after an eighth of it", len(buf) / 8, false},
				{"remembering after the whole of it", len(buf), false},
				{"remembering after ten times as much", 10 * len(buf), false},
			} {
				d := &nodeDecoder{buf: buf, sharer: sharer{budget: c.budget, sharing: c.start}}
				got, err := decodeWith(buf, d)
				if err != nil || !reflect.DeepEqual(got, want) {
					t.Errorf("%s, %s: the nodes differ (%v)", what, c.when, err)
				}
				if why := exact(got); why != "" {
					t.Errorf("%s, %s: %s", what, c.when, why)
				}
				if d.sharing {
					started[c.when]++
				}
				// What Nodes does: a file from a writer is never remembered.
				if kind == "" && c.budget >= len(buf) && d.sharing {
					t.Errorf("%s, %s: the decoder did, though the file shares nothing but the names of dimensions", what, c.when)
				}
				remembered += len(d.strings) + len(d.userData) + len(d.shapes) + len(d.shapesV2) + len(d.names) + len(d.manifests) + len(d.extents)
			}
		}
	}
	for _, kind := range offsetKinds {
		if held[kind] == 0 || shared[kind] == 0 {
			t.Errorf("%d offsets to a %s in the files, shared in %d of them", held[kind], kind, shared[kind])
		}
	}
	for _, when := range []string{"remembering from the start", "remembering after a byte", "remembering after 64 bytes", "remembering after an eighth of it"} {
		if started[when] < files/2 {
			t.Errorf("%s: %d of %d decoders did", when, started[when], files)
		}
	}
	if started["remembering after ten times as much"] != 0 {
		t.Errorf("%d decoders remembered a file that small", started["remembering after ten times as much"])
	}
	t.Logf("%d files (%d fixtures, each shared in up to %d ways) of %d nodes; %d strings and vectors remembered, by %v; shared: %v",
		files, fixtures, len(offsetKinds), nodes, remembered, started, shared)
}

// allocated is how many bytes f allocates.
func allocated(f func()) uint64 {
	var before, after runtime.MemStats
	runtime.ReadMemStats(&before)
	f()
	runtime.ReadMemStats(&after)
	return after.TotalAlloc - before.TotalAlloc
}

// The nodes of a snapshot take memory in proportion to its size, whatever
// its offsets share. Each of these snapshots holds one long string or
// vector that all the offsets of a kind point at, so that nodes decoded each
// on its own take hundreds of times the snapshot; here they must take no
// more than 64 bytes for each byte of it. (A snapshot from a writer takes
// one or two. The most a snapshot can ask for is an array for an offset to
// it: 136 bytes for 4.)
func TestNodesOfSharedOffsets(t *testing.T) {
	const perByte = 64
	groups := func(n int, first *Node) []*Node {
		nodes := []*Node{first}
		for i := 1; i < n; i++ {
			nodes = append(nodes, &Node{ID: NodeID{2, byte(i), byte(i >> 8)}, Path: fmt.Sprintf("/g%06d", i), Type: GroupNode, ZarrMetadata: []byte("{}")})
		}
		return nodes
	}
	arrays := func(n int, first *Node) []*Node {
		nodes := groups(n, first)
		for _, node := range nodes[1:] {
			node.Type = ArrayNode
			node.Array = &ArrayInfo{Shape: []DimensionShape{{ArrayLength: 10, NumChunks: 2}}, DimensionNames: []string{"x"}}
		}
		return nodes
	}
	array := func(a *ArrayInfo) *Node {
		return &Node{ID: NodeID{1}, Path: "/a", Type: ArrayNode, ZarrMetadata: []byte("{}"), Array: a}
	}
	refs := func(n, extents int) []ManifestRef {
		out := make([]ManifestRef, n)
		for i := range out {
			out[i].ID = ManifestID{byte(i), byte(i >> 8)}
			for j := 0; j < extents && (i == 0 || j == 0); j++ {
				out[i].Extents = append(out[i].Extents, ChunkRange{From: uint32(j), To: uint32(i + j + 1)})
			}
		}
		return out
	}
	// The names of n dimensions, the first of them long, or n dimensions
	// without a name.
	names := func(n, first int) []string {
		out := make([]string, n)
		for i := range out {
			if first > 0 {
				out[i] = fmt.Sprintf("d%05d", i)
			}
		}
		out[0] = strings.Repeat("n", first)
		return out
	}
	dims := func(n int) []DimensionShape {
		out := make([]DimensionShape, n)
		for i := range out {
			out[i] = DimensionShape{ArrayLength: uint64(10 * i), NumChunks: uint32(i)}
		}
		return out
	}
	long := strings.Repeat("u", 24000)

	for _, c := range []struct {
		kind  string // The offsets that all point at one string, vector or table.
		nodes func(t *testing.T) []byte
		one   string // The node to read with Node, or all of them with Nodes.
	}{
		{"node", func(t *testing.T) []byte {
			return payloadOf(t, groups(1200, array(&ArrayInfo{Manifests: refs(1200, 1)})))
		}, ""},
		{"path", func(t *testing.T) []byte {
			return payloadOf(t, groups(1200, &Node{ID: NodeID{1}, Path: "/" + long, Type: GroupNode, ZarrMetadata: []byte("{}")}))
		}, ""},
		{"user_data", func(t *testing.T) []byte {
			return payloadOf(t, groups(1200, &Node{ID: NodeID{1}, Path: "/a", Type: GroupNode, ZarrMetadata: []byte(long)}))
		}, ""},
		{"array data", func(t *testing.T) []byte {
			return payloadOf(t, arrays(1200, array(&ArrayInfo{Manifests: refs(1200, 1)})))
		}, ""},
		{"manifests", func(t *testing.T) []byte {
			return payloadOf(t, arrays(1200, array(&ArrayInfo{Manifests: refs(1200, 1)})))
		}, ""},
		{"manifest ref", func(t *testing.T) []byte {
			return payloadOf(t, []*Node{array(&ArrayInfo{Manifests: refs(1200, 1200)})})
		}, "/a"},
		{"extents", func(t *testing.T) []byte {
			return payloadOf(t, []*Node{array(&ArrayInfo{Manifests: refs(1200, 1200)})})
		}, "/a"},
		{"dimension_names", func(t *testing.T) []byte {
			return payloadOf(t, arrays(1500, array(&ArrayInfo{DimensionNames: names(1500, 0)})))
		}, ""},
		{"dimension name", func(t *testing.T) []byte {
			return payloadOf(t, []*Node{array(&ArrayInfo{DimensionNames: names(1200, len(long))})})
		}, "/a"},
		{"name", func(t *testing.T) []byte {
			return payloadOf(t, []*Node{array(&ArrayInfo{DimensionNames: names(1200, len(long))})})
		}, "/a"},
		{"shape_v2", func(t *testing.T) []byte { return payloadOf(t, arrays(1800, array(&ArrayInfo{Shape: dims(1800)}))) }, ""},
		{"shape", func(t *testing.T) []byte { return v1Snapshot(1200, 1200) }, ""},
	} {
		base := c.nodes(t)
		offsets := nodeOffsets(base)[c.kind]
		if len(offsets) < 1200 {
			t.Fatalf("%d offsets to a %s", len(offsets), c.kind)
		}
		buf := shareAll(base, offsets)
		limit, each := uint64(perByte*len(buf)), referenceSize(buf)
		if each < 2*limit {
			t.Fatalf("one %s: nodes decoded each on its own take %d bytes, which is not much more than %d", c.kind, each, limit)
		}
		s, err := parseSnapshot(stored(t, format.FileTypeSnapshot, writeSpecVersion, buf), 0)
		if err != nil {
			t.Errorf("one %s: %v", c.kind, err)
			continue
		}
		var got []*Node
		took := allocated(func() {
			if c.one == "" {
				got, err = s.Nodes()
			} else {
				var n *Node
				n, err = s.Node(c.one)
				got = []*Node{n}
			}
		})
		if err != nil {
			t.Errorf("one %s: %v", c.kind, err)
			continue
		}
		if took > limit {
			t.Errorf("one %s: a snapshot of %d bytes took %d to decode, more than %d", c.kind, len(buf), took, limit)
		}
		if why := exact(got); why != "" {
			t.Errorf("one %s: %s", c.kind, why)
		}
		// The first, the middle and the last node are what each decodes to
		// on its own.
		root := fbs.GetRootAsSnapshot(buf, 0)
		var ns fbs.NodeSnapshot
		for _, i := range []int{0, len(got) / 2, len(got) - 1}[:min(3, len(got))] {
			at := i
			if c.one != "" {
				at = sort.Search(root.NodesLength(), func(j int) bool {
					root.Nodes(&ns, j)
					return bytes.Compare(ns.Path(), []byte(c.one)) >= 0
				})
			}
			root.Nodes(&ns, at)
			want, err := referenceNode(&ns)
			if err != nil || !reflect.DeepEqual(got[i], want) {
				t.Errorf("one %s: node %d differs (%v)", c.kind, i, err)
			}
		}
		t.Logf("one %s: a snapshot of %d bytes took %d to decode, %.1f for each byte; each node on its own, %.0f",
			c.kind, len(buf), took, float64(took)/float64(len(buf)), float64(each)/float64(len(buf)))
	}
}

// A snapshot in which 5,000 offsets point at one array of 5,000 manifests,
// 440 kB that compress to a file of 83 kB, holds 25,000,000 manifest refs:
// a gigabyte of them when each node has its own. The vector is decoded while
// the vectors decoded add up to no more than the snapshot, once more to
// exceed it and once more to be remembered: the nodes after that hold the
// same slice.
func TestNodesShareWhatTheirSnapshotShares(t *testing.T) {
	const refs = 5000
	buf, _ := sharedNodes(t, 5000, refs, 4999)
	s, err := parseSnapshot(stored(t, format.FileTypeSnapshot, writeSpecVersion, buf), 0)
	if err != nil {
		t.Fatal(err)
	}
	var nodes []*Node
	took := allocated(func() { nodes, err = s.Nodes() })
	if err != nil || len(nodes) != 5001 {
		t.Fatalf("%d nodes, %v", len(nodes), err)
	}
	slices, held := map[*ManifestRef]int{}, 0
	for _, n := range nodes {
		if n.Type != ArrayNode {
			continue
		}
		if n.Path != "/a" || len(n.Array.Manifests) != refs || n.Array.Manifests[refs-1].ID != (ManifestID{byte((refs - 1) & 0xff), byte((refs - 1) >> 8)}) {
			t.Fatalf("an array %s of %d manifests", n.Path, len(n.Array.Manifests))
		}
		slices[&n.Array.Manifests[0]]++
		held += len(n.Array.Manifests)
	}
	if most := len(buf)/(4*refs) + 2; held != 5000*refs || len(slices) > most {
		t.Errorf("%d manifest refs in %d slices, want %d in at most %d", held, len(slices), 5000*refs, most)
	}
	if took > uint64(64*len(buf)) {
		t.Errorf("a snapshot of %d bytes took %d to decode", len(buf), took)
	}
	if why := exact(nodes); why != "" {
		t.Error(why)
	}
	// Appending to a slice that nodes share copies it.
	first, last := nodes[0].Array, nodes[len(nodes)-2].Array
	if &first.Manifests[0] == &last.Manifests[0] {
		t.Fatal("the first and the last array hold the same slice: nothing was decoded before the decoder remembered")
	}
	before := nodes[len(nodes)-3].Array
	if before == last || &before.Manifests[0] != &last.Manifests[0] {
		t.Fatal("the last two arrays do not hold the same slice")
	}
	last.Manifests = append(last.Manifests, ManifestRef{ID: ManifestID{9}})
	if len(before.Manifests) != refs || &before.Manifests[0] == &last.Manifests[0] {
		t.Error("appending to a node's manifests changed another node's")
	}
	t.Logf("a snapshot of %d bytes: %d manifest refs in %d slices, %d bytes to decode", len(buf), held, len(slices), took)
}

// A snapshot from a writer shares nothing but the names of dimensions, and
// is decoded without anything being remembered: Nodes takes the memory of a
// decoder that never remembers, and Node for each node little more, which
// is far less than that of a decoder that always does.
func TestNodesOfAWriterAreNotRemembered(t *testing.T) {
	buf := payloadOf(t, variedNodes(3000))
	s, err := parseSnapshot(stored(t, format.FileTypeSnapshot, writeSpecVersion, buf), 0)
	if err != nil {
		t.Fatal(err)
	}
	var nodes []*Node
	never := allocated(func() { nodes, err = decodeWith(buf, &nodeDecoder{buf: buf, sharer: sharer{budget: 1 << 30}}) })
	if err != nil || len(nodes) != 3000 {
		t.Fatalf("%d nodes, %v", len(nodes), err)
	}
	always := allocated(func() { _, err = decodeWith(buf, &nodeDecoder{buf: buf, sharer: sharer{sharing: true}}) })
	if err != nil {
		t.Fatal(err)
	}
	all := allocated(func() { _, err = s.Nodes() })
	if err != nil {
		t.Fatal(err)
	}
	each := allocated(func() {
		for _, n := range nodes {
			if _, err = s.Node(n.Path); err != nil {
				t.Fatal(err)
			}
		}
	})
	t.Logf("3000 nodes: %d bytes when nothing is remembered and %d when everything is; Nodes %d, Node for each %d", never, always, all, each)
	if always < never+never/5 {
		t.Fatalf("remembering takes %d bytes, hardly more than the %d of not remembering", always, never)
	}
	if all > never+never/50 {
		t.Errorf("Nodes took %d bytes, a decoder that never remembers %d", all, never)
	}
	// Node also allocates for the path it looks up.
	if each > (never+always)/2 {
		t.Errorf("Node for each node took %d bytes, a decoder that never remembers %d", each, never)
	}
}

// A vector is remembered for what it was read as. Here two arrays hold one
// vector, the first as its shape in spec version 1, a vector of structs, and
// the second as its shape_v2, a vector of offsets to tables: the bytes that
// are a length to the first are an offset to a table to the second. Each
// array has the shape that its own reading gives, in whichever order the
// two are decoded.
func TestNodesOfOneVectorReadTwoWays(t *testing.T) {
	for _, order := range [][2]int{{0, 1}, {1, 0}} {
		b := flatbuffers.NewBuilder(1024)
		// A dimension as shape_v2 has them, for the vector to point at.
		fbs.DimensionShapeV2Start(b)
		fbs.DimensionShapeV2AddArrayLength(b, 77)
		fbs.DimensionShapeV2AddNumChunks(b, 7)
		fbs.DimensionShapeV2End(b)

		node := func(i int, shape, shapeV2 flatbuffers.UOffsetT) flatbuffers.UOffsetT {
			manifests := offsetVector(b, nil)
			fbs.ArrayNodeDataStart(b)
			fbs.ArrayNodeDataAddShape(b, shape)
			fbs.ArrayNodeDataAddManifests(b, manifests)
			if shapeV2 != 0 {
				fbs.ArrayNodeDataAddShapeV2(b, shapeV2)
			}
			data := fbs.ArrayNodeDataEnd(b)
			path := b.CreateString(fmt.Sprintf("/array-%d", i))
			userData := b.CreateByteVector([]byte("{}"))
			fbs.NodeSnapshotStart(b)
			fbs.NodeSnapshotAddId(b, createID8(b, NodeID{byte(i)}))
			fbs.NodeSnapshotAddPath(b, path)
			fbs.NodeSnapshotAddUserData(b, userData)
			fbs.NodeSnapshotAddNodeDataType(b, fbs.NodeDataArray)
			fbs.NodeSnapshotAddNodeData(b, data)
			return fbs.NodeSnapshotEnd(b)
		}
		// The array of spec version 1, with one dimension.
		fbs.ArrayNodeDataStartShapeVector(b, 1)
		fbs.CreateDimensionShape(b, 0, 3)
		v1 := node(0, b.EndVector(1), 0)
		// The array of spec version 2: its shape_v2 is repointed below.
		fbs.ArrayNodeDataStartShapeVector(b, 0)
		empty := b.EndVector(0)
		v2 := node(1, empty, offsetVector(b, nil))

		nodes := []flatbuffers.UOffsetT{v1, v2}
		fbs.SnapshotStartManifestFilesVector(b, 0)
		files := b.EndVector(0)
		metadata := metadataVector(b, nil)
		message := b.CreateString("one vector, read two ways")
		nodesVector := offsetVector(b, []flatbuffers.UOffsetT{nodes[order[0]], nodes[order[1]]})
		fbs.SnapshotStart(b)
		fbs.SnapshotAddId(b, createID12(b, ObjectID12{1}))
		fbs.SnapshotAddNodes(b, nodesVector)
		fbs.SnapshotAddMessage(b, message)
		fbs.SnapshotAddMetadata(b, metadata)
		fbs.SnapshotAddManifestFiles(b, files)
		b.FinishWithFileIdentifier(fbs.SnapshotEnd(b), fileIdentifier)
		buf := b.FinishedBytes()

		root := fbs.GetRootAsSnapshot(buf, 0)
		var first, second fbs.ArrayNodeData
		for i := 0; i < 2; i++ {
			var ns fbs.NodeSnapshot
			var tab flatbuffers.Table
			root.Nodes(&ns, i)
			ns.NodeData(&tab)
			if string(ns.Path()) == "/array-0" {
				first.Init(tab.Bytes, tab.Pos)
			} else {
				second.Init(tab.Bytes, tab.Pos)
			}
		}
		// The table is the last thing in the file: the root's vtable is
		// the first, and a table of two fields takes 8 bytes of vtable, an
		// offset to it and 12 bytes of fields.
		table, vector := len(buf)-16, first.ShapeAt()
		var dim fbs.DimensionShapeV2
		dim.Init(buf, flatbuffers.UOffsetT(table))
		if dim.ArrayLength() != 77 || dim.NumChunks() != 7 || first.ShapeLength() != 1 || vector < 0 {
			t.Fatalf("the dimension is not at %d (%d, %d), or the shape of %d dimensions not at %d", table, dim.ArrayLength(), dim.NumChunks(), first.ShapeLength(), vector)
		}
		// The first array's length, which is the second's offset to the table.
		binary.LittleEndian.PutUint32(buf[vector+4:], uint32(table-(vector+4)))
		tab := second.Table()
		field := int(tab.Pos) + int(tab.Offset(10))
		if field > vector {
			t.Fatalf("the second array, at %d, is after the vector at %d", field, vector)
		}
		binary.LittleEndian.PutUint32(buf[field:], uint32(vector-field))

		want, err := referenceNodes(buf)
		if err != nil || len(want) != 2 {
			t.Fatalf("%d nodes, %v", len(want), err)
		}
		length := uint64(table - (vector + 4))
		shapes := map[string][]DimensionShape{
			"/array-0": {{ArrayLength: length, NumChunks: uint32((length + 2) / 3)}},
			"/array-1": {{ArrayLength: 77, NumChunks: 7}},
		}
		for _, n := range want {
			if !reflect.DeepEqual(n.Array.Shape, shapes[n.Path]) {
				t.Fatalf("%s has the shape %v on its own, want %v", n.Path, n.Array.Shape, shapes[n.Path])
			}
		}
		s, err := parseSnapshot(stored(t, format.FileTypeSnapshot, writeSpecVersion, buf), 0)
		if err != nil {
			t.Fatal(err)
		}
		byPath := []*Node{want[order[0]], want[order[1]]}
		if got, err := s.Nodes(); err != nil || !reflect.DeepEqual(got, byPath) {
			t.Errorf("%s first: Nodes differs (%v)", want[0].Path, err)
		}
		got, err := decodeWith(buf, &nodeDecoder{buf: buf, sharer: sharer{sharing: true}})
		if err != nil || !reflect.DeepEqual(got, want) {
			t.Errorf("%s first, remembering: %s has the shape %v and %s %v (%v)", want[0].Path, got[0].Path, got[0].Array.Shape, got[1].Path, got[1].Array.Shape, err)
		}
	}
}

// The decoder remembers once the strings and vectors it has decoded add up
// to more than its budget: not while they add up to it, and not the one
// that exceeds it, whose start it did not ask for. From then on it counts no
// more.
func TestDecoderRemembersPastItsBudget(t *testing.T) {
	d := &sharer{budget: 10}
	if d.spend(4) || d.spend(6) || d.sharing || d.budget != 0 {
		t.Fatalf("after 10 bytes of 10: remembering is %v, %d bytes left", d.sharing, d.budget)
	}
	if d.spend(1) || !d.sharing {
		t.Fatalf("after 11 bytes of 10: remembering is %v", d.sharing)
	}
	if !d.spend(1<<30) || !d.spend(1<<30) || !d.sharing || d.budget != -1 {
		t.Fatalf("after more: remembering is %v, %d bytes left", d.sharing, d.budget)
	}
	// Nothing is remembered for a field that its table lacks.
	var m map[int]string
	remember(&m, -1, "absent")
	remember(&m, 0, "at the start")
	remember(&m, 7, "seven")
	if len(m) != 2 || m[0] != "at the start" || m[7] != "seven" {
		t.Errorf("remembered %v", m)
	}
}

// A vector that claims more elements than the snapshot has room for is
// refused before anything is allocated for them: each kind of vector that a
// node holds, with one element more than would fit in the whole snapshot.
func TestNodesOfVectorsLongerThanTheSnapshot(t *testing.T) {
	v2, v1 := payloadOf(t, variedNodes(3000)), v1Snapshot(3000, 3)
	for _, c := range []struct {
		kind    string
		payload []byte
		size    int // The bytes that an element takes in the snapshot.
	}{
		{"shape", v1, 16}, {"shape_v2", v2, 4}, {"dimension_names", v2, 4}, {"manifests", v2, 4}, {"extents", v2, 8},
	} {
		offsets := nodeOffsets(c.payload)[c.kind]
		if len(offsets) == 0 {
			t.Fatalf("no %s", c.kind)
		}
		// One that has elements, so that it is not an empty vector that
		// other nodes could hold as well.
		var at flatbuffers.UOffsetT
		for _, o := range offsets {
			if binary.LittleEndian.Uint32(c.payload[o.to:]) > 0 {
				at = o.to
				break
			}
		}
		if at == 0 {
			t.Fatalf("every %s is empty", c.kind)
		}
		for _, n := range []uint32{uint32(len(c.payload)/c.size + 1), 1 << 31, 1<<32 - 1} {
			buf := slices.Clone(c.payload)
			binary.LittleEndian.PutUint32(buf[at:], n)
			s, err := parseSnapshot(stored(t, format.FileTypeSnapshot, writeSpecVersion, buf), 0)
			if err != nil {
				// The walk follows the manifest refs when the file is loaded.
				if c.kind != "manifests" || !errors.Is(err, ErrFormat) {
					t.Errorf("%s of %d elements: %v", c.kind, n, err)
				}
				s = &Snapshot{buf: buf, root: fbs.GetRootAsSnapshot(buf, 0)}
			}
			took := allocated(func() { _, err = s.Nodes() })
			if !errors.Is(err, ErrFormat) {
				t.Errorf("%s of %d elements in a snapshot of %d bytes: %v", c.kind, n, len(buf), err)
			}
			if took > uint64(len(buf)/2) {
				t.Errorf("%s of %d elements in a snapshot of %d bytes: %d bytes allocated", c.kind, n, len(buf), took)
			}
		}
	}
}

// A corrupt snapshot decodes to what it decoded to before, or is an error
// as it was before: every snapshot of the fixture repositories with a few
// of its bytes or offsets changed at random, which makes offsets point at
// other strings, vectors and tables, into the middle of them and outside
// the file.
func TestNodesOfCorruptSnapshotsDecodeAsBefore(t *testing.T) {
	payloads, _ := fixtureSnapshots(t)
	payloads["varied nodes"] = payloadOf(t, variedNodes(60))
	payloads["spec version 1"] = v1Snapshot(40, 5)
	names := make([]string, 0, len(payloads))
	for name := range payloads {
		names = append(names, name)
	}
	sort.Strings(names)
	rng := rand.New(rand.NewPCG(1, 2))
	const each = 100
	read, refused := 0, 0
	for _, name := range names {
		payload := payloads[name]
		words := len(payload) / 4
		for i := 0; i < each; i++ {
			buf := slices.Clone(payload)
			for k := rng.IntN(3) + 1; k > 0; k-- {
				at := 4 * rng.IntN(words)
				switch rng.IntN(4) {
				case 0: // A byte of any value.
					buf[rng.IntN(len(buf))] = byte(rng.IntN(256))
				case 1: // An offset or a length of another place.
					copy(buf[at:at+4], payload[4*rng.IntN(words):])
				case 2: // A small offset or length.
					binary.LittleEndian.PutUint32(buf[at:], uint32(rng.IntN(64)))
				case 3: // An offset to somewhere else in the file.
					binary.LittleEndian.PutUint32(buf[at:], uint32(rng.IntN(len(buf))-at))
				}
			}
			want, wantErr := referenceNodes(buf)
			if wantErr == nil {
				read++
			} else {
				refused++
			}
			for when, d := range map[string]*nodeDecoder{
				"as Nodes does":              {buf: buf, sharer: sharerOf(buf)},
				"remembering from the start": {buf: buf, sharer: sharer{sharing: true}},
				"remembering after 64 bytes": {buf: buf, sharer: sharer{budget: 64}},
			} {
				got, err := decodeWith(buf, d)
				if (err == nil) != (wantErr == nil) || (err != nil && !errors.Is(err, ErrFormat)) {
					t.Errorf("%s, change %d, %s: %v, before %v", name, i, when, err, wantErr)
				} else if err == nil && !reflect.DeepEqual(got, want) {
					t.Errorf("%s, change %d, %s: the nodes differ", name, i, when)
				}
			}
		}
	}
	if read < len(names)*each/10 || refused < len(names)*each/10 {
		t.Errorf("%d corrupt snapshots were read and %d refused", read, refused)
	}
	t.Logf("%d corrupt snapshots read as before, %d refused as before", read, refused)
}

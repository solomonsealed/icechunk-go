package fbs

import (
	"encoding/binary"
	"fmt"
	"math/rand"
	"regexp"
	"slices"
	"sort"
	"strings"
	"testing"

	flatbuffers "github.com/google/flatbuffers/go"
)

func testOffsets(b *flatbuffers.Builder, offs []flatbuffers.UOffsetT) flatbuffers.UOffsetT {
	b.StartVector(4, len(offs), 4)
	for i := len(offs) - 1; i >= 0; i-- {
		b.PrependUOffsetT(offs[i])
	}
	return b.EndVector(len(offs))
}

func testID12(b *flatbuffers.Builder, n int) flatbuffers.UOffsetT {
	return CreateObjectId12(b, byte(n), byte(n>>8), 3, 4, 5, 6, 7, 8, 9, 10, 11, 12)
}

func testID8(b *flatbuffers.Builder, n int) flatbuffers.UOffsetT {
	return CreateObjectId8(b, byte(n), byte(n>>8), 3, 4, 5, 6, 7, 8)
}

func testManifestRef(b *flatbuffers.Builder, n int) flatbuffers.UOffsetT {
	ManifestRefStartExtentsVector(b, n%3)
	for k := 0; k < n%3; k++ {
		CreateChunkIndexRange(b, uint32(k), uint32(k+1))
	}
	extents := b.EndVector(n % 3)
	ManifestRefStart(b)
	ManifestRefAddObjectId(b, testID12(b, n))
	ManifestRefAddExtents(b, extents)
	return ManifestRefEnd(b)
}

// testNode builds a node: a group, or an array with the manifest refs given.
// An array has dimension names when named is set, and so one of two vtables.
func testNode(b *flatbuffers.Builder, n int, array, named bool, refs []flatbuffers.UOffsetT) flatbuffers.UOffsetT {
	path := b.CreateString(fmt.Sprintf("/node-%04d", n))
	userData := b.CreateByteVector([]byte(`{"zarr_format":3}`))
	typ := NodeDataGroup
	var data flatbuffers.UOffsetT
	if array {
		manifests := testOffsets(b, refs)
		var names flatbuffers.UOffsetT
		if named {
			DimensionNameStart(b)
			names = testOffsets(b, []flatbuffers.UOffsetT{DimensionNameEnd(b)})
		}
		DimensionShapeV2Start(b)
		DimensionShapeV2AddArrayLength(b, 10)
		DimensionShapeV2AddNumChunks(b, 2)
		shapeV2 := testOffsets(b, []flatbuffers.UOffsetT{DimensionShapeV2End(b)})
		ArrayNodeDataStartShapeVector(b, 0)
		shape := b.EndVector(0)
		ArrayNodeDataStart(b)
		ArrayNodeDataAddShape(b, shape)
		if named {
			ArrayNodeDataAddDimensionNames(b, names)
		}
		ArrayNodeDataAddManifests(b, manifests)
		ArrayNodeDataAddShapeV2(b, shapeV2)
		typ, data = NodeDataArray, ArrayNodeDataEnd(b)
	} else {
		GroupNodeDataStart(b)
		data = GroupNodeDataEnd(b)
	}
	NodeSnapshotStart(b)
	NodeSnapshotAddId(b, testID8(b, n))
	NodeSnapshotAddPath(b, path)
	NodeSnapshotAddUserData(b, userData)
	NodeSnapshotAddNodeDataType(b, typ)
	NodeSnapshotAddNodeData(b, data)
	return NodeSnapshotEnd(b)
}

func testItem(b *flatbuffers.Builder, n int) flatbuffers.UOffsetT {
	name := b.CreateString(fmt.Sprintf("key-%d", n))
	value := b.CreateByteVector([]byte{1, 2, 3})
	MetadataItemStart(b)
	MetadataItemAddName(b, name)
	MetadataItemAddValue(b, value)
	return MetadataItemEnd(b)
}

func testSnapshotOf(b *flatbuffers.Builder, nodes, items []flatbuffers.UOffsetT) []byte {
	nodesVec, itemsVec := testOffsets(b, nodes), testOffsets(b, items)
	message := b.CreateString("a commit")
	SnapshotStartManifestFilesVector(b, 0)
	files := b.EndVector(0)
	SnapshotStart(b)
	SnapshotAddId(b, testID12(b, 1))
	SnapshotAddNodes(b, nodesVec)
	SnapshotAddFlushedAt(b, 1700000000000000)
	SnapshotAddMessage(b, message)
	SnapshotAddMetadata(b, itemsVec)
	SnapshotAddManifestFiles(b, files)
	b.Finish(SnapshotEnd(b))
	return b.FinishedBytes()
}

// testSnapshot builds a snapshot of so many metadata items and of one node
// for each of nodes: a group for -1, otherwise an array of that many manifest
// refs.
func testSnapshot(items int, nodes ...int) []byte {
	b := flatbuffers.NewBuilder(1024)
	nodeOffs := make([]flatbuffers.UOffsetT, len(nodes))
	for i, refs := range nodes {
		var refOffs []flatbuffers.UOffsetT
		for j := 0; j < refs; j++ {
			refOffs = append(refOffs, testManifestRef(b, j))
		}
		nodeOffs[i] = testNode(b, i, refs >= 0, i%2 == 0, refOffs)
	}
	itemOffs := make([]flatbuffers.UOffsetT, items)
	for i := range itemOffs {
		itemOffs[i] = testItem(b, i)
	}
	return testSnapshotOf(b, nodeOffs, itemOffs)
}

// sharedSnapshot builds a snapshot whose n nodes are one array, whose m
// manifest refs are one manifest ref, and whose k metadata items are one
// item: 1 + 2n + n*m + k tables to visit, in 4(n+m+k) bytes and a few more.
func sharedSnapshot(n, m, k int) []byte {
	b := flatbuffers.NewBuilder(1024)
	same := func(off flatbuffers.UOffsetT, n int) []flatbuffers.UOffsetT {
		offs := make([]flatbuffers.UOffsetT, n)
		for i := range offs {
			offs[i] = off
		}
		return offs
	}
	node := testNode(b, 0, true, true, same(testManifestRef(b, 0), m))
	return testSnapshotOf(b, same(node, n), same(testItem(b, 0), k))
}

func testChunkRef(b *flatbuffers.Builder, kind rune, i, j int) flatbuffers.UOffsetT {
	b.StartVector(4, 2, 4)
	b.PrependUint32(uint32(j))
	b.PrependUint32(uint32(i))
	index := b.EndVector(2)
	var inline, location flatbuffers.UOffsetT
	switch kind {
	case 'i':
		inline = b.CreateByteVector([]byte{1, 2, 3})
	case 'v':
		location = b.CreateString("s3://bucket/key")
	}
	ChunkRefStart(b)
	ChunkRefAddIndex(b, index)
	switch kind {
	case 'i':
		ChunkRefAddInline(b, inline)
	case 'n':
		ChunkRefAddOffset(b, 8)
		ChunkRefAddLength(b, 16)
		ChunkRefAddChunkId(b, testID12(b, j))
	case 'v':
		ChunkRefAddOffset(b, 8)
		ChunkRefAddLength(b, 16)
		ChunkRefAddLocation(b, location)
	default:
		panic("no such kind of chunk ref")
	}
	return ChunkRefEnd(b)
}

func testArrayManifest(b *flatbuffers.Builder, n int, refs []flatbuffers.UOffsetT) flatbuffers.UOffsetT {
	refsVec := testOffsets(b, refs)
	ArrayManifestStart(b)
	ArrayManifestAddNodeId(b, testID8(b, n))
	ArrayManifestAddRefs(b, refsVec)
	return ArrayManifestEnd(b)
}

func testManifestOf(b *flatbuffers.Builder, arrays []flatbuffers.UOffsetT) []byte {
	arraysVec := testOffsets(b, arrays)
	ManifestStart(b)
	ManifestAddId(b, testID12(b, 1))
	ManifestAddArrays(b, arraysVec)
	b.Finish(ManifestEnd(b))
	return b.FinishedBytes()
}

// testManifest builds a manifest of one array for each of arrays, with a
// chunk ref for each letter: n for a native one, v for a virtual one, i for
// an inline one. Each kind has a vtable of its own.
func testManifest(arrays ...string) []byte {
	b := flatbuffers.NewBuilder(1024)
	arrayOffs := make([]flatbuffers.UOffsetT, len(arrays))
	for i, kinds := range arrays {
		var refs []flatbuffers.UOffsetT
		for j, kind := range kinds {
			refs = append(refs, testChunkRef(b, kind, i, j))
		}
		arrayOffs[i] = testArrayManifest(b, i, refs)
	}
	return testManifestOf(b, arrayOffs)
}

// sharedManifest builds a manifest whose n arrays are one array and whose m
// chunk refs are one chunk ref: 1 + n + n*m tables to visit.
func sharedManifest(n, m int) []byte {
	b := flatbuffers.NewBuilder(1024)
	refs := make([]flatbuffers.UOffsetT, m)
	ref := testChunkRef(b, 'n', 0, 0)
	for i := range refs {
		refs[i] = ref
	}
	arrays := make([]flatbuffers.UOffsetT, n)
	array := testArrayManifest(b, 0, refs)
	for i := range arrays {
		arrays[i] = array
	}
	return testManifestOf(b, arrays)
}

// A file of one of the two types that are walked: how the walk is run on it
// with a limit, and the same walk written with the generated accessors and
// MissingRequired, which visits the same tables in the same order.
type walked struct {
	name   string
	fast   func(buf []byte, limit int) string
	slow   func(buf []byte, limit int) string
	tables func(buf []byte) []instance
}

// instance is a table of a file that has required fields.
type instance struct {
	table string
	pos   int
}

var snapshots = walked{
	name: "snapshot",
	fast: func(buf []byte, limit int) string {
		return checkSnapshot(buf, int(GetRootAsSnapshot(buf, 0)._tab.Pos), limit)
	},
	slow: func(buf []byte, limit int) string {
		why := ""
		forSnapshot(buf, limit, func(_ string, _ int, missing string) bool {
			if missing != "" {
				why = MissingField + missing
			}
			return why == ""
		}, func() { why = TooManyTables })
		return why
	},
	tables: func(buf []byte) (out []instance) {
		forSnapshot(buf, 1<<30, func(table string, pos int, _ string) bool {
			out = append(out, instance{table, pos})
			return true
		}, func() { panic("too many tables") })
		return out
	},
}

var manifests = walked{
	name: "manifest",
	fast: func(buf []byte, limit int) string {
		return checkManifest(buf, int(GetRootAsManifest(buf, 0)._tab.Pos), limit)
	},
	slow: func(buf []byte, limit int) string {
		why := ""
		forManifest(buf, limit, func(_ string, _ int, missing string) bool {
			if missing != "" {
				why = MissingField + missing
			}
			return why == ""
		}, func() { why = TooManyTables })
		return why
	},
	tables: func(buf []byte) (out []instance) {
		forManifest(buf, 1<<30, func(table string, pos int, _ string) bool {
			out = append(out, instance{table, pos})
			return true
		}, func() { panic("too many tables") })
		return out
	},
}

// forSnapshot visits the tables of a snapshot that have required fields,
// through the generated accessors, until visit returns false. It counts the
// tables of a vector before it visits them, and calls over instead of
// visiting more than limit.
func forSnapshot(buf []byte, limit int, visit func(table string, pos int, missing string) bool, over func()) {
	take := func(n int) bool {
		if n < 0 || n > limit {
			over()
			return false
		}
		limit -= n
		return true
	}
	root := GetRootAsSnapshot(buf, 0)
	if !take(1) || !visit("Snapshot", int(root._tab.Pos), root.MissingRequired()) {
		return
	}
	n := root.NodesLength()
	if !take(n) {
		return
	}
	var ns NodeSnapshot
	var a ArrayNodeData
	var mr ManifestRef
	for i := 0; i < n; i++ {
		root.Nodes(&ns, i)
		if !visit("NodeSnapshot", int(ns._tab.Pos), ns.MissingRequired()) {
			return
		}
		if ns.NodeDataType() != NodeDataArray {
			continue
		}
		if !take(1) {
			return
		}
		var data flatbuffers.Table
		ns.NodeData(&data)
		a.Init(data.Bytes, data.Pos)
		if !visit("ArrayNodeData", int(a._tab.Pos), a.MissingRequired()) {
			return
		}
		m := a.ManifestsLength()
		if !take(m) {
			return
		}
		for j := 0; j < m; j++ {
			a.Manifests(&mr, j)
			if !visit("ManifestRef", int(mr._tab.Pos), mr.MissingRequired()) {
				return
			}
		}
	}
	n = root.MetadataLength()
	if !take(n) {
		return
	}
	var item MetadataItem
	for i := 0; i < n; i++ {
		root.Metadata(&item, i)
		if !visit("MetadataItem", int(item._tab.Pos), item.MissingRequired()) {
			return
		}
	}
}

// forManifest is forSnapshot for a manifest.
func forManifest(buf []byte, limit int, visit func(table string, pos int, missing string) bool, over func()) {
	take := func(n int) bool {
		if n < 0 || n > limit {
			over()
			return false
		}
		limit -= n
		return true
	}
	root := GetRootAsManifest(buf, 0)
	if !take(1) || !visit("Manifest", int(root._tab.Pos), root.MissingRequired()) {
		return
	}
	n := root.ArraysLength()
	if !take(n) {
		return
	}
	var am ArrayManifest
	var cr ChunkRef
	for i := 0; i < n; i++ {
		root.Arrays(&am, i)
		if !visit("ArrayManifest", int(am._tab.Pos), am.MissingRequired()) {
			return
		}
		m := am.RefsLength()
		if !take(m) {
			return
		}
		for j := 0; j < m; j++ {
			am.Refs(&cr, j)
			if !visit("ChunkRef", int(cr._tab.Pos), cr.MissingRequired()) {
				return
			}
		}
	}
}

// run returns what a walk answers, or that it panicked: as the accessors do,
// on an offset that points outside the buffer.
func run(walk func([]byte, int) string, buf []byte, limit int) (why string, panicked bool) {
	defer func() {
		if recover() != nil {
			why, panicked = "", true
		}
	}()
	return walk(buf, limit), false
}

// agree checks the walk against the one written with the accessors, and
// returns what it answered.
//
// When the walk answers, the other must have the same answer: they read the
// same bytes. When the walk panics, the other must too if exact is set. It is
// not set for a buffer whose offsets may be anything: the accessors compute
// positions in 32 bits, and one that wraps around may be back in the buffer,
// where the walk, which computes them in an int, is out of it.
func agree(t *testing.T, f walked, what string, buf []byte, limit int, exact bool) (why string, panicked bool) {
	t.Helper()
	why, panicked = run(f.fast, buf, limit)
	slow, slowPanicked := run(f.slow, buf, limit)
	switch {
	case !panicked && (slowPanicked || slow != why):
		t.Errorf("%s, %s: the walk answers %q, the accessors %q (panicked: %v)", f.name, what, why, slow, slowPanicked)
	case panicked && !slowPanicked && exact:
		t.Errorf("%s, %s: the walk panics, the accessors answer %q", f.name, what, slow)
	}
	return why, panicked
}

func vtableAt(buf []byte, pos int) int {
	return pos - int(int32(binary.LittleEndian.Uint32(buf[pos:])))
}

// ownVtable returns a copy of buf in which the table at pos has a vtable of
// its own, a copy at the end of the buffer of the one it had, and where that
// copy is.
func ownVtable(buf []byte, pos int) (out []byte, vt int) {
	out = slices.Clone(buf)
	for len(out)%4 != 0 {
		out = append(out, 0)
	}
	old := vtableAt(out, pos)
	vt = len(out)
	out = append(out, out[old:old+int(binary.LittleEndian.Uint16(out[old:]))]...)
	binary.LittleEndian.PutUint32(out[pos:], uint32(int32(pos)-int32(vt)))
	return out, vt
}

// samples are files that hold every table the walk visits, in several places
// and with more than one vtable for a kind of table.
func samples() map[*walked][][]byte {
	many := make([]int, 300)
	for i := range many {
		many[i] = i%5 - 1 // a group, then arrays of 0 to 3 manifest refs
	}
	kinds := make([]string, 40)
	for i := range kinds {
		kinds[i] = strings.Repeat("nvi", i%7)[:i%19%(3*(i%7)+1)]
	}
	return map[*walked][][]byte{
		&snapshots: {
			testSnapshot(3, -1, 0, 2, -1, 3, 1),
			testSnapshot(0),
			testSnapshot(1, -1),
			testSnapshot(0, 4),
			testSnapshot(2, 0, 0),
			testSnapshot(7, many...),
			sharedSnapshot(3, 4, 2),
		},
		&manifests: {
			testManifest("nnn", "", "ivnv", "nn"),
			testManifest(),
			testManifest(""),
			testManifest("v"),
			testManifest(kinds...),
			sharedManifest(3, 4),
		},
	}
}

// Every table of a file is checked for each of its required fields: a file
// is refused for the field that any one table lacks, wherever the table is,
// and read when a table has a vtable of its own that lacks nothing.
func TestCheckRequired(t *testing.T) {
	for f, bufs := range samples() {
		seen, refusals := map[string]bool{}, 0
		for i, buf := range bufs {
			what := fmt.Sprintf("sample %d", i)
			if why, _ := agree(t, *f, what, buf, 1<<30, true); why != "" {
				t.Errorf("%s, %s: %s", f.name, what, why)
			}
			for _, in := range f.tables(buf) {
				seen[in.table] = true
				what := fmt.Sprintf("sample %d, the %s at %d", i, in.table, in.pos)
				moved, vt := ownVtable(buf, in.pos)
				if why, _ := agree(t, *f, what+" with a vtable of its own", moved, 1<<30, true); why != "" {
					t.Errorf("%s, %s with a vtable of its own: %s", f.name, what, why)
				}
				if len(Required[in.table]) == 0 {
					t.Fatalf("%s has no required field", in.table)
				}
				for _, field := range Required[in.table] {
					without := slices.Clone(moved)
					binary.LittleEndian.PutUint16(without[vt+int(field.Slot):], 0)
					if why, _ := agree(t, *f, what+" without "+field.Name, without, 1<<30, true); why != MissingField+field.Name {
						t.Errorf("%s, %s without %s: %q", f.name, what, field.Name, why)
					}
					refusals++
					// A vtable that ends before the field lacks it too.
					short := slices.Clone(moved)
					binary.LittleEndian.PutUint16(short[vt:], uint16(field.Slot))
					if why, _ := agree(t, *f, what+" with a vtable that ends before "+field.Name, short, 1<<30, true); why != MissingField+field.Name {
						t.Errorf("%s, %s with a vtable that ends before %s: %q", f.name, what, field.Name, why)
					}
					refusals++
				}
			}
		}
		// The tables the samples hold are those the schema reaches.
		want := reachable(t, map[string]string{"snapshot": "Snapshot", "manifest": "Manifest"}[f.name])
		var got []string
		for table := range seen {
			got = append(got, table)
		}
		sort.Strings(got)
		if !slices.Equal(got, want) {
			t.Errorf("%s: the samples hold %v, the schema reaches %v", f.name, got, want)
		}
		t.Logf("%s: %d refusals, of %v", f.name, refusals, got)
	}
}

// reachable lists the tables with required fields that the schemas reach
// from a root table: through a field that is a table, a vector of tables, or
// a union of tables.
func reachable(t *testing.T, root string) []string {
	t.Helper()
	src := schemaSource(t)
	unions := map[string][]string{}
	for _, m := range regexp.MustCompile(`\bunion\s+(\w+)\s*\{([^}]*)\}`).FindAllStringSubmatch(src, -1) {
		for _, member := range strings.Split(m[2], ",") {
			// A member is a table, or a name for one: "Array: ArrayNodeData".
			if _, table, named := strings.Cut(member, ":"); named {
				member = table
			}
			if member = strings.TrimSpace(member); member != "" {
				unions[m[1]] = append(unions[m[1]], member)
			}
		}
	}
	fields := map[string][]string{}
	for _, m := range regexp.MustCompile(`\btable\s+(\w+)\s*\{([^}]*)\}`).FindAllStringSubmatch(src, -1) {
		fields[m[1]] = []string{}
		for _, f := range regexp.MustCompile(`\w+\s*:\s*\[?\s*(\w+)`).FindAllStringSubmatch(m[2], -1) {
			fields[m[1]] = append(fields[m[1]], f[1])
		}
	}
	if fields[root] == nil || len(unions) != 2 {
		t.Fatalf("read %d tables and %d unions from the schemas, and no table %s", len(fields), len(unions), root)
	}
	seen := map[string]bool{}
	var visit func(typ string)
	visit = func(typ string) {
		if seen[typ] {
			return
		}
		seen[typ] = true
		for _, member := range unions[typ] {
			visit(member)
		}
		for _, field := range fields[typ] {
			visit(field)
		}
	}
	visit(root)
	var out []string
	for typ := range seen {
		if Required[typ] != nil {
			out = append(out, typ)
		}
	}
	sort.Strings(out)
	return out
}

// The walk knows a table to lack nothing from where its vtable is. It must
// not when the vtable is another kind's, or has changed: every table is given
// the vtable of every other, and every vtable is cut short and has each of
// its fields removed where it is, for all the tables that share it.
func TestCheckRequiredVtables(t *testing.T) {
	for f, bufs := range samples() {
		answers := map[string]int{}
		count := func(why string, panicked bool) {
			switch {
			case panicked:
				answers["panics"]++
			case why == "":
				answers["reads"]++
			default:
				answers["refusals"]++
			}
		}
		for i, buf := range bufs[:5] {
			tables := f.tables(buf)
			vtables := map[int]bool{}
			for _, in := range tables {
				vtables[vtableAt(buf, in.pos)] = true
			}
			for _, in := range tables {
				for vt := range vtables {
					out := slices.Clone(buf)
					binary.LittleEndian.PutUint32(out[in.pos:], uint32(int32(in.pos)-int32(vt)))
					what := fmt.Sprintf("sample %d, the %s at %d with the vtable at %d", i, in.table, in.pos, vt)
					count(agree(t, *f, what, out, 1<<30, false))
				}
			}
			for vt := range vtables {
				size := int(binary.LittleEndian.Uint16(buf[vt:]))
				for slot := 4; slot < size; slot += 2 {
					out := slices.Clone(buf)
					binary.LittleEndian.PutUint16(out[vt+slot:], 0)
					count(agree(t, *f, fmt.Sprintf("sample %d, the vtable at %d without slot %d", i, vt, slot), out, 1<<30, true))
					out = slices.Clone(buf)
					binary.LittleEndian.PutUint16(out[vt:], uint16(slot))
					count(agree(t, *f, fmt.Sprintf("sample %d, the vtable at %d cut at %d", i, vt, slot), out, 1<<30, true))
				}
			}
		}
		if answers["reads"] < 20 || answers["refusals"] < 100 {
			t.Errorf("%s: %v", f.name, answers)
		}
		t.Logf("%s: %v", f.name, answers)
	}
}

// A vtable that one kind of table was found whole with says nothing of
// another kind: an array manifest that has the vtable of a chunk ref checked
// before it lacks its refs.
func TestCheckRequiredVtableOfAnotherKind(t *testing.T) {
	buf := testManifest("n", "n")
	tables := manifests.tables(buf)
	if len(tables) != 5 || tables[2].table != "ChunkRef" || tables[3].table != "ArrayManifest" {
		t.Fatalf("the tables are %v", tables)
	}
	ref, array := tables[2].pos, tables[3].pos
	binary.LittleEndian.PutUint32(buf[array:], uint32(int32(array)-int32(vtableAt(buf, ref))))
	if why, _ := agree(t, manifests, "an array with the vtable of a chunk ref", buf, 1<<30, true); why != MissingField+"ArrayManifest.refs" {
		t.Errorf("an array with the vtable of a chunk ref: %q", why)
	}
}

// The node data of a type other than an array is not looked into: a group's
// has no required field, and upstream's verifier accepts a type it does not
// know without reading the data.
func TestCheckRequiredNodeDataOfAnotherType(t *testing.T) {
	buf := testSnapshot(0, 2)
	tables := snapshots.tables(buf)
	if len(tables) != 5 || tables[1].table != "NodeSnapshot" || tables[2].table != "ArrayNodeData" {
		t.Fatalf("the tables are %v", tables)
	}
	node, data := tables[1].pos, tables[2].pos
	var ns NodeSnapshot
	ns.Init(buf, flatbuffers.UOffsetT(node))
	typeAt := node + int(ns._tab.Offset(flatbuffers.VOffsetT(slotNodeDataType)))
	if NodeData(buf[typeAt]) != NodeDataArray {
		t.Fatalf("the node's type is %d", buf[typeAt])
	}
	buf, vt := ownVtable(buf, data)
	binary.LittleEndian.PutUint16(buf[vt+slotArrayManifests:], 0)
	for typ, want := range map[NodeData]string{
		NodeDataArray: MissingField + "ArrayNodeData.manifests",
		NodeDataGroup: "",
		NodeDataNONE:  "",
		3:             "",
		255:           "",
	} {
		buf[typeAt] = byte(typ)
		if why, _ := agree(t, snapshots, fmt.Sprintf("node data of type %d", typ), buf, 1<<30, true); why != want {
			t.Errorf("node data of type %d: %q, want %q", typ, why, want)
		}
	}
}

// The walk visits as many tables as the limit allows and no more: a file of
// n tables is walked with a limit of n, and given up with one of n-1.
func TestCheckRequiredLimit(t *testing.T) {
	for f, bufs := range samples() {
		for i, buf := range bufs {
			n := len(f.tables(buf))
			for limit := -1; limit <= n+2; limit++ {
				want := ""
				if limit < n {
					want = TooManyTables
				}
				if why, _ := agree(t, *f, fmt.Sprintf("sample %d with a limit of %d", i, limit), buf, limit, true); why != want {
					t.Errorf("%s, sample %d of %d tables with a limit of %d: %q", f.name, i, n, limit, why)
				}
			}
		}
	}
	// Shared tables count once for each offset that points at them.
	for _, c := range [][3]int{{0, 0, 0}, {1, 1, 1}, {7, 0, 3}, {40, 30, 20}, {1, 500, 0}, {500, 1, 0}} {
		n, m, k := c[0], c[1], c[2]
		buf, tables := sharedSnapshot(n, m, k), 1+2*n+n*m+k
		if got := len(snapshots.tables(buf)); got != tables {
			t.Fatalf("a snapshot of %d nodes that share %d refs, and %d items: %d tables, want %d", n, m, k, got, tables)
		}
		for limit, want := range map[int]string{tables: "", tables - 1: TooManyTables} {
			if why, _ := agree(t, snapshots, "shared tables", buf, limit, true); why != want {
				t.Errorf("a snapshot of %d tables, most of them shared, with a limit of %d: %q", tables, limit, why)
			}
		}
		buf, tables = sharedManifest(n, m), 1+n+n*m
		for limit, want := range map[int]string{tables: "", tables - 1: TooManyTables} {
			if why, _ := agree(t, manifests, "shared tables", buf, limit, true); why != want {
				t.Errorf("a manifest of %d tables, most of them shared, with a limit of %d: %q", tables, limit, why)
			}
		}
	}
}

// The limits are those of upstream's verifier, and CheckRequired has them.
// A vector's tables are counted before any is visited, so a vector made to
// claim more elements than the limit leaves is given up without being read;
// one that claims exactly as many is read, past the end of the buffer.
func TestCheckRequiredLimitsAreUpstreams(t *testing.T) {
	if MaxSnapshotTables != 50_000_000 || MaxManifestTables != 500_000_000 {
		t.Fatalf("the limits are %d and %d", MaxSnapshotTables, MaxManifestTables)
	}
	claim := func(buf []byte, table flatbuffers.Table, slot, n int) []byte {
		out := slices.Clone(buf)
		at := int(table.Pos) + int(table.Offset(flatbuffers.VOffsetT(slot)))
		binary.LittleEndian.PutUint32(out[at+int(binary.LittleEndian.Uint32(out[at:])):], uint32(n))
		return out
	}
	// A snapshot without nodes: the root and its metadata items.
	snapshot := testSnapshot(1)
	sroot := GetRootAsSnapshot(snapshot, 0)
	// A manifest of one array: the root, the array and its chunk refs.
	manifest := testManifest("n")
	var am ArrayManifest
	GetRootAsManifest(manifest, 0).Arrays(&am, 0)
	for _, c := range []struct {
		what string
		buf  []byte
		walk func([]byte) string
		over bool
	}{
		{"a snapshot of 50,000,000 tables", claim(snapshot, sroot._tab, slotSnapshotMetadata, MaxSnapshotTables-1),
			func(buf []byte) string { return GetRootAsSnapshot(buf, 0).CheckRequired() }, false},
		{"a snapshot of 50,000,001 tables", claim(snapshot, sroot._tab, slotSnapshotMetadata, MaxSnapshotTables),
			func(buf []byte) string { return GetRootAsSnapshot(buf, 0).CheckRequired() }, true},
		{"a manifest of 500,000,000 tables", claim(manifest, am._tab, slotArrayManifestRefs, MaxManifestTables-2),
			func(buf []byte) string { return GetRootAsManifest(buf, 0).CheckRequired() }, false},
		{"a manifest of 500,000,001 tables", claim(manifest, am._tab, slotArrayManifestRefs, MaxManifestTables-1),
			func(buf []byte) string { return GetRootAsManifest(buf, 0).CheckRequired() }, true},
	} {
		why, panicked := run(func(buf []byte, _ int) string { return c.walk(buf) }, c.buf, 0)
		if c.over && (panicked || why != TooManyTables) {
			t.Errorf("%s: %q (panicked: %v), want %q", c.what, why, panicked, TooManyTables)
		}
		if !c.over && why == TooManyTables {
			t.Errorf("%s: %q", c.what, why)
		}
	}
}

// A snapshot whose tables are shared is walked up to the limit, whatever its
// size: 50,000,000 visits here, in a file of 80 kB, and given up at one more.
func TestCheckRequiredOfSharedTables(t *testing.T) {
	const n, m = 5000, 9997
	for k, want := range map[int]string{
		MaxSnapshotTables - (1 + 2*n + n*m):     "",
		MaxSnapshotTables - (1 + 2*n + n*m) + 1: TooManyTables,
	} {
		buf := sharedSnapshot(n, m, k)
		if why := GetRootAsSnapshot(buf, 0).CheckRequired(); why != want {
			t.Errorf("a snapshot of %d bytes and %d tables: %q, want %q", len(buf), 1+2*n+n*m+k, why, want)
		}
	}
}

// Whatever the bytes of a file, the walk answers as the accessors do or
// panics, as they do, on an offset that points outside the buffer.
func TestCheckRequiredOfAnyBytes(t *testing.T) {
	rng := rand.New(rand.NewSource(1))
	for f, bufs := range samples() {
		answers := map[string]int{}
		for i, buf := range bufs {
			if len(buf) > 4096 {
				continue
			}
			tables := len(f.tables(buf))
			for round := 0; round < 20000; round++ {
				out := slices.Clone(buf)
				what := ""
				for changes := 1 + rng.Intn(3); changes > 0; changes-- {
					switch at := rng.Intn(len(out)); rng.Intn(4) {
					case 0: // any byte
						out[at] = byte(rng.Intn(256))
						what += fmt.Sprintf(" byte %d = %d", at, out[at])
					case 1: // a small 16-bit value, as a vtable holds
						at &^= 1
						binary.LittleEndian.PutUint16(out[at:], uint16(2*rng.Intn(16)))
						what += fmt.Sprintf(" u16 %d = %d", at, binary.LittleEndian.Uint16(out[at:]))
					case 2: // an offset moved by a few bytes
						if at &^= 3; at+4 <= len(out) {
							v := binary.LittleEndian.Uint32(out[at:]) + uint32(4*(rng.Intn(33)-16))
							binary.LittleEndian.PutUint32(out[at:], v)
							what += fmt.Sprintf(" u32 %d = %d", at, v)
						}
					case 3: // an offset to anywhere in the buffer
						if at &^= 3; at+4 <= len(out) {
							v := uint32(rng.Intn(len(out)) - at)
							binary.LittleEndian.PutUint32(out[at:], v)
							what += fmt.Sprintf(" u32 %d = %d", at, int32(v))
						}
					}
				}
				// A limit that the file fits in, and one that it may not.
				limit := tables + rng.Intn(3)*tables - rng.Intn(2)
				why, panicked := agree(t, *f, fmt.Sprintf("sample %d,%s, with a limit of %d", i, what, limit), out, limit, false)
				switch {
				case panicked:
					answers["panics"]++
				case why == "":
					answers["reads"]++
				case why == TooManyTables:
					answers["given up"]++
				default:
					answers["refusals"]++
				}
			}
		}
		for _, answer := range []string{"panics", "reads", "given up", "refusals"} {
			if answers[answer] < 500 {
				t.Errorf("%s: %v", f.name, answers)
				break
			}
		}
		t.Logf("%s: %v", f.name, answers)
	}
}

// BenchmarkCheckRequired walks a manifest of 100,000 chunk refs and a
// snapshot of 10,000 nodes, three in four of them arrays.
func BenchmarkCheckRequired(b *testing.B) {
	nodes := make([]int, 10000)
	for i := range nodes {
		nodes[i] = i%4 - 1
	}
	for _, c := range []struct {
		name string
		f    walked
		buf  []byte
	}{
		{"manifest", manifests, testManifest(strings.Repeat("nnnnnnnnvi", 10000))},
		{"snapshot", snapshots, testSnapshot(3, nodes...)},
	} {
		tables := len(c.f.tables(c.buf))
		for name, walk := range map[string]func([]byte, int) string{"walk": c.f.fast, "accessors": c.f.slow} {
			b.Run(c.name+"/"+name, func(b *testing.B) {
				b.ReportAllocs()
				for i := 0; i < b.N; i++ {
					if why := walk(c.buf, tables); why != "" {
						b.Fatal(why)
					}
				}
				b.ReportMetric(float64(b.Elapsed().Nanoseconds())/float64(b.N)/float64(tables), "ns/table")
			})
		}
	}
}

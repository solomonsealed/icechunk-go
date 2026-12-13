package fbs

import (
	"encoding/binary"
	"math"
)

// The required fields of a whole file.
//
// MissingRequired answers for one table. CheckRequired, on the root of a
// snapshot and of a manifest, answers for every table of the file that has
// required fields, as upstream's verifier does when it loads one: it returns
// "" for a file that lacks none, and otherwise what the file is refused for.
//
// It runs once for each file that is loaded, over what may be millions of
// tables, and so reads the vtables where they are instead of going through
// the generated accessors. Like the accessors, it panics on an offset that
// points outside the buffer.
//
// The repo info file and the transaction logs are read whole when they are
// parsed, and are checked table by table there.

// MaxSnapshotTables and MaxManifestTables are how many tables CheckRequired
// visits before it gives a file up. They are the max_tables upstream sets for
// its verifier (ROOT_OPTIONS in icechunk-format's snapshot.rs and
// manifest.rs).
//
// Two offsets of a flatbuffer may point at one vector, so the size of a file
// does not bound the tables that a walk of it visits: ten thousand nodes that
// share one vector of ten thousand manifest refs are a hundred million visits
// in 80 kB. Upstream's verifier counts every table it visits. This walk counts
// those that have required fields, which are fewer, and so gives up on no
// file that upstream reads.
const (
	MaxSnapshotTables = 50_000_000
	MaxManifestTables = 500_000_000
)

// What CheckRequired refuses a file for: MissingField followed by the name of
// a field, as MissingRequired names it, or TooManyTables.
const (
	MissingField  = "missing required field "
	TooManyTables = "too many tables"
)

// CheckRequired returns "" for a snapshot in which no table lacks a required
// field: the root, the commit's metadata items, the nodes, and the array data
// and manifest refs of those that are arrays. The node data of a type this
// schema does not know is not looked into, as upstream does not.
func (rcv *Snapshot) CheckRequired() string {
	return checkSnapshot(rcv._tab.Bytes, int(rcv._tab.Pos), MaxSnapshotTables)
}

// CheckRequired returns "" for a manifest in which no table lacks a required
// field: the root, the array manifests and their chunk refs.
func (rcv *Manifest) CheckRequired() string {
	return checkManifest(rcv._tab.Bytes, int(rcv._tab.Pos), MaxManifestTables)
}

// The fields the walk follows to the tables below a table. They are required,
// so that a table found to lack none has them.
var (
	slotSnapshotNodes     = slotOf(requiredSnapshot, "Snapshot.nodes")
	slotSnapshotMetadata  = slotOf(requiredSnapshot, "Snapshot.metadata")
	slotNodeDataType      = slotOf(requiredNodeSnapshot, "NodeSnapshot.node_data_type")
	slotNodeData          = slotOf(requiredNodeSnapshot, "NodeSnapshot.node_data")
	slotArrayManifests    = slotOf(requiredArrayNodeData, "ArrayNodeData.manifests")
	slotManifestArrays    = slotOf(requiredManifest, "Manifest.arrays")
	slotArrayManifestRefs = slotOf(requiredArrayManifest, "ArrayManifest.refs")
)

func slotOf(fields []RequiredField, name string) int {
	for _, f := range fields {
		if f.Name == name {
			return int(f.Slot)
		}
	}
	panic("fbs: " + name + " is not a required field")
}

func checkSnapshot(buf []byte, pos, limit int) string {
	w := walk{buf: buf, left: limit}
	root, item := kindOf(requiredSnapshot), kindOf(requiredMetadataItem)
	node, array, ref := kindOf(requiredNodeSnapshot), kindOf(requiredArrayNodeData), kindOf(requiredManifestRef)

	if !w.take(1) {
		return TooManyTables
	}
	vt, name := root.table(buf, pos)
	if name != "" {
		return MissingField + name
	}
	nodes, n := w.vector(w.field(pos, vt, slotSnapshotNodes))
	if !w.take(n) {
		return TooManyTables
	}
	for at, end := nodes, nodes+4*n; at < end; at += 4 {
		p := w.indirect(at)
		nvt, name := node.table(buf, p)
		if name != "" {
			return MissingField + name
		}
		if NodeData(buf[w.field(p, nvt, slotNodeDataType)]) != NodeDataArray {
			continue
		}
		if !w.take(1) {
			return TooManyTables
		}
		a := w.indirect(w.field(p, nvt, slotNodeData))
		avt, name := array.table(buf, a)
		if name != "" {
			return MissingField + name
		}
		refs, m := w.vector(w.field(a, avt, slotArrayManifests))
		if !w.take(m) {
			return TooManyTables
		}
		if name := ref.tables(buf, refs, m); name != "" {
			return MissingField + name
		}
	}
	items, n := w.vector(w.field(pos, vt, slotSnapshotMetadata))
	if !w.take(n) {
		return TooManyTables
	}
	if name := item.tables(buf, items, n); name != "" {
		return MissingField + name
	}
	return ""
}

func checkManifest(buf []byte, pos, limit int) string {
	w := walk{buf: buf, left: limit}
	root, array, ref := kindOf(requiredManifest), kindOf(requiredArrayManifest), kindOf(requiredChunkRef)

	if !w.take(1) {
		return TooManyTables
	}
	vt, name := root.table(buf, pos)
	if name != "" {
		return MissingField + name
	}
	arrays, n := w.vector(w.field(pos, vt, slotManifestArrays))
	if !w.take(n) {
		return TooManyTables
	}
	for at, end := arrays, arrays+4*n; at < end; at += 4 {
		a := w.indirect(at)
		avt, name := array.table(buf, a)
		if name != "" {
			return MissingField + name
		}
		refs, m := w.vector(w.field(a, avt, slotArrayManifestRefs))
		if !w.take(m) {
			return TooManyTables
		}
		if name := ref.tables(buf, refs, m); name != "" {
			return MissingField + name
		}
	}
	return ""
}

// walk is a walk of a file: its buffer, and the tables it may still visit.
type walk struct {
	buf  []byte
	left int
}

// take counts n more tables, and reports whether the walk may visit them. A
// vector's tables are counted before the first of them is visited, so that
// 4*n, the size of the n offsets, is at most four times the limit.
func (w *walk) take(n int) bool {
	if n < 0 || n > w.left {
		return false
	}
	w.left -= n
	return true
}

// field returns where a field is in the table at pos, whose vtable, at vt,
// has it.
func (w *walk) field(pos, vt, slot int) int {
	return pos + int(binary.LittleEndian.Uint16(w.buf[vt+slot:]))
}

// indirect returns where the offset at at points.
func (w *walk) indirect(at int) int {
	return at + int(binary.LittleEndian.Uint32(w.buf[at:]))
}

// vector returns where the first element is of the vector that the offset at
// at points to, and how many it has.
func (w *walk) vector(at int) (first, n int) {
	v := w.indirect(at)
	return v + 4, int(binary.LittleEndian.Uint32(w.buf[v:]))
}

// kind is a type of table: the fields it requires, and the vtable last found
// to have them all. The tables that a builder writes with the same fields
// share one vtable, so that most tables of a file are known to lack nothing
// from where their vtable is, whatever the number of fields.
type kind struct {
	fields []RequiredField
	whole  int
}

// noVtable is the whole of a kind none of whose tables has been checked: no
// table's vtable is there. A table is in the buffer and its vtable within
// 2 GiB of it.
const noVtable = math.MinInt

func kindOf(fields []RequiredField) kind { return kind{fields: fields, whole: noVtable} }

// table checks the table at pos. It returns where its vtable is, and the
// first required field it lacks.
func (k *kind) table(buf []byte, pos int) (vt int, name string) {
	vt = pos - int(int32(binary.LittleEndian.Uint32(buf[pos:])))
	if vt != k.whole {
		name = k.missing(buf, vt)
	}
	return vt, name
}

// tables checks the n tables whose offsets start at first.
func (k *kind) tables(buf []byte, first, n int) string {
	for at, end := first, first+4*n; at < end; at += 4 {
		pos := at + int(binary.LittleEndian.Uint32(buf[at:]))
		if vt := pos - int(int32(binary.LittleEndian.Uint32(buf[pos:]))); vt != k.whole {
			if name := k.missing(buf, vt); name != "" {
				return name
			}
		}
	}
	return ""
}

// missing is the function missing for the vtable at vt, which it remembers
// when it lacks nothing.
func (k *kind) missing(buf []byte, vt int) string {
	size := int(binary.LittleEndian.Uint16(buf[vt:]))
	for i := range k.fields {
		if slot := int(k.fields[i].Slot); slot >= size || binary.LittleEndian.Uint16(buf[vt+slot:]) == 0 {
			return k.fields[i].Name
		}
	}
	k.whole = vt
	return ""
}

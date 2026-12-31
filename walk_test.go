package icechunk

import (
	"encoding/binary"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"testing"
	"time"

	flatbuffers "github.com/google/flatbuffers/go"

	"github.com/solomonsealed/icechunk-go/internal/fbs"
	"github.com/solomonsealed/icechunk-go/internal/format"
)

// tableAt is a table of a file that has required fields.
type tableAt struct {
	table string
	pos   flatbuffers.UOffsetT
}

// snapshotTables lists the tables of a snapshot that have required fields.
func snapshotTables(buf []byte) []tableAt {
	root := fbs.GetRootAsSnapshot(buf, 0)
	out := []tableAt{{"Snapshot", root.Table().Pos}}
	var ns fbs.NodeSnapshot
	var a fbs.ArrayNodeData
	var mr fbs.ManifestRef
	for i := 0; i < root.NodesLength(); i++ {
		root.Nodes(&ns, i)
		out = append(out, tableAt{"NodeSnapshot", ns.Table().Pos})
		var data flatbuffers.Table
		if ns.NodeDataType() != fbs.NodeDataArray || !ns.NodeData(&data) {
			continue
		}
		out = append(out, tableAt{"ArrayNodeData", data.Pos})
		a.Init(data.Bytes, data.Pos)
		for j := 0; j < a.ManifestsLength(); j++ {
			a.Manifests(&mr, j)
			out = append(out, tableAt{"ManifestRef", mr.Table().Pos})
		}
	}
	var item fbs.MetadataItem
	for i := 0; i < root.MetadataLength(); i++ {
		root.Metadata(&item, i)
		out = append(out, tableAt{"MetadataItem", item.Table().Pos})
	}
	return out
}

// manifestTables lists the tables of a manifest: all have required fields.
func manifestTables(buf []byte) []tableAt {
	root := fbs.GetRootAsManifest(buf, 0)
	out := []tableAt{{"Manifest", root.Table().Pos}}
	var am fbs.ArrayManifest
	var cr fbs.ChunkRef
	for i := 0; i < root.ArraysLength(); i++ {
		root.Arrays(&am, i)
		out = append(out, tableAt{"ArrayManifest", am.Table().Pos})
		for j := 0; j < am.RefsLength(); j++ {
			am.Refs(&cr, j)
			out = append(out, tableAt{"ChunkRef", cr.Table().Pos})
		}
	}
	return out
}

// stored returns a metadata file whose payload is stored as it is, without
// compression.
func stored(t *testing.T, kind format.FileType, spec uint8, payload []byte) []byte {
	t.Helper()
	raw, err := format.Encode(kind, spec, nil)
	if err != nil {
		t.Fatal(err)
	}
	raw = append(raw[:format.HeaderLen:format.HeaderLen], payload...)
	raw[format.HeaderLen-1] = format.CompressionNone
	return raw
}

// A walked file: its type, how it is parsed and how its tables are listed.
type walkedFile struct {
	kind   format.FileType
	parse  func(raw []byte) error
	tables func(buf []byte) []tableAt
}

var (
	walkedSnapshot = walkedFile{
		kind:   format.FileTypeSnapshot,
		parse:  func(raw []byte) error { _, err := parseSnapshot(raw, 0); return err },
		tables: snapshotTables,
	}
	walkedManifest = walkedFile{
		kind:   format.FileTypeManifest,
		parse:  func(raw []byte) error { _, err := parseManifest(raw, 0); return err },
		tables: manifestTables,
	}
)

// bigSnapshot is a snapshot of n nodes from this writer: groups, and arrays
// of up to three manifests, with or without dimension names.
func bigSnapshot(t *testing.T, n int) []byte {
	t.Helper()
	value, err := format.EncodeFlexBuffer("v")
	if err != nil {
		t.Fatal(err)
	}
	spec := &snapshotSpec{
		id:        SnapshotID{1},
		flushedAt: uint64(time.Now().UnixMicro()),
		message:   "big",
		metadata:  []rawMetadataItem{{"a", value}, {"b", value}, {"c", value}},
	}
	for i := 0; i < n; i++ {
		node := &Node{ID: NodeID{byte(i), byte(i >> 8)}, Path: fmt.Sprintf("/n%06d", i), Type: GroupNode, ZarrMetadata: []byte(`{"zarr_format":3}`)}
		if i%4 != 0 {
			node.Type = ArrayNode
			node.Array = &ArrayInfo{Shape: []DimensionShape{{ArrayLength: 10, NumChunks: 2}}}
			if i%3 == 0 {
				node.Array.DimensionNames = []string{"x"}
			}
			for j := 0; j < i%4; j++ {
				node.Array.Manifests = append(node.Array.Manifests, ManifestRef{ID: ManifestID{byte(j)}, Extents: []ChunkRange{{0, 2}}})
			}
		}
		spec.nodes = append(spec.nodes, node)
	}
	raw, err := encodeSnapshot(spec)
	if err != nil {
		t.Fatal(err)
	}
	return raw
}

// bigManifest is a manifest of n chunk refs from this writer: native, virtual
// and inline ones, each kind with a vtable of its own.
func bigManifest(t *testing.T, n int) []byte {
	t.Helper()
	entries := make([]chunkEntry, n)
	for i := range entries {
		ref := &ChunkRef{Kind: NativeChunk, ID: ChunkID{byte(i), byte(i >> 8)}, Offset: 1, Length: 2}
		switch i % 5 {
		case 1:
			ref = &ChunkRef{Kind: VirtualChunk, Location: "s3://bucket/key", Offset: 1, Length: 2, ETag: "etag"}
		case 3:
			ref = &ChunkRef{Kind: InlineChunk, Inline: []byte{1, 2, 3}}
		}
		entries[i] = chunkEntry{coords: []uint32{uint32(i)}, ref: ref}
	}
	raw, _, err := (&newManifest{edits: entries}).encode(ManifestID{1}, NodeID{1})
	if err != nil {
		t.Fatal(err)
	}
	return raw
}

// A snapshot or a manifest is refused when it is parsed for a table that
// lacks a required field, wherever the table is: in every snapshot and
// manifest of the fixture repositories, which upstream wrote in spec
// versions 1 and 2, and in files of thousands of tables from this writer.
// Up to 24 tables of each type are tried in each file, the first and the
// last among them.
func TestRequiredFieldsAnywhere(t *testing.T) {
	type file struct {
		name string
		walkedFile
		raw []byte
	}
	var files []file
	for _, pattern := range []string{"testdata/upstream/*/", "testdata/generated/*/"} {
		for dir, kind := range map[string]walkedFile{"snapshots": walkedSnapshot, "manifests": walkedManifest} {
			names, err := filepath.Glob(pattern + dir + "/*")
			if err != nil {
				t.Fatal(err)
			}
			for _, name := range names {
				raw, err := os.ReadFile(name)
				if err != nil {
					t.Fatal(err)
				}
				files = append(files, file{name, kind, raw})
			}
		}
	}
	if len(files) < 400 {
		t.Fatalf("found %d snapshots and manifests in the fixtures", len(files))
	}
	fixtures := len(files)
	files = append(files,
		file{"a snapshot of 3000 nodes", walkedSnapshot, bigSnapshot(t, 3000)},
		file{"a manifest of 20000 chunk refs", walkedManifest, bigManifest(t, 20000)},
	)

	inFixtures, refusals := map[string]int{}, 0
	for i, f := range files {
		if err := f.parse(f.raw); err != nil {
			t.Errorf("%s: %v", f.name, err)
			continue
		}
		h, buf, err := format.Decode(f.raw, f.kind, 0)
		if err != nil {
			t.Fatal(err)
		}
		if err := f.parse(stored(t, f.kind, h.SpecVersion, buf)); err != nil {
			t.Errorf("%s, stored without compression: %v", f.name, err)
			continue
		}
		byTable := map[string][]tableAt{}
		for _, at := range f.tables(buf) {
			byTable[at.table] = append(byTable[at.table], at)
		}
		for table, all := range byTable {
			if i < fixtures {
				inFixtures[table] += len(all)
			}
			const most = 24
			tried := all
			if len(all) > most {
				tried = nil
				for k := 0; k < most; k++ {
					tried = append(tried, all[k*(len(all)-1)/(most-1)])
				}
			}
			for _, at := range tried {
				for _, field := range fbs.Required[table] {
					err := f.parse(stored(t, f.kind, h.SpecVersion, withoutField(t, buf, at.pos, field.Slot)))
					if !errors.Is(err, ErrFormat) || !strings.Contains(err.Error(), "missing required field "+field.Name) {
						t.Errorf("%s: the %s at %d (one of %d) without %s: %v", f.name, table, at.pos, len(all), field.Name, err)
					}
					refusals++
				}
			}
		}
	}
	for _, table := range []string{"Snapshot", "MetadataItem", "NodeSnapshot", "ArrayNodeData", "ManifestRef", "Manifest", "ArrayManifest", "ChunkRef"} {
		if inFixtures[table] == 0 {
			t.Errorf("no fixture holds a %s", table)
		}
	}
	t.Logf("%d refusals in %d files; the fixtures hold %v", refusals, len(files), inFixtures)
}

// sharedNodes returns the payload of a snapshot of groups nodes and one
// array of refs manifests, in which shared of the groups' offsets point at
// the array instead, and how many tables with required fields a walk of it
// visits: each offset to the array counts the array and its manifests again.
func sharedNodes(t *testing.T, groups, refs, shared int) (buf []byte, tables int) {
	t.Helper()
	array := &Node{ID: NodeID{1}, Path: "/a", Type: ArrayNode, ZarrMetadata: []byte("{}"), Array: &ArrayInfo{}}
	for j := 0; j < refs; j++ {
		array.Array.Manifests = append(array.Array.Manifests, ManifestRef{ID: ManifestID{byte(j), byte(j >> 8)}})
	}
	spec := &snapshotSpec{id: SnapshotID{1}, message: "shared", nodes: []*Node{array}}
	for i := 0; i < groups; i++ {
		spec.nodes = append(spec.nodes, &Node{ID: NodeID{2, byte(i), byte(i >> 8)}, Path: fmt.Sprintf("/g%06d", i), Type: GroupNode, ZarrMetadata: []byte("{}")})
	}
	raw, err := encodeSnapshot(spec)
	if err != nil {
		t.Fatal(err)
	}
	_, buf, err = format.Decode(raw, format.FileTypeSnapshot, 0)
	if err != nil {
		t.Fatal(err)
	}
	root := fbs.GetRootAsSnapshot(buf, 0)
	var ns fbs.NodeSnapshot
	if root.NodesLength() != groups+1 || !root.Nodes(&ns, 0) || string(ns.Path()) != "/a" {
		t.Fatal("the array is not the first node")
	}
	tab := root.Table()
	first := tab.Vector(flatbuffers.UOffsetT(tab.Offset(8)))
	for i := 1; i <= shared; i++ {
		at := first + 4*flatbuffers.UOffsetT(i)
		binary.LittleEndian.PutUint32(buf[at:], uint32(ns.Table().Pos-at))
	}
	return buf, 1 + (groups + 1) + (shared+1)*(1+refs)
}

// Two offsets of a flatbuffer may point at one table, so that a file holds
// more tables to visit than its size allows for. Upstream's verifier gives a
// snapshot up after 50,000,000 tables; the walk does too, having visited as
// many, and reads a snapshot that has exactly that number of them.
func TestSharedTables(t *testing.T) {
	// A shared table is a node as many times as it is pointed at.
	buf, _ := sharedNodes(t, 10, 3, 4)
	s, err := parseSnapshot(stored(t, format.FileTypeSnapshot, writeSpecVersion, buf), 0)
	if err != nil {
		t.Fatal(err)
	}
	nodes, err := s.Nodes()
	if err != nil || len(nodes) != 11 {
		t.Fatalf("%d nodes, %v", len(nodes), err)
	}
	arrays := 0
	for _, n := range nodes {
		if n.Type == ArrayNode && n.Path == "/a" && len(n.Array.Manifests) == 3 {
			arrays++
		}
	}
	if arrays != 5 {
		t.Errorf("%d nodes are the array, want 5", arrays)
	}

	const groups, refs = 9998, 9999
	for _, shared := range []int{4998, 4999} {
		buf, tables := sharedNodes(t, groups, refs, shared)
		raw := stored(t, format.FileTypeSnapshot, writeSpecVersion, buf)
		start := time.Now()
		_, err := parseSnapshot(raw, 0)
		switch {
		case tables <= fbs.MaxSnapshotTables && err != nil:
			t.Errorf("a snapshot of %d tables: %v", tables, err)
		case tables > fbs.MaxSnapshotTables && (!errors.Is(err, ErrFormat) || !strings.Contains(err.Error(), fbs.TooManyTables)):
			t.Errorf("a snapshot of %d tables: %v, want ErrFormat for %s", tables, err, fbs.TooManyTables)
		}
		t.Logf("a snapshot of %d bytes and %d tables: %v, in %v", len(raw), tables, err, time.Since(start).Round(time.Millisecond))
	}
	if _, most := sharedNodes(t, groups, refs, 4998); most != fbs.MaxSnapshotTables {
		t.Errorf("the larger snapshot that is read has %d tables, the limit is %d", most, fbs.MaxSnapshotTables)
	}
}

// An offset that points outside the file refuses it when it is parsed, with
// an error: the walk follows every offset to a table that has required
// fields, and to the vectors of them.
func TestOffsetsOutsideTheFile(t *testing.T) {
	for _, f := range []struct {
		name string
		walkedFile
		raw []byte
	}{
		{"a snapshot", walkedSnapshot, bigSnapshot(t, 200)},
		{"a manifest", walkedManifest, bigManifest(t, 200)},
	} {
		_, buf, err := format.Decode(f.raw, f.kind, 0)
		if err != nil {
			t.Fatal(err)
		}
		refused := 0
		for _, at := range f.tables(buf) {
			// The table's offset to its vtable, which is before it.
			for _, to := range []uint32{uint32(len(buf)), 0x7fffffff, 0x80000000, -uint32(len(buf))} {
				out := slices.Clone(buf)
				binary.LittleEndian.PutUint32(out[at.pos:], to)
				err := f.parse(stored(t, f.kind, writeSpecVersion, out))
				if !errors.Is(err, ErrFormat) {
					t.Errorf("%s: the %s at %d with its vtable %d bytes before it: %v", f.name, at.table, at.pos, int32(to), err)
				}
				refused++
			}
		}
		// The offsets to the vectors of tables, and those in them.
		var vectors []flatbuffers.UOffsetT
		switch f.kind {
		case format.FileTypeSnapshot:
			tab := fbs.GetRootAsSnapshot(buf, 0).Table()
			vectors = append(vectors, tab.Pos+flatbuffers.UOffsetT(tab.Offset(8)), tab.Pos+flatbuffers.UOffsetT(tab.Offset(14)))
		case format.FileTypeManifest:
			tab := fbs.GetRootAsManifest(buf, 0).Table()
			vectors = append(vectors, tab.Pos+flatbuffers.UOffsetT(tab.Offset(6)))
			var am fbs.ArrayManifest
			fbs.GetRootAsManifest(buf, 0).Arrays(&am, 0)
			tab = am.Table()
			vectors = append(vectors, tab.Pos+flatbuffers.UOffsetT(tab.Offset(6)))
		}
		for _, at := range vectors {
			vector := at + flatbuffers.UOffsetT(binary.LittleEndian.Uint32(buf[at:]))
			n := flatbuffers.UOffsetT(binary.LittleEndian.Uint32(buf[vector:]))
			if n == 0 {
				t.Fatalf("%s: the vector at %d is empty", f.name, vector)
			}
			for _, where := range []flatbuffers.UOffsetT{at, vector + 4, vector + 4*(1+n/2), vector + 4*n} {
				for _, to := range []uint32{uint32(len(buf)), 0x7fffffff, 0xfffffff0} {
					out := slices.Clone(buf)
					binary.LittleEndian.PutUint32(out[where:], to)
					err := f.parse(stored(t, f.kind, writeSpecVersion, out))
					if !errors.Is(err, ErrFormat) {
						t.Errorf("%s: the offset at %d pointing %d bytes on: %v", f.name, where, to, err)
					}
					refused++
				}
			}
			// A vector that claims more elements than the file has room for.
			out := slices.Clone(buf)
			binary.LittleEndian.PutUint32(out[vector:], uint32(len(buf)))
			if err := f.parse(stored(t, f.kind, writeSpecVersion, out)); !errors.Is(err, ErrFormat) {
				t.Errorf("%s: the vector at %d with %d elements: %v", f.name, vector, len(buf), err)
			}
			refused++
		}
		t.Logf("%s: %d refusals", f.name, refused)
	}
}

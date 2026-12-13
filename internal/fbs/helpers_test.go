package fbs

import (
	"encoding/binary"
	"testing"

	flatbuffers "github.com/google/flatbuffers/go"
)

// The helpers that say where a string or a vector starts agree with the
// generated accessors: the length they point at is the accessor's, and the
// first element after it is the one the accessor reads. Every string and
// vector here has a length of its own, so that no slot passes for another.
func TestStartsOfStringsAndVectors(t *testing.T) {
	b := flatbuffers.NewBuilder(256)
	vector := func(offs ...flatbuffers.UOffsetT) flatbuffers.UOffsetT { return testOffsets(b, offs) }

	ManifestRefStartExtentsVector(b, 6)
	for k := 5; k >= 0; k-- {
		CreateChunkIndexRange(b, uint32(k), uint32(k+1))
	}
	extents := b.EndVector(6)
	ManifestRefStart(b)
	ManifestRefAddObjectId(b, testID12(b, 1))
	ManifestRefAddExtents(b, extents)
	ref := ManifestRefEnd(b)
	manifests := vector(ref, ref, ref, ref)

	name := b.CreateString("eleven long")
	DimensionNameStart(b)
	DimensionNameAddName(b, name)
	named := DimensionNameEnd(b)
	DimensionNameStart(b)
	unnamed := DimensionNameEnd(b)
	names := vector(named, unnamed, named)

	DimensionShapeV2Start(b)
	DimensionShapeV2AddArrayLength(b, 10)
	DimensionShapeV2AddNumChunks(b, 2)
	dim := DimensionShapeV2End(b)
	shapeV2 := vector(dim, dim, dim, dim, dim)

	ArrayNodeDataStartShapeVector(b, 2)
	CreateDimensionShape(b, 20, 4)
	CreateDimensionShape(b, 10, 2)
	shape := b.EndVector(2)

	ArrayNodeDataStart(b)
	ArrayNodeDataAddShape(b, shape)
	ArrayNodeDataAddDimensionNames(b, names)
	ArrayNodeDataAddManifests(b, manifests)
	ArrayNodeDataAddShapeV2(b, shapeV2)
	data := ArrayNodeDataEnd(b)

	path := b.CreateString("/sevens")
	userData := b.CreateByteVector([]byte("nine long"))
	NodeSnapshotStart(b)
	NodeSnapshotAddId(b, testID8(b, 1))
	NodeSnapshotAddPath(b, path)
	NodeSnapshotAddUserData(b, userData)
	NodeSnapshotAddNodeDataType(b, NodeDataArray)
	NodeSnapshotAddNodeData(b, data)
	b.Finish(NodeSnapshotEnd(b))
	buf := b.FinishedBytes()

	var ns NodeSnapshot
	ns.Init(buf, flatbuffers.GetUOffsetT(buf))
	var tab flatbuffers.Table
	if !ns.NodeData(&tab) {
		t.Fatal("the node has no data")
	}
	var a ArrayNodeData
	a.Init(tab.Bytes, tab.Pos)
	var dn, none DimensionName
	var mr ManifestRef
	var v2 DimensionShapeV2
	var v1 DimensionShape
	var r ChunkIndexRange
	if !a.DimensionNames(&dn, 0) || !a.DimensionNames(&none, 1) || !a.Manifests(&mr, 0) || !a.ShapeV2(&v2, 0) || !a.Shape(&v1, 0) || !mr.Extents(&r, 0) {
		t.Fatal("the array lacks a vector")
	}

	// Where the bytes of a string or of a vector of bytes start.
	bytesAt := func(b []byte) int { return cap(buf) - cap(b) }
	// Where the table that the first offset of a vector points to starts.
	firstOf := func(at int) int { return at + 4 + int(binary.LittleEndian.Uint32(buf[at+4:])) }
	for _, c := range []struct {
		what   string
		at     int
		length int
		first  int // Where the accessor finds the first element.
		found  int // Where the helper says it is.
	}{
		{"NodeSnapshot.path", ns.PathAt(), len(ns.Path()), bytesAt(ns.Path()), ns.PathAt() + 4},
		{"NodeSnapshot.user_data", ns.UserDataAt(), ns.UserDataLength(), bytesAt(ns.UserDataBytes()), ns.UserDataAt() + 4},
		{"ArrayNodeData.shape", a.ShapeAt(), a.ShapeLength(), int(v1.Table().Pos), a.ShapeAt() + 4},
		{"ArrayNodeData.dimension_names", a.DimensionNamesAt(), a.DimensionNamesLength(), int(dn.Table().Pos), firstOf(a.DimensionNamesAt())},
		{"ArrayNodeData.manifests", a.ManifestsAt(), a.ManifestsLength(), int(mr.Table().Pos), firstOf(a.ManifestsAt())},
		{"ArrayNodeData.shape_v2", a.ShapeV2At(), a.ShapeV2Length(), int(v2.Table().Pos), firstOf(a.ShapeV2At())},
		{"ManifestRef.extents", mr.ExtentsAt(), mr.ExtentsLength(), int(r.Table().Pos), mr.ExtentsAt() + 4},
		{"DimensionName.name", dn.NameAt(), len(dn.Name()), bytesAt(dn.Name()), dn.NameAt() + 4},
	} {
		if c.at < 0 || c.at+4 > len(buf) {
			t.Errorf("%s starts at %d", c.what, c.at)
			continue
		}
		if n := int(binary.LittleEndian.Uint32(buf[c.at:])); n != c.length || n == 0 {
			t.Errorf("%s: a length of %d at %d, the accessor's is %d", c.what, n, c.at, c.length)
		}
		if c.found != c.first {
			t.Errorf("%s: its first element is at %d, the accessor reads it at %d", c.what, c.found, c.first)
		}
	}
	lengths := map[int]bool{}
	for _, n := range []int{len(ns.Path()), ns.UserDataLength(), a.ShapeLength(), a.DimensionNamesLength(), a.ManifestsLength(), a.ShapeV2Length(), mr.ExtentsLength(), len(dn.Name())} {
		lengths[n] = true
	}
	if len(lengths) != 8 {
		t.Errorf("two of the strings and vectors have the same length: %v", lengths)
	}

	// A table that lacks the field.
	if at := none.NameAt(); at != -1 || none.Name() != nil {
		t.Errorf("a dimension without a name has it at %d", at)
	}
	b = flatbuffers.NewBuilder(64)
	ArrayNodeDataStart(b)
	b.Finish(ArrayNodeDataEnd(b))
	buf = b.FinishedBytes()
	a.Init(buf, flatbuffers.GetUOffsetT(buf))
	if a.ShapeAt() != -1 || a.DimensionNamesAt() != -1 || a.ManifestsAt() != -1 || a.ShapeV2At() != -1 {
		t.Errorf("an array without fields has vectors at %d, %d, %d and %d", a.ShapeAt(), a.DimensionNamesAt(), a.ManifestsAt(), a.ShapeV2At())
	}
	b = flatbuffers.NewBuilder(64)
	NodeSnapshotStart(b)
	b.Finish(NodeSnapshotEnd(b))
	buf = b.FinishedBytes()
	ns.Init(buf, flatbuffers.GetUOffsetT(buf))
	if ns.PathAt() != -1 || ns.UserDataAt() != -1 {
		t.Errorf("a node without fields has a path at %d and user data at %d", ns.PathAt(), ns.UserDataAt())
	}
	b = flatbuffers.NewBuilder(64)
	ManifestRefStart(b)
	b.Finish(ManifestRefEnd(b))
	buf = b.FinishedBytes()
	mr.Init(buf, flatbuffers.GetUOffsetT(buf))
	if mr.ExtentsAt() != -1 {
		t.Errorf("a manifest ref without fields has extents at %d", mr.ExtentsAt())
	}
}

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

// The same for the strings and vectors of a repo info file, and for the
// metadata of a snapshot: each helper points at the length that the
// accessor reads, and the first element after it is the accessor's. The
// strings and vectors of a table all differ in length, so that no slot of
// it passes for another.
func TestStartsOfRepoStringsAndVectors(t *testing.T) {
	b := flatbuffers.NewBuilder(1024)
	vector := func(offs ...flatbuffers.UOffsetT) flatbuffers.UOffsetT { return testOffsets(b, offs) }
	item := func(name, value string) flatbuffers.UOffsetT {
		n, v := b.CreateString(name), b.CreateByteVector([]byte(value))
		MetadataItemStart(b)
		MetadataItemAddName(b, n)
		MetadataItemAddValue(b, v)
		return MetadataItemEnd(b)
	}
	status := func(reason string) flatbuffers.UOffsetT {
		r := b.CreateString(reason)
		RepoStatusStart(b)
		RepoStatusAddLimitedAvailabilityReason(b, r)
		return RepoStatusEnd(b)
	}
	// An ops log entry of a type whose table has a name or a branch in its
	// first slot, as all of those that have one do.
	update := func(typ UpdateType, name, backup string) flatbuffers.UOffsetT {
		n := b.CreateString(name)
		TagCreatedUpdateStart(b)
		TagCreatedUpdateAddName(b, n)
		payload := TagCreatedUpdateEnd(b)
		path := b.CreateString(backup)
		UpdateStart(b)
		UpdateAddUpdateTypeType(b, typ)
		UpdateAddUpdateType(b, payload)
		UpdateAddBackupPath(b, path)
		return UpdateEnd(b)
	}

	tagA, tagB := b.CreateString("deleted"), b.CreateString("deleted too")
	deleted := vector(tagA, tagB, tagA)

	metadata := vector(item("nm", "a value"), item("name", "v"), item("n", "value"))
	message := b.CreateString("a message of 24 letters.")
	SnapshotInfoStartPrunedAncestorTxLogsVector(b, 5)
	for k := 5; k > 0; k-- {
		testID12(b, k)
	}
	pruned := b.EndVector(5)
	SnapshotInfoStart(b)
	SnapshotInfoAddId(b, testID12(b, 1))
	SnapshotInfoAddMessage(b, message)
	SnapshotInfoAddMetadata(b, metadata)
	SnapshotInfoAddPrunedAncestorTxLogs(b, pruned)
	snapshots := vector(SnapshotInfoEnd(b))

	name := b.CreateString("main")
	RefStart(b)
	RefAddName(b, name)
	branches := vector(RefEnd(b))

	updates := vector(
		update(UpdateTypeTagCreatedUpdate, "one", "backup path"),
		update(UpdateTypeTagDeletedUpdate, "three", "b"),
		update(UpdateTypeBranchCreatedUpdate, "four", "b"),
		update(UpdateTypeBranchDeletedUpdate, "seven..", "b"),
		update(UpdateTypeBranchResetUpdate, "eight...", "b"),
		update(UpdateTypeNewCommitUpdate, "nine.....", "b"),
		update(UpdateTypeCommitAmendedUpdate, "ten.......", "b"),
	)
	repoStatus := status("a reason")
	repoMetadata := vector(item("k", "v"), item("k", "v"))
	RepoStart(b)
	RepoAddBranches(b, branches)
	RepoAddDeletedTags(b, deleted)
	RepoAddSnapshots(b, snapshots)
	RepoAddStatus(b, repoStatus)
	RepoAddMetadata(b, repoMetadata)
	RepoAddLatestUpdates(b, updates)
	b.Finish(RepoEnd(b))
	buf := b.FinishedBytes()

	root := GetRootAsRepo(buf, 0)
	var (
		si       SnapshotInfo
		it, rit  MetadataItem
		id       ObjectId12
		ref      Ref
		st       RepoStatus
		ups      [7]Update
		payloads [7]flatbuffers.Table
		tc       TagCreatedUpdate
		td       TagDeletedUpdate
		bc       BranchCreatedUpdate
		bd       BranchDeletedUpdate
		br       BranchResetUpdate
		nc       NewCommitUpdate
		ca       CommitAmendedUpdate
	)
	ok := root.Snapshots(&si, 0) && si.Metadata(&it, 0) && si.PrunedAncestorTxLogs(&id, 0) && root.Branches(&ref, 0) &&
		root.Status(&st) != nil && root.Metadata(&rit, 0)
	for i := range ups {
		ok = ok && root.LatestUpdates(&ups[i], i) && ups[i].UpdateType(&payloads[i])
	}
	if !ok {
		t.Fatal("the repo info lacks a table")
	}
	tc.Init(buf, payloads[0].Pos)
	td.Init(buf, payloads[1].Pos)
	bc.Init(buf, payloads[2].Pos)
	bd.Init(buf, payloads[3].Pos)
	br.Init(buf, payloads[4].Pos)
	nc.Init(buf, payloads[5].Pos)
	ca.Init(buf, payloads[6].Pos)

	bytesAt := func(b []byte) int { return cap(buf) - cap(b) }
	firstOf := func(at int) int { return at + 4 + int(binary.LittleEndian.Uint32(buf[at+4:])) }
	check := func(buf []byte, what string, at, length, first, found int) {
		t.Helper()
		if at < 0 || at+4 > len(buf) {
			t.Errorf("%s starts at %d", what, at)
			return
		}
		if n := int(binary.LittleEndian.Uint32(buf[at:])); n != length || n == 0 {
			t.Errorf("%s: a length of %d at %d, the accessor's is %d", what, n, at, length)
		}
		if found != first {
			t.Errorf("%s: its first element is at %d, the accessor reads it at %d", what, found, first)
		}
	}
	str := func(what string, at int, s []byte) { t.Helper(); check(buf, what, at, len(s), bytesAt(s), at+4) }
	str("MetadataItem.name", it.NameAt(), it.Name())
	check(buf, "MetadataItem.value", it.ValueAt(), it.ValueLength(), bytesAt(it.ValueBytes()), it.ValueAt()+4)
	str("Ref.name", ref.NameAt(), ref.Name())
	str("SnapshotInfo.message", si.MessageAt(), si.Message())
	check(buf, "SnapshotInfo.metadata", si.MetadataAt(), si.MetadataLength(), int(it.Table().Pos), firstOf(si.MetadataAt()))
	check(buf, "SnapshotInfo.pruned_ancestor_tx_logs", si.PrunedAncestorTxLogsAt(), si.PrunedAncestorTxLogsLength(), int(id.Table().Pos), si.PrunedAncestorTxLogsAt()+4)
	str("RepoStatus.limited_availability_reason", st.LimitedAvailabilityReasonAt(), st.LimitedAvailabilityReason())
	str("Update.backup_path", ups[0].BackupPathAt(), ups[0].BackupPath())
	str("TagCreatedUpdate.name", tc.NameAt(), tc.Name())
	str("TagDeletedUpdate.name", td.NameAt(), td.Name())
	str("BranchCreatedUpdate.name", bc.NameAt(), bc.Name())
	str("BranchDeletedUpdate.name", bd.NameAt(), bd.Name())
	str("BranchResetUpdate.name", br.NameAt(), br.Name())
	str("NewCommitUpdate.branch", nc.BranchAt(), nc.Branch())
	str("CommitAmendedUpdate.branch", ca.BranchAt(), ca.Branch())
	check(buf, "Repo.metadata", root.MetadataAt(), root.MetadataLength(), int(rit.Table().Pos), firstOf(root.MetadataAt()))
	for j := 0; j < root.DeletedTagsLength(); j++ {
		str("Repo.deleted_tags", root.DeletedTagAt(j), root.DeletedTags(j))
	}
	// Two offsets to one string start at the same place.
	if root.DeletedTagsLength() != 3 || root.DeletedTagAt(0) != root.DeletedTagAt(2) || root.DeletedTagAt(0) == root.DeletedTagAt(1) {
		t.Errorf("the deleted tags start at %d, %d and %d", root.DeletedTagAt(0), root.DeletedTagAt(1), root.DeletedTagAt(2))
	}
	for what, lengths := range map[string][]int{
		"a metadata item":           {len(it.Name()), it.ValueLength()},
		"a snapshot":                {len(si.Message()), si.MetadataLength(), si.PrunedAncestorTxLogsLength()},
		"the names of the ops log":  {len(tc.Name()), len(td.Name()), len(bc.Name()), len(bd.Name()), len(br.Name()), len(nc.Branch()), len(ca.Branch()), len(ups[0].BackupPath())},
		"the vectors of a repo":     {root.MetadataLength(), root.DeletedTagsLength(), root.LatestUpdatesLength(), root.SnapshotsLength()},
		"the strings of two tables": {len(st.LimitedAvailabilityReason()), len(ref.Name())},
	} {
		seen := map[int]bool{}
		for _, n := range lengths {
			seen[n] = true
		}
		if len(seen) != len(lengths) {
			t.Errorf("two of the strings and vectors of %s have the same length: %v", what, lengths)
		}
	}

	// The metadata of a snapshot.
	b = flatbuffers.NewBuilder(256)
	metadata = testOffsets(b, []flatbuffers.UOffsetT{item("a", "1"), item("b", "2"), item("c", "3"), item("d", "4")})
	SnapshotStartNodesVector(b, 0)
	nodes := b.EndVector(0)
	SnapshotStart(b)
	SnapshotAddNodes(b, nodes)
	SnapshotAddMetadata(b, metadata)
	b.Finish(SnapshotEnd(b))
	buf = b.FinishedBytes()
	snapshot := GetRootAsSnapshot(buf, 0)
	if !snapshot.Metadata(&it, 0) {
		t.Fatal("the snapshot lacks metadata")
	}
	check(buf, "Snapshot.metadata", snapshot.MetadataAt(), snapshot.MetadataLength(), int(it.Table().Pos), firstOf(snapshot.MetadataAt()))

	// Tables that lack the fields.
	b = flatbuffers.NewBuilder(64)
	RepoStart(b)
	b.Finish(RepoEnd(b))
	buf = b.FinishedBytes()
	// Every table has its fields from slot 4 on, so that one table without
	// any stands for each of them.
	pos := flatbuffers.GetUOffsetT(buf)
	root.Init(buf, pos)
	si.Init(buf, pos)
	it.Init(buf, pos)
	ref.Init(buf, pos)
	st.Init(buf, pos)
	ups[0].Init(buf, pos)
	tc.Init(buf, pos)
	td.Init(buf, pos)
	bc.Init(buf, pos)
	bd.Init(buf, pos)
	br.Init(buf, pos)
	nc.Init(buf, pos)
	ca.Init(buf, pos)
	snapshot.Init(buf, pos)
	for what, at := range map[string]int{
		"Repo.metadata": root.MetadataAt(), "Repo.deleted_tags": root.DeletedTagAt(0), "Snapshot.metadata": snapshot.MetadataAt(),
		"SnapshotInfo.message": si.MessageAt(), "SnapshotInfo.metadata": si.MetadataAt(), "SnapshotInfo.pruned_ancestor_tx_logs": si.PrunedAncestorTxLogsAt(),
		"MetadataItem.name": it.NameAt(), "MetadataItem.value": it.ValueAt(), "Ref.name": ref.NameAt(),
		"RepoStatus.limited_availability_reason": st.LimitedAvailabilityReasonAt(), "Update.backup_path": ups[0].BackupPathAt(),
		"TagCreatedUpdate.name": tc.NameAt(), "TagDeletedUpdate.name": td.NameAt(), "BranchCreatedUpdate.name": bc.NameAt(),
		"BranchDeletedUpdate.name": bd.NameAt(), "BranchResetUpdate.name": br.NameAt(), "NewCommitUpdate.branch": nc.BranchAt(),
		"CommitAmendedUpdate.branch": ca.BranchAt(),
	} {
		if at != -1 {
			t.Errorf("%s of a table without fields starts at %d", what, at)
		}
	}
}

// The paths of a move start where FromAt and ToAt say, and a move without
// them has none.
func TestStartsOfMovePaths(t *testing.T) {
	b := flatbuffers.NewBuilder(64)
	from, to := b.CreateString("/a"), b.CreateString("/b/a")
	MoveOperationStart(b)
	MoveOperationAddFrom(b, from)
	MoveOperationAddTo(b, to)
	b.Finish(MoveOperationEnd(b))
	buf := b.FinishedBytes()
	mo := GetRootAsMoveOperation(buf, 0)
	for _, c := range []struct {
		what string
		at   int
		path []byte
	}{{"MoveOperation.from", mo.FromAt(), mo.From()}, {"MoveOperation.to", mo.ToAt(), mo.To()}} {
		if c.at < 0 || c.at+4 > len(buf) {
			t.Errorf("%s starts at %d", c.what, c.at)
			continue
		}
		if n := int(binary.LittleEndian.Uint32(buf[c.at:])); n != len(c.path) || n == 0 {
			t.Errorf("%s: a length of %d at %d, the accessor's is %d", c.what, n, c.at, len(c.path))
		}
		if first := cap(buf) - cap(c.path); first != c.at+4 {
			t.Errorf("%s: its first byte is at %d, the accessor reads it at %d", c.what, c.at+4, first)
		}
	}
	b = flatbuffers.NewBuilder(64)
	MoveOperationStart(b)
	b.Finish(MoveOperationEnd(b))
	if mo = GetRootAsMoveOperation(b.FinishedBytes(), 0); mo.FromAt() != -1 || mo.ToAt() != -1 {
		t.Errorf("a move without paths is from one at %d to one at %d", mo.FromAt(), mo.ToAt())
	}
}

package fbs

import flatbuffers "github.com/google/flatbuffers/go"

// The fields the schemas mark (required).
//
// Upstream reads every metadata file through the flatbuffers verifier, which
// refuses a table that lacks a required field. The Go flatbuffers runtime has
// no verifier, and its accessors answer for an absent field with a default:
// zero, an empty string, an empty vector. A payload of zero bytes is then a
// table without any field, and reads as an empty repository, snapshot,
// manifest or transaction log.
//
// MissingRequired, on every table that has required fields, names the first
// of them the table lacks, as "Table.field"; it returns "" for a table that
// has them all. A union is two fields, the type of its member ("field_type",
// as flatc names it) and the member, and both are required.
//
// This file is written by hand. required_test.go derives the same list from
// schema/*.fbs, and fails when the two differ.

// RequiredField is a field that a table must have.
type RequiredField struct {
	Slot flatbuffers.VOffsetT // the field's offset in the vtable
	Name string               // "Table.field"
}

// missing is Table.Offset for each field in turn, reading where the vtable is
// and how long it is once: a field is absent when its slot is past the end
// of the vtable, or holds 0.
func missing(t *flatbuffers.Table, fields []RequiredField) string {
	vtable := flatbuffers.UOffsetT(flatbuffers.SOffsetT(t.Pos) - t.GetSOffsetT(t.Pos))
	size := t.GetVOffsetT(vtable)
	for i := range fields {
		if slot := fields[i].Slot; slot >= size || t.GetVOffsetT(vtable+flatbuffers.UOffsetT(slot)) == 0 {
			return fields[i].Name
		}
	}
	return ""
}

// Required lists the required fields of every table that has any, by table
// name and in schema order.
var Required = map[string][]RequiredField{
	"MetadataItem":              requiredMetadataItem,
	"Ref":                       requiredRef,
	"SnapshotInfo":              requiredSnapshotInfo,
	"TagCreatedUpdate":          requiredTagCreatedUpdate,
	"TagDeletedUpdate":          requiredTagDeletedUpdate,
	"BranchCreatedUpdate":       requiredBranchCreatedUpdate,
	"BranchDeletedUpdate":       requiredBranchDeletedUpdate,
	"BranchResetUpdate":         requiredBranchResetUpdate,
	"NewCommitUpdate":           requiredNewCommitUpdate,
	"CommitAmendedUpdate":       requiredCommitAmendedUpdate,
	"NewDetachedSnapshotUpdate": requiredNewDetachedSnapshotUpdate,
	"Update":                    requiredUpdate,
	"Repo":                      requiredRepo,
	"ManifestRef":               requiredManifestRef,
	"ArrayNodeData":             requiredArrayNodeData,
	"NodeSnapshot":              requiredNodeSnapshot,
	"Snapshot":                  requiredSnapshot,
	"ChunkRef":                  requiredChunkRef,
	"ArrayManifest":             requiredArrayManifest,
	"Manifest":                  requiredManifest,
	"ChunkIndices":              requiredChunkIndices,
	"ArrayUpdatedChunks":        requiredArrayUpdatedChunks,
	"TransactionLog":            requiredTransactionLog,
}

var (
	// common.fbs
	requiredMetadataItem = []RequiredField{{4, "MetadataItem.name"}, {6, "MetadataItem.value"}}

	// repo.fbs
	requiredRef                       = []RequiredField{{4, "Ref.name"}}
	requiredSnapshotInfo              = []RequiredField{{4, "SnapshotInfo.id"}, {10, "SnapshotInfo.message"}}
	requiredTagCreatedUpdate          = []RequiredField{{4, "TagCreatedUpdate.name"}}
	requiredTagDeletedUpdate          = []RequiredField{{4, "TagDeletedUpdate.name"}, {6, "TagDeletedUpdate.previous_snap_id"}}
	requiredBranchCreatedUpdate       = []RequiredField{{4, "BranchCreatedUpdate.name"}}
	requiredBranchDeletedUpdate       = []RequiredField{{4, "BranchDeletedUpdate.name"}, {6, "BranchDeletedUpdate.previous_snap_id"}}
	requiredBranchResetUpdate         = []RequiredField{{4, "BranchResetUpdate.name"}, {6, "BranchResetUpdate.previous_snap_id"}}
	requiredNewCommitUpdate           = []RequiredField{{4, "NewCommitUpdate.branch"}, {6, "NewCommitUpdate.new_snap_id"}}
	requiredCommitAmendedUpdate       = []RequiredField{{4, "CommitAmendedUpdate.branch"}, {6, "CommitAmendedUpdate.previous_snap_id"}, {8, "CommitAmendedUpdate.new_snap_id"}}
	requiredNewDetachedSnapshotUpdate = []RequiredField{{4, "NewDetachedSnapshotUpdate.new_snap_id"}}
	requiredUpdate                    = []RequiredField{{4, "Update.update_type_type"}, {6, "Update.update_type"}}
	requiredRepo                      = []RequiredField{
		{6, "Repo.tags"},
		{8, "Repo.branches"},
		{10, "Repo.deleted_tags"},
		{12, "Repo.snapshots"},
		{14, "Repo.status"},
		{18, "Repo.latest_updates"},
	}

	// snapshot.fbs
	requiredManifestRef   = []RequiredField{{4, "ManifestRef.object_id"}, {6, "ManifestRef.extents"}}
	requiredArrayNodeData = []RequiredField{{4, "ArrayNodeData.shape"}, {8, "ArrayNodeData.manifests"}}
	requiredNodeSnapshot  = []RequiredField{
		{4, "NodeSnapshot.id"},
		{6, "NodeSnapshot.path"},
		{8, "NodeSnapshot.user_data"},
		{10, "NodeSnapshot.node_data_type"},
		{12, "NodeSnapshot.node_data"},
	}
	requiredSnapshot = []RequiredField{
		{4, "Snapshot.id"},
		{8, "Snapshot.nodes"},
		{12, "Snapshot.message"},
		{14, "Snapshot.metadata"},
		{16, "Snapshot.manifest_files"},
	}

	// manifest.fbs
	requiredChunkRef      = []RequiredField{{4, "ChunkRef.index"}}
	requiredArrayManifest = []RequiredField{{4, "ArrayManifest.node_id"}, {6, "ArrayManifest.refs"}}
	requiredManifest      = []RequiredField{{4, "Manifest.id"}, {6, "Manifest.arrays"}}

	// transaction_log.fbs
	requiredChunkIndices       = []RequiredField{{4, "ChunkIndices.coords"}}
	requiredArrayUpdatedChunks = []RequiredField{{4, "ArrayUpdatedChunks.node_id"}, {6, "ArrayUpdatedChunks.chunks"}}
	requiredTransactionLog     = []RequiredField{
		{4, "TransactionLog.id"},
		{6, "TransactionLog.new_groups"},
		{8, "TransactionLog.new_arrays"},
		{10, "TransactionLog.deleted_groups"},
		{12, "TransactionLog.deleted_arrays"},
		{14, "TransactionLog.updated_arrays"},
		{16, "TransactionLog.updated_groups"},
		{18, "TransactionLog.updated_chunks"},
	}
)

func (rcv *MetadataItem) MissingRequired() string { return missing(&rcv._tab, requiredMetadataItem) }
func (rcv *Ref) MissingRequired() string          { return missing(&rcv._tab, requiredRef) }
func (rcv *SnapshotInfo) MissingRequired() string { return missing(&rcv._tab, requiredSnapshotInfo) }
func (rcv *TagCreatedUpdate) MissingRequired() string {
	return missing(&rcv._tab, requiredTagCreatedUpdate)
}
func (rcv *TagDeletedUpdate) MissingRequired() string {
	return missing(&rcv._tab, requiredTagDeletedUpdate)
}
func (rcv *BranchCreatedUpdate) MissingRequired() string {
	return missing(&rcv._tab, requiredBranchCreatedUpdate)
}
func (rcv *BranchDeletedUpdate) MissingRequired() string {
	return missing(&rcv._tab, requiredBranchDeletedUpdate)
}
func (rcv *BranchResetUpdate) MissingRequired() string {
	return missing(&rcv._tab, requiredBranchResetUpdate)
}
func (rcv *NewCommitUpdate) MissingRequired() string {
	return missing(&rcv._tab, requiredNewCommitUpdate)
}
func (rcv *CommitAmendedUpdate) MissingRequired() string {
	return missing(&rcv._tab, requiredCommitAmendedUpdate)
}
func (rcv *NewDetachedSnapshotUpdate) MissingRequired() string {
	return missing(&rcv._tab, requiredNewDetachedSnapshotUpdate)
}
func (rcv *Update) MissingRequired() string        { return missing(&rcv._tab, requiredUpdate) }
func (rcv *Repo) MissingRequired() string          { return missing(&rcv._tab, requiredRepo) }
func (rcv *ManifestRef) MissingRequired() string   { return missing(&rcv._tab, requiredManifestRef) }
func (rcv *ArrayNodeData) MissingRequired() string { return missing(&rcv._tab, requiredArrayNodeData) }
func (rcv *NodeSnapshot) MissingRequired() string  { return missing(&rcv._tab, requiredNodeSnapshot) }
func (rcv *Snapshot) MissingRequired() string      { return missing(&rcv._tab, requiredSnapshot) }
func (rcv *ChunkRef) MissingRequired() string      { return missing(&rcv._tab, requiredChunkRef) }
func (rcv *ArrayManifest) MissingRequired() string { return missing(&rcv._tab, requiredArrayManifest) }
func (rcv *Manifest) MissingRequired() string      { return missing(&rcv._tab, requiredManifest) }
func (rcv *ChunkIndices) MissingRequired() string  { return missing(&rcv._tab, requiredChunkIndices) }
func (rcv *ArrayUpdatedChunks) MissingRequired() string {
	return missing(&rcv._tab, requiredArrayUpdatedChunks)
}
func (rcv *TransactionLog) MissingRequired() string {
	return missing(&rcv._tab, requiredTransactionLog)
}

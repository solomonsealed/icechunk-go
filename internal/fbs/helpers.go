package fbs

import flatbuffers "github.com/google/flatbuffers/go"

// The upstream schema declares object ids as fixed-size byte arrays, which the
// flatc Go backend cannot generate. gen.sh rewrites them into N single-byte
// fields with the identical layout; these helpers expose the raw bytes.

// Bytes returns the 12 id bytes. The slice aliases the flatbuffer.
func (rcv *ObjectId12) Bytes() []byte {
	return rcv._tab.Bytes[rcv._tab.Pos : rcv._tab.Pos+12]
}

// Bytes returns the 8 id bytes. The slice aliases the flatbuffer.
func (rcv *ObjectId8) Bytes() []byte {
	return rcv._tab.Bytes[rcv._tab.Pos : rcv._tab.Pos+8]
}

// HasShapeV2 reports whether the optional shape_v2 field (vtable slot 10) is
// present. It is absent in spec v1 snapshots, where `shape` holds the shape.
func (rcv *ArrayNodeData) HasShapeV2() bool {
	return rcv._tab.Offset(10) != 0
}

// Presence checks for optional fields, needed to rewrite files without
// turning absent fields into present-but-empty ones (vtable slots from the
// generated accessors).

// HasConfig reports whether Repo.config is present.
func (rcv *Repo) HasConfig() bool { return rcv._tab.Offset(22) != 0 }

// HasEnabledFeatureFlags reports whether Repo.enabled_feature_flags is present.
func (rcv *Repo) HasEnabledFeatureFlags() bool { return rcv._tab.Offset(24) != 0 }

// HasDisabledFeatureFlags reports whether Repo.disabled_feature_flags is present.
func (rcv *Repo) HasDisabledFeatureFlags() bool { return rcv._tab.Offset(26) != 0 }

// HasPrunedAncestorTxLogs reports whether SnapshotInfo.pruned_ancestor_tx_logs is present.
func (rcv *SnapshotInfo) HasPrunedAncestorTxLogs() bool { return rcv._tab.Offset(14) != 0 }

// Where the strings and vectors of a snapshot's nodes start. Two offsets of
// a flatbuffer may point at the same string or vector, and the generated
// accessors do not say whether they do; a reader that decodes each of them
// once needs to know. Each of these returns the position of the length that
// precedes the elements, or -1 when the table lacks the field (vtable slots
// from the generated accessors).

// PathAt returns where NodeSnapshot.path starts.
func (rcv *NodeSnapshot) PathAt() int { return startOf(&rcv._tab, 6) }

// UserDataAt returns where NodeSnapshot.user_data starts.
func (rcv *NodeSnapshot) UserDataAt() int { return startOf(&rcv._tab, 8) }

// ShapeAt returns where ArrayNodeData.shape starts.
func (rcv *ArrayNodeData) ShapeAt() int { return startOf(&rcv._tab, 4) }

// DimensionNamesAt returns where ArrayNodeData.dimension_names starts.
func (rcv *ArrayNodeData) DimensionNamesAt() int { return startOf(&rcv._tab, 6) }

// ManifestsAt returns where ArrayNodeData.manifests starts.
func (rcv *ArrayNodeData) ManifestsAt() int { return startOf(&rcv._tab, 8) }

// ShapeV2At returns where ArrayNodeData.shape_v2 starts.
func (rcv *ArrayNodeData) ShapeV2At() int { return startOf(&rcv._tab, 10) }

// ExtentsAt returns where ManifestRef.extents starts.
func (rcv *ManifestRef) ExtentsAt() int { return startOf(&rcv._tab, 6) }

// NameAt returns where DimensionName.name starts.
func (rcv *DimensionName) NameAt() int { return startOf(&rcv._tab, 4) }

// Where the strings and vectors of a repo info file start, and those of the
// metadata of a snapshot: the same positions, for the same use.

// NameAt returns where MetadataItem.name starts.
func (rcv *MetadataItem) NameAt() int { return startOf(&rcv._tab, 4) }

// ValueAt returns where MetadataItem.value starts.
func (rcv *MetadataItem) ValueAt() int { return startOf(&rcv._tab, 6) }

// MetadataAt returns where Snapshot.metadata starts.
func (rcv *Snapshot) MetadataAt() int { return startOf(&rcv._tab, 14) }

// NameAt returns where Ref.name starts.
func (rcv *Ref) NameAt() int { return startOf(&rcv._tab, 4) }

// MessageAt returns where SnapshotInfo.message starts.
func (rcv *SnapshotInfo) MessageAt() int { return startOf(&rcv._tab, 10) }

// MetadataAt returns where SnapshotInfo.metadata starts.
func (rcv *SnapshotInfo) MetadataAt() int { return startOf(&rcv._tab, 12) }

// PrunedAncestorTxLogsAt returns where SnapshotInfo.pruned_ancestor_tx_logs starts.
func (rcv *SnapshotInfo) PrunedAncestorTxLogsAt() int { return startOf(&rcv._tab, 14) }

// LimitedAvailabilityReasonAt returns where RepoStatus.limited_availability_reason starts.
func (rcv *RepoStatus) LimitedAvailabilityReasonAt() int { return startOf(&rcv._tab, 8) }

// BackupPathAt returns where Update.backup_path starts.
func (rcv *Update) BackupPathAt() int { return startOf(&rcv._tab, 10) }

// NameAt returns where TagCreatedUpdate.name starts.
func (rcv *TagCreatedUpdate) NameAt() int { return startOf(&rcv._tab, 4) }

// NameAt returns where TagDeletedUpdate.name starts.
func (rcv *TagDeletedUpdate) NameAt() int { return startOf(&rcv._tab, 4) }

// NameAt returns where BranchCreatedUpdate.name starts.
func (rcv *BranchCreatedUpdate) NameAt() int { return startOf(&rcv._tab, 4) }

// NameAt returns where BranchDeletedUpdate.name starts.
func (rcv *BranchDeletedUpdate) NameAt() int { return startOf(&rcv._tab, 4) }

// NameAt returns where BranchResetUpdate.name starts.
func (rcv *BranchResetUpdate) NameAt() int { return startOf(&rcv._tab, 4) }

// BranchAt returns where NewCommitUpdate.branch starts.
func (rcv *NewCommitUpdate) BranchAt() int { return startOf(&rcv._tab, 4) }

// BranchAt returns where CommitAmendedUpdate.branch starts.
func (rcv *CommitAmendedUpdate) BranchAt() int { return startOf(&rcv._tab, 4) }

// MetadataAt returns where Repo.metadata starts.
func (rcv *Repo) MetadataAt() int { return startOf(&rcv._tab, 16) }

// DeletedTagAt returns where the j-th string of Repo.deleted_tags starts: the
// vector holds an offset to each of its strings, and two of them may point
// at the same one.
func (rcv *Repo) DeletedTagAt(j int) int {
	o := flatbuffers.UOffsetT(rcv._tab.Offset(10))
	if o == 0 {
		return -1
	}
	return int(rcv._tab.Indirect(rcv._tab.Vector(o) + flatbuffers.UOffsetT(j*4)))
}

// FromAt returns where MoveOperation.from starts.
func (rcv *MoveOperation) FromAt() int { return startOf(&rcv._tab, 4) }

// ToAt returns where MoveOperation.to starts.
func (rcv *MoveOperation) ToAt() int { return startOf(&rcv._tab, 6) }

// startOf follows the offset in a table's slot as the accessors do, in the
// 32 bits of an offset. Where an int has 32 bits a position past 2 GiB comes
// out negative; no buffer holds it, so that the accessors refuse to read it.
func startOf(t *flatbuffers.Table, slot flatbuffers.VOffsetT) int {
	o := flatbuffers.UOffsetT(t.Offset(slot))
	if o == 0 {
		return -1
	}
	return int(t.Indirect(o + t.Pos))
}

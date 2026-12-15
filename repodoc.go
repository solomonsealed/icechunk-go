package icechunk

import (
	"bytes"
	"fmt"
	"slices"
	"sort"
	"time"

	flatbuffers "github.com/google/flatbuffers/go"

	"github.com/solomonsealed/icechunk-go/internal/fbs"
	"github.com/solomonsealed/icechunk-go/internal/format"
)

// repoDoc is a lossless model of a repo info file, used to produce updated
// versions of it. Fields the writer does not interpret (metadata values,
// config, extra) are carried as raw bytes so that rewriting never changes
// them, and every update type of the ops log round-trips.
//
// The metadata, the metadata values and the pruned ids of its snapshots are
// read-only: two snapshots of a file that stores one of these once share the
// slice (see repoDecoder). The writer replaces them and never changes one in
// place.
type repoDoc struct {
	specVersion       uint8
	tags              map[string]SnapshotID
	branches          map[string]SnapshotID
	deletedTags       []string
	snapshots         []docSnapshot // sorted by id
	status            docStatus
	metadata          []rawMetadataItem
	updates           []docUpdate // newest first
	repoBeforeUpdates *string
	config            []byte
	hasConfig         bool
	enabledFlags      []uint16
	hasEnabledFlags   bool
	disabledFlags     []uint16
	hasDisabledFlags  bool
	extra             []byte
}

type rawMetadataItem struct {
	name  string
	value []byte
}

type docSnapshot struct {
	id        SnapshotID
	parent    *SnapshotID
	flushedAt uint64 // microseconds
	message   string
	metadata  []rawMetadataItem
	pruned    []SnapshotID // nil when absent
}

type docStatus struct {
	availability fbs.RepoAvailability
	setAt        uint64
	reason       *string
}

type docUpdate struct {
	typ        fbs.UpdateType
	updatedAt  uint64
	backupPath *string
	// Union payload; which fields are meaningful depends on typ.
	name        string // tag/branch name, or branch of commit updates
	prevSnap    SnapshotID
	newSnap     SnapshotID
	fromVersion uint8
	toVersion   uint8
	status      docStatus
	flagID      uint16
	flagValue   bool
	flagIsSet   bool
}

const defaultUpdatesPerRepoFile = 1000

func strPtr(b []byte) *string {
	if b == nil {
		return nil
	}
	s := string(b)
	return &s
}

// parseRepoDoc decodes a complete repo info file to rewrite it, refusing ops
// log entries it could not write back.
func parseRepoDoc(raw []byte, limit int64) (*repoDoc, error) {
	_, doc, _, err := decodeRepoDoc(raw, true, limit)
	return doc, err
}

// A repoDecoder decodes a repo info file. Like the metadataDecoder it is
// built on, it decodes once what several offsets of the file point at: the
// snapshots that two offsets list as one share their message, metadata and
// pruned ids, and so do those of two snapshots that store one of these once.
type repoDecoder struct {
	metadataDecoder
	pruned map[int][]SnapshotID
}

// repoNames is how many names of metadata items the decoder of a repo info
// file remembers from the start: more than the snapshots of a repository
// have between them, and few enough to cost a file that shares none little.
const repoNames = 1024

func newRepoDecoder(buf []byte) *repoDecoder {
	return &repoDecoder{metadataDecoder: newMetadataDecoder(buf, repoNames)}
}

// decodeRepoDoc decodes a repo info file. Unless strict, ops log entries of
// unknown type are kept with what could be read of them. It returns the
// decoder too, which turns the document into what readers get.
func decodeRepoDoc(raw []byte, strict bool, limit int64) (h format.Header, doc *repoDoc, d *repoDecoder, err error) {
	defer recoverFormat(&err)
	h, buf, err := format.Decode(raw, format.FileTypeRepoInfo, limit)
	if err != nil {
		return h, nil, nil, err
	}
	d = newRepoDecoder(buf)
	doc, err = d.doc(strict)
	return h, doc, d, err
}

// doc decodes the file, as decodeRepoDoc says.
func (d *repoDecoder) doc(strict bool) (doc *repoDoc, err error) {
	defer recoverFormat(&err)
	buf := d.buf
	root := fbs.GetRootAsRepo(buf, 0)
	need(root.MissingRequired())
	doc = &repoDoc{
		specVersion:       root.SpecVersion(),
		tags:              map[string]SnapshotID{},
		branches:          map[string]SnapshotID{},
		repoBeforeUpdates: strPtr(root.RepoBeforeUpdates()),
		extra:             append([]byte(nil), root.ExtraBytes()...),
	}
	n := vecLen(root.SnapshotsLength(), buf)
	doc.snapshots = make([]docSnapshot, n)
	var si fbs.SnapshotInfo
	parents := make([]int32, n)
	for i := range n {
		root.Snapshots(&si, i)
		need(si.MissingRequired())
		doc.snapshots[i] = docSnapshot{
			id:        idFrom12(si.Id(nil)),
			flushedAt: si.FlushedAt(),
			message:   d.text(si.Message(), si.MessageAt),
			metadata:  d.items(si.MetadataLength(), si.Metadata, si.MetadataAt),
			pruned:    d.prunedOf(&si),
		}
		parents[i] = si.ParentOffset()
	}
	for i, p := range parents {
		if p >= 0 {
			if int(p) >= n {
				return nil, fmt.Errorf("%w: snapshot parent index %d out of range", ErrFormat, p)
			}
			pid := doc.snapshots[p].id
			doc.snapshots[i].parent = &pid
		}
	}
	var ref fbs.Ref
	for i := 0; i < root.BranchesLength(); i++ {
		root.Branches(&ref, i)
		need(ref.MissingRequired())
		if int(ref.SnapshotIndex()) >= n {
			return nil, fmt.Errorf("%w: ref snapshot index %d out of range", ErrFormat, ref.SnapshotIndex())
		}
		doc.branches[d.text(ref.Name(), ref.NameAt)] = doc.snapshots[ref.SnapshotIndex()].id
	}
	for i := 0; i < root.TagsLength(); i++ {
		root.Tags(&ref, i)
		need(ref.MissingRequired())
		if int(ref.SnapshotIndex()) >= n {
			return nil, fmt.Errorf("%w: ref snapshot index %d out of range", ErrFormat, ref.SnapshotIndex())
		}
		doc.tags[d.text(ref.Name(), ref.NameAt)] = doc.snapshots[ref.SnapshotIndex()].id
	}
	for i := 0; i < root.DeletedTagsLength(); i++ {
		doc.deletedTags = append(doc.deletedTags, d.text(root.DeletedTags(i), func() int { return root.DeletedTagAt(i) }))
	}
	doc.status = d.status(root.Status(nil))
	doc.metadata = d.items(root.MetadataLength(), root.Metadata, root.MetadataAt)
	if root.HasConfig() {
		doc.hasConfig = true
		doc.config = append([]byte{}, root.ConfigBytes()...)
	}
	if root.HasEnabledFeatureFlags() {
		doc.hasEnabledFlags = true
		for i := 0; i < root.EnabledFeatureFlagsLength(); i++ {
			doc.enabledFlags = append(doc.enabledFlags, root.EnabledFeatureFlags(i))
		}
	}
	if root.HasDisabledFeatureFlags() {
		doc.hasDisabledFlags = true
		for i := 0; i < root.DisabledFeatureFlagsLength(); i++ {
			doc.disabledFlags = append(doc.disabledFlags, root.DisabledFeatureFlags(i))
		}
	}
	var up fbs.Update
	updates := vecLen(root.LatestUpdatesLength(), buf)
	if updates > 0 {
		// At its length, not grown: the ops log is a fixed cost of every file.
		doc.updates = make([]docUpdate, 0, updates)
	}
	for i := 0; i < updates; i++ {
		root.LatestUpdates(&up, i)
		du, err := d.update(&up)
		if err != nil && strict {
			return nil, err
		}
		doc.updates = append(doc.updates, du)
	}
	return doc, nil
}

// prunedOf decodes the pruned ids of a snapshot, nil when it records none.
func (d *repoDecoder) prunedOf(si *fbs.SnapshotInfo) []SnapshotID {
	if !si.HasPrunedAncestorTxLogs() {
		return nil
	}
	at := -1
	if d.sharing {
		at = si.PrunedAncestorTxLogsAt()
		if ids, ok := d.pruned[at]; ok {
			return ids
		}
	}
	ids := make([]SnapshotID, vecLen(si.PrunedAncestorTxLogsLength(), d.buf))
	var o fbs.ObjectId12
	for j := range ids {
		si.PrunedAncestorTxLogs(&o, j)
		ids[j] = idFrom12(&o)
	}
	if d.spend(12 * len(ids)) {
		remember(&d.pruned, at, ids)
	}
	return ids
}

func (d *repoDecoder) status(st *fbs.RepoStatus) docStatus {
	return docStatus{
		availability: st.Availability(),
		setAt:        st.SetAt(),
		reason:       d.optional(st.LimitedAvailabilityReason(), st.LimitedAvailabilityReasonAt),
	}
}

func (d *repoDecoder) update(up *fbs.Update) (docUpdate, error) {
	need(up.MissingRequired())
	du := docUpdate{typ: up.UpdateTypeType(), updatedAt: up.UpdatedAt(), backupPath: d.optional(up.BackupPath(), up.BackupPathAt)}
	var t flatbuffers.Table
	up.UpdateType(&t)
	switch du.typ {
	case fbs.UpdateTypeRepoInitializedUpdate, fbs.UpdateTypeConfigChangedUpdate, fbs.UpdateTypeMetadataChangedUpdate,
		fbs.UpdateTypeGCRanUpdate, fbs.UpdateTypeExpirationRanUpdate:
	case fbs.UpdateTypeRepoMigratedUpdate:
		var x fbs.RepoMigratedUpdate
		x.Init(t.Bytes, t.Pos)
		du.fromVersion, du.toVersion = x.FromVersion(), x.ToVersion()
	case fbs.UpdateTypeRepoStatusChangedUpdate:
		var x fbs.RepoStatusChangedUpdate
		x.Init(t.Bytes, t.Pos)
		st := x.Status(nil)
		if st == nil {
			// The schema does not require the status, so a malformed file can
			// omit it. As upstream (since 2.4.0), such an entry is an error:
			// rewriting it would invent a status.
			return du, fmt.Errorf("%w: ops log status change without a status", ErrFormat)
		}
		du.status = d.status(st)
	case fbs.UpdateTypeTagCreatedUpdate:
		var x fbs.TagCreatedUpdate
		x.Init(t.Bytes, t.Pos)
		need(x.MissingRequired())
		du.name = d.text(x.Name(), x.NameAt)
	case fbs.UpdateTypeTagDeletedUpdate:
		var x fbs.TagDeletedUpdate
		x.Init(t.Bytes, t.Pos)
		need(x.MissingRequired())
		du.name, du.prevSnap = d.text(x.Name(), x.NameAt), idFrom12(x.PreviousSnapId(nil))
	case fbs.UpdateTypeBranchCreatedUpdate:
		var x fbs.BranchCreatedUpdate
		x.Init(t.Bytes, t.Pos)
		need(x.MissingRequired())
		du.name = d.text(x.Name(), x.NameAt)
	case fbs.UpdateTypeBranchDeletedUpdate:
		var x fbs.BranchDeletedUpdate
		x.Init(t.Bytes, t.Pos)
		need(x.MissingRequired())
		du.name, du.prevSnap = d.text(x.Name(), x.NameAt), idFrom12(x.PreviousSnapId(nil))
	case fbs.UpdateTypeBranchResetUpdate:
		var x fbs.BranchResetUpdate
		x.Init(t.Bytes, t.Pos)
		need(x.MissingRequired())
		du.name, du.prevSnap = d.text(x.Name(), x.NameAt), idFrom12(x.PreviousSnapId(nil))
	case fbs.UpdateTypeNewCommitUpdate:
		var x fbs.NewCommitUpdate
		x.Init(t.Bytes, t.Pos)
		need(x.MissingRequired())
		du.name, du.newSnap = d.text(x.Branch(), x.BranchAt), idFrom12(x.NewSnapId(nil))
	case fbs.UpdateTypeCommitAmendedUpdate:
		var x fbs.CommitAmendedUpdate
		x.Init(t.Bytes, t.Pos)
		need(x.MissingRequired())
		du.name = d.text(x.Branch(), x.BranchAt)
		du.prevSnap, du.newSnap = idFrom12(x.PreviousSnapId(nil)), idFrom12(x.NewSnapId(nil))
	case fbs.UpdateTypeNewDetachedSnapshotUpdate:
		var x fbs.NewDetachedSnapshotUpdate
		x.Init(t.Bytes, t.Pos)
		need(x.MissingRequired())
		du.newSnap = idFrom12(x.NewSnapId(nil))
	case fbs.UpdateTypeFeatureFlagChangedUpdate:
		var x fbs.FeatureFlagChangedUpdate
		x.Init(t.Bytes, t.Pos)
		du.flagID, du.flagValue, du.flagIsSet = x.Id(), x.NewValue(), x.IsSet()
	default:
		// An update type from a newer spec: refuse to rewrite the file
		// rather than silently dropping history.
		return du, fmt.Errorf("%w: unknown ops log update type %d (written by a newer Icechunk?)", ErrFormat, du.typ)
	}
	return du, nil
}

// updatesLimit is the repository's num_updates_per_repo_info_file setting
// (default 1000): how many ops-log entries one repo info file keeps.
func (d *repoDoc) updatesLimit() int {
	if d.hasConfig {
		if cfg, err := format.DecodeFlexBuffer(d.config); err == nil {
			m, _ := cfg.(map[string]any)
			if n, ok := configUint(m["num_updates_per_repo_info_file"]); ok && n > 0 {
				return int(n)
			}
		}
	}
	return defaultUpdatesPerRepoFile
}

// snapshotIndex returns the index of id in the sorted snapshot list.
func (d *repoDoc) snapshotIndex(id SnapshotID) (int, bool) {
	return slices.BinarySearchFunc(d.snapshots, id, func(s docSnapshot, id SnapshotID) int { return bytes.Compare(s.id[:], id[:]) })
}

// nextUpdateTime returns now, or one microsecond after the newest update if
// now is not after it, so that the ops log stays strictly increasing. This
// matches upstream's timestamp_after since 2.4.2. Before 2.4.2, upstream
// refused such an update.
func (d *repoDoc) nextUpdateTime(now time.Time) uint64 {
	t := uint64(now.UnixMicro())
	if len(d.updates) > 0 && t <= d.updates[0].updatedAt {
		t = d.updates[0].updatedAt + 1
	}
	return t
}

// pushUpdate adds u to the ops log the way upstream does: the previous
// newest entry gets the backup path of the file being replaced, and once
// the log exceeds the per-file limit, older entries are left in the backup
// chain (repo_before_updates).
func (d *repoDoc) pushUpdate(u docUpdate, backupPath string, limit int) {
	all := append([]docUpdate{u}, d.updates...)
	if len(all) > 1 {
		all[1].backupPath = &backupPath
	}
	for i, e := range all {
		if i >= limit && e.backupPath != nil {
			all, d.repoBeforeUpdates = all[:i], e.backupPath
			break
		}
	}
	d.updates = all
}

func (d *repoDoc) addSnapshot(s docSnapshot) error {
	i, found := d.snapshotIndex(s.id)
	if found {
		return fmt.Errorf("icechunk: duplicate snapshot id %s", s.id)
	}
	d.snapshots = slices.Insert(d.snapshots, i, s)
	return nil
}

// ---------------------------------------------------------------------------
// Encoding

func createID12(b *flatbuffers.Builder, id ObjectID12) flatbuffers.UOffsetT {
	return fbs.CreateObjectId12(b, id[0], id[1], id[2], id[3], id[4], id[5], id[6], id[7], id[8], id[9], id[10], id[11])
}

func createID8(b *flatbuffers.Builder, id NodeID) flatbuffers.UOffsetT {
	return fbs.CreateObjectId8(b, id[0], id[1], id[2], id[3], id[4], id[5], id[6], id[7])
}

// offsetVector writes a vector of table/string offsets.
func offsetVector(b *flatbuffers.Builder, offs []flatbuffers.UOffsetT) flatbuffers.UOffsetT {
	b.StartVector(4, len(offs), 4)
	for _, off := range slices.Backward(offs) {
		b.PrependUOffsetT(off)
	}
	return b.EndVector(len(offs))
}

func metadataVector(b *flatbuffers.Builder, items []rawMetadataItem) flatbuffers.UOffsetT {
	sorted := append([]rawMetadataItem(nil), items...)
	sort.Slice(sorted, func(i, j int) bool { return sorted[i].name < sorted[j].name })
	offs := make([]flatbuffers.UOffsetT, len(sorted))
	for i, it := range sorted {
		name := b.CreateSharedString(it.name)
		value := b.CreateByteVector(it.value)
		fbs.MetadataItemStart(b)
		fbs.MetadataItemAddName(b, name)
		fbs.MetadataItemAddValue(b, value)
		offs[i] = fbs.MetadataItemEnd(b)
	}
	return offsetVector(b, offs)
}

func encodeDocStatus(b *flatbuffers.Builder, st docStatus) flatbuffers.UOffsetT {
	var reason flatbuffers.UOffsetT
	if st.reason != nil {
		reason = b.CreateString(*st.reason)
	}
	fbs.RepoStatusStart(b)
	fbs.RepoStatusAddAvailability(b, st.availability)
	fbs.RepoStatusAddSetAt(b, st.setAt)
	if st.reason != nil {
		fbs.RepoStatusAddLimitedAvailabilityReason(b, reason)
	}
	return fbs.RepoStatusEnd(b)
}

func encodeDocUpdate(b *flatbuffers.Builder, u docUpdate) flatbuffers.UOffsetT {
	var payload flatbuffers.UOffsetT
	switch u.typ {
	case fbs.UpdateTypeRepoInitializedUpdate:
		fbs.RepoInitializedUpdateStart(b)
		payload = fbs.RepoInitializedUpdateEnd(b)
	case fbs.UpdateTypeConfigChangedUpdate:
		fbs.ConfigChangedUpdateStart(b)
		payload = fbs.ConfigChangedUpdateEnd(b)
	case fbs.UpdateTypeMetadataChangedUpdate:
		fbs.MetadataChangedUpdateStart(b)
		payload = fbs.MetadataChangedUpdateEnd(b)
	case fbs.UpdateTypeGCRanUpdate:
		fbs.GCRanUpdateStart(b)
		payload = fbs.GCRanUpdateEnd(b)
	case fbs.UpdateTypeExpirationRanUpdate:
		fbs.ExpirationRanUpdateStart(b)
		payload = fbs.ExpirationRanUpdateEnd(b)
	case fbs.UpdateTypeRepoMigratedUpdate:
		fbs.RepoMigratedUpdateStart(b)
		fbs.RepoMigratedUpdateAddFromVersion(b, u.fromVersion)
		fbs.RepoMigratedUpdateAddToVersion(b, u.toVersion)
		payload = fbs.RepoMigratedUpdateEnd(b)
	case fbs.UpdateTypeRepoStatusChangedUpdate:
		st := encodeDocStatus(b, u.status)
		fbs.RepoStatusChangedUpdateStart(b)
		fbs.RepoStatusChangedUpdateAddStatus(b, st)
		payload = fbs.RepoStatusChangedUpdateEnd(b)
	case fbs.UpdateTypeTagCreatedUpdate:
		name := b.CreateString(u.name)
		fbs.TagCreatedUpdateStart(b)
		fbs.TagCreatedUpdateAddName(b, name)
		payload = fbs.TagCreatedUpdateEnd(b)
	case fbs.UpdateTypeTagDeletedUpdate:
		name := b.CreateString(u.name)
		fbs.TagDeletedUpdateStart(b)
		fbs.TagDeletedUpdateAddName(b, name)
		fbs.TagDeletedUpdateAddPreviousSnapId(b, createID12(b, u.prevSnap))
		payload = fbs.TagDeletedUpdateEnd(b)
	case fbs.UpdateTypeBranchCreatedUpdate:
		name := b.CreateString(u.name)
		fbs.BranchCreatedUpdateStart(b)
		fbs.BranchCreatedUpdateAddName(b, name)
		payload = fbs.BranchCreatedUpdateEnd(b)
	case fbs.UpdateTypeBranchDeletedUpdate:
		name := b.CreateString(u.name)
		fbs.BranchDeletedUpdateStart(b)
		fbs.BranchDeletedUpdateAddName(b, name)
		fbs.BranchDeletedUpdateAddPreviousSnapId(b, createID12(b, u.prevSnap))
		payload = fbs.BranchDeletedUpdateEnd(b)
	case fbs.UpdateTypeBranchResetUpdate:
		name := b.CreateString(u.name)
		fbs.BranchResetUpdateStart(b)
		fbs.BranchResetUpdateAddName(b, name)
		fbs.BranchResetUpdateAddPreviousSnapId(b, createID12(b, u.prevSnap))
		payload = fbs.BranchResetUpdateEnd(b)
	case fbs.UpdateTypeNewCommitUpdate:
		branch := b.CreateString(u.name)
		fbs.NewCommitUpdateStart(b)
		fbs.NewCommitUpdateAddBranch(b, branch)
		fbs.NewCommitUpdateAddNewSnapId(b, createID12(b, u.newSnap))
		payload = fbs.NewCommitUpdateEnd(b)
	case fbs.UpdateTypeCommitAmendedUpdate:
		branch := b.CreateString(u.name)
		fbs.CommitAmendedUpdateStart(b)
		fbs.CommitAmendedUpdateAddBranch(b, branch)
		fbs.CommitAmendedUpdateAddPreviousSnapId(b, createID12(b, u.prevSnap))
		fbs.CommitAmendedUpdateAddNewSnapId(b, createID12(b, u.newSnap))
		payload = fbs.CommitAmendedUpdateEnd(b)
	case fbs.UpdateTypeNewDetachedSnapshotUpdate:
		fbs.NewDetachedSnapshotUpdateStart(b)
		fbs.NewDetachedSnapshotUpdateAddNewSnapId(b, createID12(b, u.newSnap))
		payload = fbs.NewDetachedSnapshotUpdateEnd(b)
	case fbs.UpdateTypeFeatureFlagChangedUpdate:
		fbs.FeatureFlagChangedUpdateStart(b)
		fbs.FeatureFlagChangedUpdateAddId(b, u.flagID)
		fbs.FeatureFlagChangedUpdateAddNewValue(b, u.flagValue)
		fbs.FeatureFlagChangedUpdateAddIsSet(b, u.flagIsSet)
		payload = fbs.FeatureFlagChangedUpdateEnd(b)
	}
	var backup flatbuffers.UOffsetT
	if u.backupPath != nil {
		backup = b.CreateString(*u.backupPath)
	}
	fbs.UpdateStart(b)
	fbs.UpdateAddUpdateTypeType(b, u.typ)
	fbs.UpdateAddUpdateType(b, payload)
	fbs.UpdateAddUpdatedAt(b, u.updatedAt)
	if u.backupPath != nil {
		fbs.UpdateAddBackupPath(b, backup)
	}
	return fbs.UpdateEnd(b)
}

// encode serializes the document as a complete repo info file.
func (d *repoDoc) encode() ([]byte, error) {
	if _, ok := d.branches["main"]; !ok {
		return nil, fmt.Errorf("icechunk: a repository must have a main branch")
	}
	b := flatbuffers.NewBuilder(4096)
	index := func(id SnapshotID) (uint32, error) {
		i, ok := d.snapshotIndex(id)
		if !ok {
			return 0, fmt.Errorf("icechunk: ref points to unknown snapshot %s", id)
		}
		return uint32(i), nil
	}
	refs := func(m map[string]SnapshotID) (flatbuffers.UOffsetT, error) {
		names := sortedKeys(m)
		offs := make([]flatbuffers.UOffsetT, len(names))
		for i, name := range names {
			idx, err := index(m[name])
			if err != nil {
				return 0, err
			}
			n := b.CreateString(name)
			fbs.RefStart(b)
			fbs.RefAddName(b, n)
			fbs.RefAddSnapshotIndex(b, idx)
			offs[i] = fbs.RefEnd(b)
		}
		return offsetVector(b, offs), nil
	}
	tags, err := refs(d.tags)
	if err != nil {
		return nil, err
	}
	branches, err := refs(d.branches)
	if err != nil {
		return nil, err
	}
	deleted := slices.Sorted(slices.Values(d.deletedTags))
	delOffs := make([]flatbuffers.UOffsetT, len(deleted))
	for i, name := range deleted {
		delOffs[i] = b.CreateString(name)
	}
	deletedTags := offsetVector(b, delOffs)

	snapOffs := make([]flatbuffers.UOffsetT, len(d.snapshots))
	for i, s := range d.snapshots {
		parent := int32(-1)
		if s.parent != nil {
			pi, ok := d.snapshotIndex(*s.parent)
			if !ok {
				return nil, fmt.Errorf("icechunk: snapshot %s has unknown parent %s", s.id, *s.parent)
			}
			parent = int32(pi)
		}
		md := metadataVector(b, s.metadata)
		msg := b.CreateString(s.message)
		var pruned flatbuffers.UOffsetT
		if s.pruned != nil {
			fbs.SnapshotInfoStartPrunedAncestorTxLogsVector(b, len(s.pruned))
			for _, v := range slices.Backward(s.pruned) {
				createID12(b, v)
			}
			pruned = b.EndVector(len(s.pruned))
		}
		fbs.SnapshotInfoStart(b)
		fbs.SnapshotInfoAddId(b, createID12(b, s.id))
		fbs.SnapshotInfoAddParentOffset(b, parent)
		fbs.SnapshotInfoAddFlushedAt(b, s.flushedAt)
		fbs.SnapshotInfoAddMessage(b, msg)
		fbs.SnapshotInfoAddMetadata(b, md)
		if s.pruned != nil {
			fbs.SnapshotInfoAddPrunedAncestorTxLogs(b, pruned)
		}
		snapOffs[i] = fbs.SnapshotInfoEnd(b)
	}
	snapshots := offsetVector(b, snapOffs)
	status := encodeDocStatus(b, d.status)
	metadata := metadataVector(b, d.metadata)
	u16s := func(vals []uint16) flatbuffers.UOffsetT {
		b.StartVector(2, len(vals), 2)
		for _, val := range slices.Backward(vals) {
			b.PrependUint16(val)
		}
		return b.EndVector(len(vals))
	}
	var enabled, disabled flatbuffers.UOffsetT
	if d.hasEnabledFlags {
		enabled = u16s(d.enabledFlags)
	}
	if d.hasDisabledFlags {
		disabled = u16s(d.disabledFlags)
	}
	upOffs := make([]flatbuffers.UOffsetT, len(d.updates))
	for i, u := range d.updates {
		upOffs[i] = encodeDocUpdate(b, u)
	}
	updates := offsetVector(b, upOffs)
	var rbu, config, extra flatbuffers.UOffsetT
	if d.repoBeforeUpdates != nil {
		rbu = b.CreateString(*d.repoBeforeUpdates)
	}
	if d.hasConfig {
		config = b.CreateByteVector(d.config)
	}
	if len(d.extra) > 0 {
		extra = b.CreateByteVector(d.extra)
	}

	fbs.RepoStart(b)
	fbs.RepoAddSpecVersion(b, d.specVersion)
	fbs.RepoAddTags(b, tags)
	fbs.RepoAddBranches(b, branches)
	fbs.RepoAddDeletedTags(b, deletedTags)
	fbs.RepoAddSnapshots(b, snapshots)
	fbs.RepoAddStatus(b, status)
	fbs.RepoAddMetadata(b, metadata)
	fbs.RepoAddLatestUpdates(b, updates)
	if d.repoBeforeUpdates != nil {
		fbs.RepoAddRepoBeforeUpdates(b, rbu)
	}
	if d.hasConfig {
		fbs.RepoAddConfig(b, config)
	}
	if d.hasEnabledFlags {
		fbs.RepoAddEnabledFeatureFlags(b, enabled)
	}
	if d.hasDisabledFlags {
		fbs.RepoAddDisabledFeatureFlags(b, disabled)
	}
	if len(d.extra) > 0 {
		fbs.RepoAddExtra(b, extra)
	}
	b.FinishWithFileIdentifier(fbs.RepoEnd(b), []byte("Ichk"))
	return format.Encode(format.FileTypeRepoInfo, d.specVersion, b.FinishedBytes())
}

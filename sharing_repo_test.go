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
	"slices"
	"sort"
	"strings"
	"testing"
	"unsafe"

	flatbuffers "github.com/google/flatbuffers/go"

	"github.com/solomonsealed/icechunk-go/internal/fbs"
	"github.com/solomonsealed/icechunk-go/internal/format"
)

// referenceRepoDoc decodes the payload of a repo info file as decodeRepoDoc
// did before it decoded anything once: with the generated accessors, every
// string and vector for each offset to it.
func referenceRepoDoc(buf []byte, strict bool) (doc *repoDoc, err error) {
	defer recoverFormat(&err)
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
		ds := docSnapshot{
			id:        idFrom12(si.Id(nil)),
			flushedAt: si.FlushedAt(),
			message:   string(si.Message()),
			metadata:  referenceItems(vecLen(si.MetadataLength(), buf), si.Metadata),
		}
		if pn := si.PrunedAncestorTxLogsLength(); si.HasPrunedAncestorTxLogs() {
			ds.pruned = make([]SnapshotID, vecLen(pn, buf))
			var o fbs.ObjectId12
			for j := range ds.pruned {
				si.PrunedAncestorTxLogs(&o, j)
				ds.pruned[j] = idFrom12(&o)
			}
		}
		doc.snapshots[i] = ds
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
		doc.branches[string(ref.Name())] = doc.snapshots[ref.SnapshotIndex()].id
	}
	for i := 0; i < root.TagsLength(); i++ {
		root.Tags(&ref, i)
		need(ref.MissingRequired())
		if int(ref.SnapshotIndex()) >= n {
			return nil, fmt.Errorf("%w: ref snapshot index %d out of range", ErrFormat, ref.SnapshotIndex())
		}
		doc.tags[string(ref.Name())] = doc.snapshots[ref.SnapshotIndex()].id
	}
	for i := 0; i < root.DeletedTagsLength(); i++ {
		doc.deletedTags = append(doc.deletedTags, string(root.DeletedTags(i)))
	}
	doc.status = referenceStatus(root.Status(nil))
	doc.metadata = referenceItems(vecLen(root.MetadataLength(), buf), root.Metadata)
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
	for i := 0; i < vecLen(root.LatestUpdatesLength(), buf); i++ {
		root.LatestUpdates(&up, i)
		du, err := referenceUpdate(&up)
		if err != nil && strict {
			return nil, err
		}
		doc.updates = append(doc.updates, du)
	}
	return doc, nil
}

func referenceItems(n int, get func(*fbs.MetadataItem, int) bool) []rawMetadataItem {
	out := make([]rawMetadataItem, n)
	var it fbs.MetadataItem
	for i := range out {
		get(&it, i)
		need(it.MissingRequired())
		out[i] = rawMetadataItem{name: string(it.Name()), value: append([]byte(nil), it.ValueBytes()...)}
	}
	return out
}

func referenceStatus(st *fbs.RepoStatus) docStatus {
	return docStatus{availability: st.Availability(), setAt: st.SetAt(), reason: strPtr(st.LimitedAvailabilityReason())}
}

func referenceUpdate(up *fbs.Update) (docUpdate, error) {
	need(up.MissingRequired())
	du := docUpdate{typ: up.UpdateTypeType(), updatedAt: up.UpdatedAt(), backupPath: strPtr(up.BackupPath())}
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
			return du, fmt.Errorf("%w: ops log status change without a status", ErrFormat)
		}
		du.status = referenceStatus(st)
	case fbs.UpdateTypeTagCreatedUpdate:
		var x fbs.TagCreatedUpdate
		x.Init(t.Bytes, t.Pos)
		need(x.MissingRequired())
		du.name = string(x.Name())
	case fbs.UpdateTypeTagDeletedUpdate:
		var x fbs.TagDeletedUpdate
		x.Init(t.Bytes, t.Pos)
		need(x.MissingRequired())
		du.name, du.prevSnap = string(x.Name()), idFrom12(x.PreviousSnapId(nil))
	case fbs.UpdateTypeBranchCreatedUpdate:
		var x fbs.BranchCreatedUpdate
		x.Init(t.Bytes, t.Pos)
		need(x.MissingRequired())
		du.name = string(x.Name())
	case fbs.UpdateTypeBranchDeletedUpdate:
		var x fbs.BranchDeletedUpdate
		x.Init(t.Bytes, t.Pos)
		need(x.MissingRequired())
		du.name, du.prevSnap = string(x.Name()), idFrom12(x.PreviousSnapId(nil))
	case fbs.UpdateTypeBranchResetUpdate:
		var x fbs.BranchResetUpdate
		x.Init(t.Bytes, t.Pos)
		need(x.MissingRequired())
		du.name, du.prevSnap = string(x.Name()), idFrom12(x.PreviousSnapId(nil))
	case fbs.UpdateTypeNewCommitUpdate:
		var x fbs.NewCommitUpdate
		x.Init(t.Bytes, t.Pos)
		need(x.MissingRequired())
		du.name, du.newSnap = string(x.Branch()), idFrom12(x.NewSnapId(nil))
	case fbs.UpdateTypeCommitAmendedUpdate:
		var x fbs.CommitAmendedUpdate
		x.Init(t.Bytes, t.Pos)
		need(x.MissingRequired())
		du.name = string(x.Branch())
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
		return du, fmt.Errorf("%w: unknown ops log update type %d (written by a newer Icechunk?)", ErrFormat, du.typ)
	}
	return du, nil
}

// referenceMetadata turns metadata items into the values they hold as
// decodeMetadata did: every value of every item on its own.
func referenceMetadata(items []rawMetadataItem, specVersion uint8) (map[string]any, error) {
	decode := format.DecodeFlexBuffer
	if specVersion == 1 {
		decode = format.DecodeMsgpack
	}
	out := make(map[string]any, len(items))
	for _, it := range items {
		v, err := decode(it.value)
		if err != nil {
			return nil, fmt.Errorf("decoding metadata %q: %w", it.name, err)
		}
		out[it.name] = v
	}
	return out, nil
}

// referenceRepoInfo turns a document into what readers get as parseRepoInfo
// did.
func referenceRepoInfo(h format.Header, doc *repoDoc) (info *RepoInfo, err error) {
	defer recoverFormat(&err)
	info = &RepoInfo{
		SpecVersion:    int(doc.specVersion),
		Implementation: h.Implementation,
		Branches:       doc.branches,
		Tags:           doc.tags,
		DeletedTags:    doc.deletedTags,
		Snapshots:      make([]SnapshotInfo, len(doc.snapshots)),
		Status: RepoStatus{
			Availability: availabilityName(doc.status.availability),
			SetAt:        microsToTime(doc.status.setAt),
			Reason:       deref(doc.status.reason),
		},
		EnabledFeatureFlags:  doc.enabledFlags,
		DisabledFeatureFlags: doc.disabledFlags,
		RepoBeforeUpdates:    deref(doc.repoBeforeUpdates),
	}
	if info.SpecVersion == 0 {
		info.SpecVersion = int(h.SpecVersion)
	}
	for i, s := range doc.snapshots {
		md, err := referenceMetadata(s.metadata, 2)
		if err != nil {
			return nil, err
		}
		info.Snapshots[i] = SnapshotInfo{ID: s.id, ParentID: s.parent, FlushedAt: microsToTime(s.flushedAt), Message: s.message, Metadata: md}
	}
	if info.Metadata, err = referenceMetadata(doc.metadata, 2); err != nil {
		return nil, err
	}
	if len(doc.config) > 0 {
		if info.Config, err = format.DecodeFlexBuffer(doc.config); err != nil {
			return nil, fmt.Errorf("decoding repo config: %w", err)
		}
	}
	for _, u := range doc.updates {
		kind := fbs.EnumNamesUpdateType[u.typ]
		if kind == "" {
			kind = fmt.Sprintf("Unknown(%d)", u.typ)
		}
		info.Updates = append(info.Updates, Update{
			Kind:               strings.TrimSuffix(kind, "Update"),
			UpdatedAt:          microsToTime(u.updatedAt),
			Name:               u.name,
			SnapshotID:         u.newSnap,
			PreviousSnapshotID: u.prevSnap,
			BackupPath:         deref(u.backupPath),
		})
	}
	return info, nil
}

// referenceSnapshotMetadata is the metadata of a snapshot's payload as
// Snapshot.Metadata decoded it before.
func referenceSnapshotMetadata(buf []byte, specVersion uint8) (md map[string]any, err error) {
	defer recoverFormat(&err)
	root := fbs.GetRootAsSnapshot(buf, 0)
	return referenceMetadata(referenceItems(vecLen(root.MetadataLength(), buf), root.Metadata), specVersion)
}

// A repoReading is everything that a repo info file decodes to: the document
// as a writer reads it to rewrite the file, what it writes when it changes
// nothing, the document as a reader reads it, and what the reader gets. An
// error stands for what it prevented.
type repoReading struct {
	strict, loose                            *repoDoc
	rewritten                                []byte
	info                                     *RepoInfo
	strictErr, rewriteErr, looseErr, infoErr string
}

// readingOf reads a file with doc, which decodes it, and info, which turns
// the document that doc returned last into what readers get.
func readingOf(doc func(strict bool) (*repoDoc, error), info func(*repoDoc) (*RepoInfo, error)) (r repoReading) {
	text := func(err error) string {
		if err == nil {
			return ""
		}
		return err.Error()
	}
	var err error
	if r.strict, err = doc(true); err != nil {
		r.strict, r.strictErr = nil, text(err)
	} else if r.rewritten, err = r.strict.encode(); err != nil {
		r.rewritten, r.rewriteErr = nil, text(err)
	}
	if r.loose, err = doc(false); err != nil {
		r.loose, r.looseErr = nil, text(err)
		return r
	}
	if r.info, err = info(r.loose); err != nil {
		r.info, r.infoErr = nil, text(err)
	}
	return r
}

// testHeader is the header of the files that stored makes.
var testHeader = format.Header{SpecVersion: writeSpecVersion, Implementation: "a test"}

// referenceReading reads the payload of a repo info file as it was read
// before anything was decoded once.
func referenceReading(buf []byte) repoReading {
	return readingOf(
		func(strict bool) (*repoDoc, error) { return referenceRepoDoc(buf, strict) },
		func(doc *repoDoc) (*RepoInfo, error) { return referenceRepoInfo(testHeader, doc) })
}

// readingWith reads the payload of a repo info file with decoders that have
// a budget, or that remember from the start. It also returns the decoder
// that read it as readers do.
func readingWith(buf []byte, s sharer) (repoReading, *repoDecoder) {
	var d *repoDecoder
	r := readingOf(
		func(strict bool) (*repoDoc, error) {
			d = newRepoDecoder(buf)
			d.sharer = s
			return d.doc(strict)
		},
		func(doc *repoDoc) (*RepoInfo, error) { return d.info(testHeader, doc) })
	return r, d
}

// repoFile stores buf as the payload of a repo info file, and returns the
// file and its payload as a repository reads it: the same bytes, with the
// same room after them in their slice. The accessors of a flatbuffer read
// into that room when a corrupt length points there, so that what a corrupt
// payload decodes to depends on it.
func repoFile(t *testing.T, buf []byte) (raw, payload []byte) {
	t.Helper()
	raw = stored(t, format.FileTypeRepoInfo, writeSpecVersion, buf)
	_, payload, err := format.Decode(raw, format.FileTypeRepoInfo, 0)
	if err != nil {
		t.Fatal(err)
	}
	return raw, payload
}

// plain returns a decoded value with every NaN replaced by a string, so that
// two values that hold a NaN in the same place compare as equal.
func plain(v any) any {
	switch v := v.(type) {
	case float64:
		if v != v {
			return "NaN"
		}
	case []any:
		out := make([]any, len(v))
		for i := range v {
			out[i] = plain(v[i])
		}
		return out
	case map[string]any:
		out := make(map[string]any, len(v))
		for k, e := range v {
			out[k] = plain(e)
		}
		return out
	}
	return v
}

// sameInfo reports whether readers get the same from two files.
func sameInfo(a, b *RepoInfo) bool {
	if reflect.DeepEqual(a, b) || a == nil || b == nil {
		return a == b || reflect.DeepEqual(a, b)
	}
	strip := func(info *RepoInfo) *RepoInfo {
		out := *info
		out.Metadata, _ = plain(info.Metadata).(map[string]any)
		out.Config = plain(info.Config)
		out.Snapshots = slices.Clone(info.Snapshots)
		for i := range out.Snapshots {
			out.Snapshots[i].Metadata, _ = plain(out.Snapshots[i].Metadata).(map[string]any)
		}
		return &out
	}
	return reflect.DeepEqual(strip(a), strip(b))
}

// sameReading reports whether two files decode to the same.
func sameReading(a, b repoReading) bool {
	ai, bi := a.info, b.info
	a.info, b.info = nil, nil
	return reflect.DeepEqual(a, b) && sameInfo(ai, bi)
}

// The kinds of offset that a repo info file holds, as repoOffsets names
// them. A "string" is any of its strings and "bytes" any of its vectors of
// bytes, whichever field holds them.
var repoOffsetKinds = []string{
	"snapshot", "message", "metadata", "metadata item", "item name", "item value", "pruned",
	"ref", "ref name", "deleted tag", "status", "reason",
	"update", "backup_path", "update type", "update name",
	"string", "bytes",
}

// offsetLister lists the offsets of a flatbuffer by kind.
type offsetLister struct {
	buf []byte
	out map[string][]offsetAt
}

// field lists the offset in a slot of a table under some kinds, and returns
// where it points.
func (l *offsetLister) field(tab flatbuffers.Table, slot flatbuffers.VOffsetT, kinds ...string) (flatbuffers.UOffsetT, bool) {
	o := flatbuffers.UOffsetT(tab.Offset(slot))
	if o == 0 {
		return 0, false
	}
	at := tab.Pos + o
	for _, kind := range kinds {
		l.out[kind] = append(l.out[kind], offsetAt{at, tab.Indirect(at)})
	}
	return tab.Indirect(at), true
}

// elements lists the offset to the vector in a slot of a table as a vector,
// and the offsets that the vector holds under some kinds. It returns the
// tables that these point to.
func (l *offsetLister) elements(tab flatbuffers.Table, slot flatbuffers.VOffsetT, vector string, kinds ...string) (tables []flatbuffers.Table) {
	start, ok := l.field(tab, slot, vector)
	if !ok {
		return nil
	}
	for i := flatbuffers.UOffsetT(0); i < flatbuffers.UOffsetT(binary.LittleEndian.Uint32(l.buf[start:])); i++ {
		at := start + 4 + 4*i
		to := at + flatbuffers.UOffsetT(binary.LittleEndian.Uint32(l.buf[at:]))
		for _, kind := range kinds {
			l.out[kind] = append(l.out[kind], offsetAt{at, to})
		}
		tables = append(tables, flatbuffers.Table{Bytes: l.buf, Pos: to})
	}
	return tables
}

// metadata lists the offsets of the vector of metadata items in a slot.
func (l *offsetLister) metadata(tab flatbuffers.Table, slot flatbuffers.VOffsetT) {
	for _, item := range l.elements(tab, slot, "metadata", "metadata item") {
		l.field(item, 4, "item name", "string")
		l.field(item, 6, "item value", "bytes")
	}
}

// status lists the offset to the status in a slot, and to its reason.
func (l *offsetLister) status(tab flatbuffers.Table, slot flatbuffers.VOffsetT) {
	if to, ok := l.field(tab, slot, "status"); ok {
		l.field(flatbuffers.Table{Bytes: l.buf, Pos: to}, 8, "reason", "string")
	}
}

// repoOffsets lists the offsets that the payload of a repo info file holds,
// by kind: those to each of its strings, vectors and tables but the root.
func repoOffsets(buf []byte) map[string][]offsetAt {
	l := &offsetLister{buf, map[string][]offsetAt{}}
	root := fbs.GetRootAsRepo(buf, 0).Table()
	for _, slot := range []flatbuffers.VOffsetT{6, 8} { // tags, branches
		for _, ref := range l.elements(root, slot, "", "ref") {
			l.field(ref, 4, "ref name", "string")
		}
	}
	l.elements(root, 10, "", "deleted tag", "string")
	for _, snapshot := range l.elements(root, 12, "", "snapshot") {
		l.field(snapshot, 10, "message", "string")
		l.metadata(snapshot, 12)
		l.field(snapshot, 14, "pruned")
	}
	l.status(root, 14)
	l.metadata(root, 16)
	for _, update := range l.elements(root, 18, "", "update") {
		l.field(update, 10, "backup_path", "string")
		to, ok := l.field(update, 6, "update type")
		typ := flatbuffers.UOffsetT(update.Offset(4))
		if !ok || typ == 0 {
			continue
		}
		payload := flatbuffers.Table{Bytes: buf, Pos: to}
		switch fbs.UpdateType(update.GetByte(update.Pos + typ)) {
		case fbs.UpdateTypeTagCreatedUpdate, fbs.UpdateTypeTagDeletedUpdate, fbs.UpdateTypeBranchCreatedUpdate, fbs.UpdateTypeBranchDeletedUpdate,
			fbs.UpdateTypeBranchResetUpdate, fbs.UpdateTypeNewCommitUpdate, fbs.UpdateTypeCommitAmendedUpdate:
			l.field(payload, 4, "update name", "string")
		case fbs.UpdateTypeRepoStatusChangedUpdate:
			l.status(payload, 4)
		}
	}
	l.field(root, 20, "string") // repo_before_updates
	l.field(root, 22, "bytes")  // config
	l.field(root, 28, "bytes")  // extra
	delete(l.out, "")
	return l.out
}

// snapshotMetadataOffsets lists the offsets that the metadata of a
// snapshot's payload holds, by kind.
func snapshotMetadataOffsets(buf []byte) map[string][]offsetAt {
	l := &offsetLister{buf, map[string][]offsetAt{}}
	l.metadata(fbs.GetRootAsSnapshot(buf, 0).Table(), 14)
	return l.out
}

// flex encodes a value as the metadata of spec version 2 does.
func flex(t *testing.T, v any) []byte {
	t.Helper()
	b, err := format.EncodeFlexBuffer(v)
	if err != nil {
		t.Fatal(err)
	}
	return b
}

// docID is the id of the i-th snapshot of a test document: ids sort as
// their numbers do.
func docID(i int) SnapshotID { return SnapshotID{byte(i >> 16), byte(i >> 8), byte(i), 0xd0} }

// variedRepoDoc is a repo info document of n snapshots that has something
// in every field, and differs from one snapshot, ref and ops log entry to
// the next in every string and vector they hold. It has an ops log entry of
// every type.
func variedRepoDoc(t *testing.T, n int) *repoDoc {
	t.Helper()
	str := func(s string) *string { return &s }
	doc := &repoDoc{
		specVersion:       writeSpecVersion,
		tags:              map[string]SnapshotID{},
		branches:          map[string]SnapshotID{"main": docID(n - 1)},
		status:            docStatus{availability: fbs.RepoAvailabilityReadOnly, setAt: 1_700_000_000_000_001, reason: str("frozen while it is tested")},
		repoBeforeUpdates: str("overwritten/repo.before"),
		hasConfig:         true,
		config:            flex(t, map[string]any{"inline_chunk_threshold_bytes": int64(512), "get_partial_values_concurrency": int64(10)}),
		hasEnabledFlags:   true,
		enabledFlags:      []uint16{1, 3},
		hasDisabledFlags:  true,
		extra:             []byte("bytes that this writer does not interpret"),
		metadata: []rawMetadataItem{
			{name: "owner", value: flex(t, "the tests")},
			{name: "purpose", value: flex(t, []any{"decoding", int64(1), true})},
		},
	}
	for i := 0; i < n; i++ {
		s := docSnapshot{id: docID(i), flushedAt: 1_700_000_000_000_000 + uint64(i), message: fmt.Sprintf("commit %d of %d%s", i, n, strings.Repeat("!", i%11))}
		if i > 0 {
			p := docID((i - 1) / 2)
			s.parent = &p
		}
		for j := 0; j < i%4; j++ {
			s.metadata = append(s.metadata, rawMetadataItem{
				name:  fmt.Sprintf("property-%d", j),
				value: flex(t, map[string]any{"snapshot": int64(i), "text": strings.Repeat("v", i%9), "list": []any{int64(j), float64(i) / 2}}),
			})
		}
		switch i % 5 {
		case 1:
			s.pruned = []SnapshotID{}
		case 2:
			s.pruned = []SnapshotID{docID(i + 1<<20), docID(i + 1<<21)}
		case 3:
			s.pruned = []SnapshotID{docID(i + 1<<22)}
		}
		doc.snapshots = append(doc.snapshots, s)
		if i%3 == 0 {
			doc.tags[fmt.Sprintf("v%d.%d", i/10, i%10)] = s.id
		}
		if i%4 == 1 {
			doc.branches[fmt.Sprintf("feature/%d", i)] = s.id
		}
		if i%6 == 5 {
			doc.deletedTags = append(doc.deletedTags, fmt.Sprintf("dropped-%d", i))
		}
	}
	for i := 0; i < max(n, 2*len(fbs.EnumNamesUpdateType)); i++ {
		u := docUpdate{typ: fbs.UpdateType(1 + i%(len(fbs.EnumNamesUpdateType)-1)), updatedAt: 1_800_000_000_000_000 - uint64(i)}
		if i > 0 {
			u.backupPath = str(fmt.Sprintf("overwritten/repo.%06d", i))
		}
		a, b := docID(i%n), docID((i+1)%n)
		switch u.typ {
		case fbs.UpdateTypeRepoMigratedUpdate:
			u.fromVersion, u.toVersion = 1, 2
		case fbs.UpdateTypeRepoStatusChangedUpdate:
			u.status = docStatus{availability: fbs.RepoAvailability(i % 3), setAt: u.updatedAt}
			if i%2 == 0 {
				u.status.reason = str(fmt.Sprintf("reason %d", i))
			}
		case fbs.UpdateTypeTagCreatedUpdate, fbs.UpdateTypeBranchCreatedUpdate:
			u.name = fmt.Sprintf("created-%d", i)
		case fbs.UpdateTypeTagDeletedUpdate, fbs.UpdateTypeBranchDeletedUpdate, fbs.UpdateTypeBranchResetUpdate:
			u.name, u.prevSnap = fmt.Sprintf("changed-%d", i), a
		case fbs.UpdateTypeNewCommitUpdate:
			u.name, u.newSnap = fmt.Sprintf("branch-%d", i), b
		case fbs.UpdateTypeCommitAmendedUpdate:
			u.name, u.prevSnap, u.newSnap = fmt.Sprintf("amended-%d", i), a, b
		case fbs.UpdateTypeNewDetachedSnapshotUpdate:
			u.newSnap = b
		case fbs.UpdateTypeFeatureFlagChangedUpdate:
			u.flagID, u.flagValue, u.flagIsSet = uint16(i), i%2 == 0, i%3 == 0
		}
		doc.updates = append(doc.updates, u)
	}
	return doc
}

// repoPayload encodes a document as this writer does and returns the
// payload.
func repoPayload(t *testing.T, doc *repoDoc) []byte {
	t.Helper()
	raw, err := doc.encode()
	if err != nil {
		t.Fatal(err)
	}
	_, buf, err := format.Decode(raw, format.FileTypeRepoInfo, 0)
	if err != nil {
		t.Fatal(err)
	}
	return buf
}

// fixtureRepoInfos returns the payload of every repo info file in the
// fixture repositories, the current ones and their backups, by file name.
func fixtureRepoInfos(t *testing.T) map[string][]byte {
	t.Helper()
	payloads := map[string][]byte{}
	for _, pattern := range []string{"testdata/*/*/repo", "testdata/*/*/overwritten/repo.*", "testdata/*/*/*/repo", "testdata/*/*/*/overwritten/repo.*"} {
		names, err := filepath.Glob(pattern)
		if err != nil {
			t.Fatal(err)
		}
		for _, name := range names {
			raw, err := os.ReadFile(name)
			if err != nil {
				t.Fatal(err)
			}
			_, buf, err := format.Decode(raw, format.FileTypeRepoInfo, 0)
			if err != nil {
				t.Fatalf("%s: %v", name, err)
			}
			payloads[name] = buf
		}
	}
	if len(payloads) < 100 {
		t.Fatalf("found %d repo info files in the fixtures", len(payloads))
	}
	return payloads
}

// exactDoc reports the first slice of a document that the decoder may hand
// out twice and that could be appended to without being copied.
func exactDoc(doc *repoDoc) string {
	items := func(where string, items []rawMetadataItem) string {
		if cap(items) != len(items) {
			return where + " holds metadata with room to spare"
		}
		for _, it := range items {
			if cap(it.value) != len(it.value) {
				return where + " holds a metadata value with room to spare"
			}
		}
		return ""
	}
	for i, s := range doc.snapshots {
		if why := items(fmt.Sprintf("snapshot %d", i), s.metadata); why != "" {
			return why
		}
		if cap(s.pruned) != len(s.pruned) {
			return fmt.Sprintf("snapshot %d holds pruned ids with room to spare", i)
		}
	}
	return items("the repository", doc.metadata)
}

// A repo info file decodes to what it decoded to before anything in it was
// decoded once, whatever its offsets share and whenever the decoder starts
// to remember: the document that a writer rewrites and what it writes back,
// and what readers get. These are every repo info file of the fixture
// repositories, which upstream and this writer wrote, and documents that
// have something in every field, as they are and with all the offsets of
// each kind pointing at one string, vector or table.
func TestRepoInfoDecodesAsBefore(t *testing.T) {
	payloads := fixtureRepoInfos(t)
	fixtures := len(payloads)
	payloads["a varied document"] = repoPayload(t, variedRepoDoc(t, 60))
	payloads["a document of 700 snapshots"] = repoPayload(t, variedRepoDoc(t, 700))
	long := variedRepoDoc(t, 40)
	for i := range long.snapshots {
		for j := range long.snapshots[i].metadata {
			long.snapshots[i].metadata[j].name = fmt.Sprintf("property %d, whose name is longer than everything else that a snapshot holds%s", j, strings.Repeat(".", 400))
		}
	}
	payloads["a document with long names"] = repoPayload(t, long)
	// More names than the decoder remembers from the start.
	names := variedRepoDoc(t, 2*repoNames)
	for i := range names.snapshots {
		names.snapshots[i].metadata = []rawMetadataItem{{name: fmt.Sprintf("property of snapshot %d", i), value: flex(t, int64(i))}}
	}
	payloads["a document of many names"] = repoPayload(t, names)
	// No ops log: no slice, where one without entries would not be the same.
	bare := variedRepoDoc(t, 12)
	bare.updates = nil
	payloads["a document without an ops log"] = repoPayload(t, bare)

	files, refused, remembered := 0, 0, 0
	held, shared, started := map[string]int{}, map[string]int{}, map[string]int{}
	for name, payload := range payloads {
		kinds := repoOffsets(payload)
		for _, kind := range repoOffsetKinds {
			held[kind] += len(kinds[kind])
		}
		for _, kind := range append([]string{""}, repoOffsetKinds...) {
			buf, what := payload, name
			if kind != "" {
				if len(kinds[kind]) < 2 {
					continue
				}
				buf, what = shareAll(payload, kinds[kind]), fmt.Sprintf("%s with one %s", name, kind)
				shared[kind]++
			}
			raw, buf := repoFile(t, buf)
			want := referenceReading(buf)
			if kind == "" && want.strictErr+want.rewriteErr+want.looseErr+want.infoErr != "" {
				t.Errorf("%s: %+v", what, want)
				continue
			}
			files++
			if want.looseErr+want.infoErr != "" {
				refused++
			}

			// As a repository reads it.
			h, err := format.ParseHeader(raw)
			if err != nil {
				t.Fatal(err)
			}
			doc, err := parseRepoDoc(raw, 0)
			if err != nil {
				if err.Error() != want.strictErr {
					t.Errorf("%s: parseRepoDoc: %v, before %q", what, err, want.strictErr)
				}
			} else if !reflect.DeepEqual(doc, want.strict) {
				t.Errorf("%s: parseRepoDoc differs", what)
			}
			info, err := parseRepoInfo(raw, 0)
			if err != nil {
				if err.Error() != want.looseErr+want.infoErr {
					t.Errorf("%s: parseRepoInfo: %v, before %q", what, err, want.looseErr+want.infoErr)
				}
			} else {
				before := *want.info
				before.Implementation = h.Implementation
				if !reflect.DeepEqual(info, &before) {
					t.Errorf("%s: parseRepoInfo differs", what)
				}
			}

			// A decoder that remembers from the start, and ones that start
			// to after so many bytes.
			for _, c := range []struct {
				when string
				s    sharer
			}{
				{"as a repository does", sharerOf(buf)},
				{"remembering from the start", sharer{sharing: true}},
				{"remembering after a byte", sharer{}},
				{"remembering after 64 bytes", sharer{budget: 64}},
				{"remembering after an eighth of it", sharer{budget: len(buf) / 8}},
				{"remembering after ten times as much", sharer{budget: 10 * len(buf)}},
			} {
				got, d := readingWith(buf, c.s)
				if !sameReading(got, want) {
					t.Errorf("%s, %s: it differs", what, c.when)
				}
				if got.loose != nil {
					if why := exactDoc(got.loose); why != "" {
						t.Errorf("%s, %s: %s", what, c.when, why)
					}
				}
				if d.sharing {
					started[c.when]++
				}
				// What a repository does: of a file from a writer, nothing
				// but the first names of its metadata is remembered.
				if kind == "" && c.when == "as a repository does" && (d.sharing || len(d.strings) > repoNames || len(d.values)+len(d.vectors)+len(d.pruned)+len(d.held)+len(d.heldValue) > 0) {
					t.Errorf("%s: the decoder remembered %d strings, and remembering is %v", what, len(d.strings), d.sharing)
				}
				if kind == "" && c.when == "as a repository does" && name == "a document of many names" && len(d.strings) != repoNames {
					t.Errorf("%s: the decoder remembered %d names, not %d", what, len(d.strings), repoNames)
				}
				remembered += len(d.strings) + len(d.values) + len(d.vectors) + len(d.pruned) + len(d.held) + len(d.heldValue)
			}
		}
	}
	for _, kind := range repoOffsetKinds {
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
	if refused == 0 || refused > files/4 {
		t.Errorf("%d of %d files were refused", refused, files)
	}
	t.Logf("%d files (%d fixtures, each shared in up to %d ways), %d of them refused as before; %d strings, vectors and values remembered, by %v; shared: %v",
		files, fixtures, len(repoOffsetKinds), refused, remembered, started, shared)
}

// Opening a repo info file takes memory in proportion to its size, whatever
// its offsets share. Each of these files holds one long string or vector
// that all the offsets of a kind point at, so that decoded for each offset
// it takes dozens of times the file or more; here it must take no more than
// 64 bytes for each byte of it, for a reader and for a writer.
func TestRepoInfoOfSharedOffsets(t *testing.T) {
	const perByte, many = 64, 1200
	long := strings.Repeat("u", 24000)
	str := func(s string) *string { return &s }
	// A document of n snapshots, of which make fills in what the test is
	// about.
	snapshots := func(n int, make func(i int, s *docSnapshot)) *repoDoc {
		doc := &repoDoc{specVersion: writeSpecVersion, tags: map[string]SnapshotID{}, branches: map[string]SnapshotID{"main": docID(0)}}
		for i := 0; i < n; i++ {
			s := docSnapshot{id: docID(i), message: "m"}
			if make != nil {
				make(i, &s)
			}
			doc.snapshots = append(doc.snapshots, s)
		}
		return doc
	}
	// A document of n ops log entries.
	updates := func(n int, make func(i int) docUpdate) *repoDoc {
		doc := snapshots(1, nil)
		for i := 0; i < n; i++ {
			u := make(i)
			u.updatedAt = uint64(n - i)
			doc.updates = append(doc.updates, u)
		}
		return doc
	}
	// The items of one snapshot: n of them, the first with a long name or a
	// long value.
	items := func(n int, name, value string) *repoDoc {
		return snapshots(1, func(_ int, s *docSnapshot) {
			s.metadata = []rawMetadataItem{{name: "a" + name, value: flex(t, "v"+value)}}
			for i := 1; i < n; i++ {
				s.metadata = append(s.metadata, rawMetadataItem{name: fmt.Sprintf("k%05d", i), value: flex(t, int64(i))})
			}
		})
	}
	// n tags or n branches, the first of them with a long name.
	refs := func(n int, branches bool) *repoDoc {
		doc := snapshots(1, nil)
		names := doc.tags
		if branches {
			names = doc.branches
		}
		names["a"+long] = docID(0)
		for i := 1; i < n; i++ {
			names[fmt.Sprintf("v%05d", i)] = docID(0)
		}
		return doc
	}
	// n ops log entries of a type that names a tag or a branch, the first
	// of them with a long name and a long backup path.
	named := func(typ fbs.UpdateType, n int) *repoDoc {
		return updates(n, func(i int) docUpdate {
			u := docUpdate{typ: typ, name: fmt.Sprintf("v%05d", i), backupPath: str(fmt.Sprintf("overwritten/repo.%05d", i))}
			if i == 0 {
				u.name, u.backupPath = long, str(long)
			}
			return u
		})
	}
	created := func(n int) *repoDoc { return named(fbs.UpdateTypeTagCreatedUpdate, n) }
	statuses := func(n int) *repoDoc {
		doc := updates(n, func(i int) docUpdate {
			return docUpdate{typ: fbs.UpdateTypeRepoStatusChangedUpdate, status: docStatus{setAt: uint64(i), reason: str(fmt.Sprintf("reason %d", i))}}
		})
		doc.status.reason = str(long)
		return doc
	}

	type shared struct {
		kind string // The offsets that all point at one string, vector or table.
		of   string // What holds them, where the kind does not say.
		doc  func() *repoDoc
		// No reader gets anything from the file: only a writer reads it.
		unreadable bool
	}
	cases := []shared{
		{kind: "deleted tag", doc: func() *repoDoc {
			doc := snapshots(1, nil)
			doc.deletedTags = []string{"a" + long}
			for i := 1; i < many; i++ {
				doc.deletedTags = append(doc.deletedTags, fmt.Sprintf("t%05d", i))
			}
			return doc
		}},
		{kind: "snapshot", doc: func() *repoDoc {
			return snapshots(many, func(i int, s *docSnapshot) {
				if i == 0 {
					s.message = long[:8000]
					s.metadata = []rawMetadataItem{{name: "a", value: flex(t, long[:8000])}}
					s.pruned = make([]SnapshotID, 600)
				}
			})
		}},
		{kind: "message", doc: func() *repoDoc {
			return snapshots(many, func(i int, s *docSnapshot) {
				if i == 0 {
					s.message = long
				}
			})
		}},
		{kind: "metadata", doc: func() *repoDoc {
			return snapshots(many, func(i int, s *docSnapshot) {
				for j := 0; j < 600 && (i == 0 || j == 0); j++ {
					s.metadata = append(s.metadata, rawMetadataItem{name: fmt.Sprintf("k%05d", j), value: flex(t, int64(j))})
				}
			})
		}},
		// Items without a name or a value count for nothing but the offsets
		// to them. A value of no bytes is not one that a reader can decode.
		{kind: "metadata", of: "snapshot whose items are empty", unreadable: true, doc: func() *repoDoc {
			return snapshots(many, func(i int, s *docSnapshot) {
				s.metadata = make([]rawMetadataItem, 1)
				if i == 0 {
					s.metadata = make([]rawMetadataItem, 600)
				}
			})
		}},
		{kind: "metadata item", doc: func() *repoDoc { return items(many, "", long) }},
		{kind: "item name", doc: func() *repoDoc { return items(many, long, "") }},
		{kind: "item value", doc: func() *repoDoc { return items(many, "", long) }},
		{kind: "pruned", doc: func() *repoDoc {
			return snapshots(many, func(i int, s *docSnapshot) {
				s.pruned = make([]SnapshotID, 1)
				if i == 0 {
					s.pruned = make([]SnapshotID, 2000)
				}
			})
		}},
		{kind: "ref", doc: func() *repoDoc { return refs(many, false) }},
		{kind: "ref name", of: "tag", doc: func() *repoDoc { return refs(many, false) }},
		{kind: "ref name", of: "branch", doc: func() *repoDoc { return refs(many, true) }},
		{kind: "update", doc: func() *repoDoc { return created(many) }},
		{kind: "backup_path", doc: func() *repoDoc { return created(many) }},
		{kind: "update type", doc: func() *repoDoc { return created(many) }},
		{kind: "update name", of: fbs.EnumNamesUpdateType[fbs.UpdateTypeTagCreatedUpdate], doc: func() *repoDoc { return created(many) }},
		{kind: "status", doc: func() *repoDoc { return statuses(many) }},
		{kind: "reason", doc: func() *repoDoc { return statuses(many) }},
	}
	// The name in each of the other types of ops log entry that have one.
	for _, typ := range []fbs.UpdateType{
		fbs.UpdateTypeTagDeletedUpdate, fbs.UpdateTypeBranchCreatedUpdate, fbs.UpdateTypeBranchDeletedUpdate,
		fbs.UpdateTypeBranchResetUpdate, fbs.UpdateTypeNewCommitUpdate, fbs.UpdateTypeCommitAmendedUpdate,
	} {
		cases = append(cases, shared{kind: "update name", of: fbs.EnumNamesUpdateType[typ], doc: func() *repoDoc { return named(typ, many) }})
	}
	for _, c := range cases {
		base := repoPayload(t, c.doc())
		offsets := repoOffsets(base)[c.kind]
		what := c.kind
		if c.of != "" {
			what += " of a " + c.of
		}
		if len(offsets) < many {
			t.Fatalf("%d offsets to a %s", len(offsets), what)
		}
		buf := shareAll(base, offsets)
		raw := stored(t, format.FileTypeRepoInfo, writeSpecVersion, buf)
		limit := uint64(perByte * len(buf))
		var want repoReading
		each := allocated(func() {
			doc, err := referenceRepoDoc(buf, false)
			if err != nil {
				t.Fatalf("one %s: %v", what, err)
			}
			info, err := referenceRepoInfo(testHeader, doc)
			if (err != nil) != c.unreadable {
				t.Fatalf("one %s: %v", what, err)
			}
			want.loose, want.info = doc, info
		})
		if each < 2*limit {
			t.Fatalf("one %s: decoded for each offset the file takes %d bytes, which is not much more than %d", what, each, limit)
		}
		var info *RepoInfo
		var err error
		took := allocated(func() { info, err = parseRepoInfo(raw, 0) })
		if (err != nil) != c.unreadable {
			t.Errorf("one %s: %v", what, err)
			continue
		}
		if took > limit {
			t.Errorf("one %s: a file of %d bytes took %d to open, more than %d", what, len(buf), took, limit)
		}
		if !c.unreadable {
			info.Implementation = testHeader.Implementation
		}
		if !reflect.DeepEqual(info, want.info) {
			t.Errorf("one %s: what readers get differs", what)
		}
		var doc *repoDoc
		rewrite := allocated(func() { doc, err = parseRepoDoc(raw, 0) })
		if err != nil || !reflect.DeepEqual(doc, want.loose) {
			t.Errorf("one %s: the document differs (%v)", what, err)
		}
		if rewrite > limit {
			t.Errorf("one %s: a file of %d bytes took %d to read for rewriting, more than %d", what, len(buf), rewrite, limit)
		}
		t.Logf("one %s: a file of %d bytes took %d to open, %.1f for each byte, and %.1f to read for rewriting; decoded for each offset, %.0f",
			what, len(buf), took, float64(took)/float64(len(buf)), float64(rewrite)/float64(len(buf)), float64(each)/float64(len(buf)))
	}
}

// A repo info file of 28 kB in which 10,000 deleted tags are one string of
// 128 KiB holds 1.2 GiB of tags, and took as much to open when each tag was
// decoded. The string is decoded while the strings decoded add up to no more
// than the file, once more to exceed it and once more to be remembered: the
// tags after that are the same string, and opening the file takes less than
// 8 bytes for each of the 291 kB it decompresses to.
func TestRepoInfoSharesTheStringItsDeletedTagsShare(t *testing.T) {
	const tags, length = 10000, 128 << 10
	doc := &repoDoc{specVersion: writeSpecVersion, tags: map[string]SnapshotID{}, branches: map[string]SnapshotID{"main": docID(0)},
		snapshots: []docSnapshot{{id: docID(0), message: "m"}}}
	doc.deletedTags = []string{strings.Repeat("t", length)}
	for i := 1; i < tags; i++ {
		doc.deletedTags = append(doc.deletedTags, fmt.Sprintf("t%06d", i))
	}
	buf := repoPayload(t, doc)
	// Every tag is the long one. The strings lie after the vector of offsets
	// to them, so that each offset still points forward.
	offsets := repoOffsets(buf)["deleted tag"]
	var long flatbuffers.UOffsetT
	for _, o := range offsets {
		if binary.LittleEndian.Uint32(buf[o.to:]) == length {
			long = o.to
		}
	}
	for _, o := range offsets {
		if long <= o.at {
			t.Fatalf("the long tag starts at %d, an offset to a tag lies at %d", long, o.at)
		}
		binary.LittleEndian.PutUint32(buf[o.at:], uint32(long-o.at))
	}
	raw, err := format.Encode(format.FileTypeRepoInfo, writeSpecVersion, buf)
	if err != nil {
		t.Fatal(err)
	}
	var info *RepoInfo
	took := allocated(func() { info, err = parseRepoInfo(raw, 0) })
	if err != nil {
		t.Fatal(err)
	}
	held := 0
	for _, tag := range info.DeletedTags {
		held += len(tag)
	}
	if len(info.DeletedTags) != tags || held != tags*length {
		t.Fatalf("%d deleted tags of %d bytes", len(info.DeletedTags), held)
	}
	// The string four times, a slice of tags that grows, and the file.
	if most := uint64(8 * len(buf)); took > most {
		t.Errorf("a file of %d bytes, %d when it is read, took %d to open, more than %d", len(raw), len(buf), took, most)
	}
	t.Logf("a file of %d bytes, %d when it is read: %d bytes of deleted tags, %d bytes to open", len(raw), len(buf), held, took)
}

// The snapshots that a repo info file lists as one share what was decoded
// for it: their metadata is one slice of items, which is turned into one
// map, and their pruned ids are one slice, once the decoder remembers. A
// writer that reads the file writes each of them out, as it did.
func TestRepoInfoSharesWhatItsSnapshotsShare(t *testing.T) {
	const snapshots = 3000
	doc := &repoDoc{specVersion: writeSpecVersion, tags: map[string]SnapshotID{}, branches: map[string]SnapshotID{"main": docID(0)}}
	for i := 0; i < snapshots; i++ {
		doc.snapshots = append(doc.snapshots, docSnapshot{id: docID(i), message: "m"})
	}
	doc.snapshots[0].message = strings.Repeat("m", 1000)
	doc.snapshots[0].pruned = make([]SnapshotID, 100)
	for j := 0; j < 50; j++ {
		doc.snapshots[0].metadata = append(doc.snapshots[0].metadata, rawMetadataItem{name: fmt.Sprintf("k%02d", j), value: flex(t, strings.Repeat("v", 100))})
	}
	base := repoPayload(t, doc)
	buf := shareAll(base, repoOffsets(base)["snapshot"])
	raw := stored(t, format.FileTypeRepoInfo, writeSpecVersion, buf)

	info, err := parseRepoInfo(raw, 0)
	if err != nil || len(info.Snapshots) != snapshots {
		t.Fatalf("%d snapshots, %v", len(info.Snapshots), err)
	}
	maps := map[uintptr]int{}
	for _, s := range info.Snapshots {
		if s.ID != docID(0) || len(s.Message) != 1000 || len(s.Metadata) != 50 || s.Metadata["k49"] != strings.Repeat("v", 100) {
			t.Fatalf("a snapshot %s with a message of %d bytes and %d properties", s.ID, len(s.Message), len(s.Metadata))
		}
		maps[reflect.ValueOf(s.Metadata).Pointer()]++
	}
	// What one snapshot decodes to counts for some 9,000 bytes.
	if most := len(buf)/9000 + 3; len(maps) > most || len(maps) < 2 {
		t.Errorf("%d snapshots hold %d maps of properties, want some and at most %d", snapshots, len(maps), most)
	}

	got, err := parseRepoDoc(raw, 0)
	if err != nil || len(got.snapshots) != snapshots {
		t.Fatalf("%v", err)
	}
	first, before, last := got.snapshots[0], got.snapshots[snapshots-2], got.snapshots[snapshots-1]
	if &first.metadata[0] == &last.metadata[0] || &first.pruned[0] == &last.pruned[0] {
		t.Fatal("the first and the last snapshot hold the same slices: nothing was decoded before the decoder remembered")
	}
	if &before.metadata[0] != &last.metadata[0] || &before.pruned[0] != &last.pruned[0] || &before.metadata[7].value[0] != &last.metadata[7].value[0] {
		t.Fatal("the last two snapshots do not hold the same slices")
	}
	if why := exactDoc(got); why != "" {
		t.Error(why)
	}
	// Appending to a slice that snapshots share copies it.
	last.pruned = append(last.pruned, docID(9))
	last.metadata = append(last.metadata, rawMetadataItem{name: "more"})
	if len(before.pruned) != 100 || len(before.metadata) != 50 || &before.pruned[0] == &last.pruned[0] || &before.metadata[0] == &last.metadata[0] {
		t.Error("appending to what a snapshot holds changed another snapshot's")
	}

	// The document is the one that was read before, and is written as it
	// was: every snapshot with a message, metadata and pruned ids of its own.
	want, err := referenceRepoDoc(buf, true)
	if err != nil || !reflect.DeepEqual(got, want) {
		t.Fatalf("the document differs (%v)", err)
	}
	// The ids of the snapshots are all the same, so that no ref finds one.
	got.branches, want.branches = map[string]SnapshotID{"main": docID(0)}, map[string]SnapshotID{"main": docID(0)}
	a, errA := got.encode()
	b, errB := want.encode()
	if errA != nil || errB != nil || !bytes.Equal(a, b) {
		t.Fatalf("the document is written differently (%v, %v)", errA, errB)
	}
	_, written, err := format.Decode(a, format.FileTypeRepoInfo, 0)
	if err != nil {
		t.Fatal(err)
	}
	if len(written) < snapshots*(1000+100*12+50*100) {
		t.Errorf("a file of %d bytes was rewritten as one of %d", len(buf), len(written))
	}
	t.Logf("a file of %d bytes: %d snapshots hold %d maps of properties; rewritten, it has %d bytes", len(buf), snapshots, len(maps), len(written))
}

// The names of a file's metadata may count for more than the file: writers
// store the name that several items have once. Here 2,000 snapshots have 3
// properties each, with names of 120 bytes. A decoder that remembers no name
// ahead decodes each name for every item, exceeds its budget and remembers
// everything from then on. The decoder of a repo info file remembers names
// from the start, so that it decodes these three once (and the two of the
// repository's own metadata), remembers nothing else, and takes less memory
// than the file took before.
func TestRepoInfoOfLongNamesIsNotRemembered(t *testing.T) {
	doc := variedRepoDoc(t, 2000)
	for i := range doc.snapshots {
		doc.snapshots[i].metadata = nil
		for j := 0; j < 3; j++ {
			doc.snapshots[i].metadata = append(doc.snapshots[i].metadata, rawMetadataItem{
				name:  fmt.Sprintf("property %d%s", j, strings.Repeat(".", 110)),
				value: flex(t, int64(i)),
			})
		}
	}
	raw, buf := repoFile(t, repoPayload(t, doc))
	want := referenceReading(buf)

	without := newRepoDecoder(buf)
	without.names = 0
	if _, err := without.doc(false); err != nil || !without.sharing {
		t.Fatalf("a decoder that remembers no name ahead: remembering is %v (%v)", without.sharing, err)
	}
	got, d := readingWith(buf, sharerOf(buf))
	if !sameReading(got, want) {
		t.Fatal("it differs")
	}
	if d.sharing || len(d.strings) != 3+len(doc.metadata) || len(d.values)+len(d.vectors)+len(d.held)+len(d.heldValue) > 0 {
		t.Errorf("the decoder remembered %d strings, and remembering is %v", len(d.strings), d.sharing)
	}
	a, b := got.loose.snapshots[0].metadata, got.loose.snapshots[1999].metadata
	if len(a) != 3 || len(b) != 3 || len(a[0].name) != 120 || a[0].name != b[0].name || unsafe.StringData(a[0].name) != unsafe.StringData(b[0].name) {
		t.Error("the first and the last snapshot do not have the same string for a name")
	}
	var err error
	before := allocated(func() {
		if _, err = referenceRepoDoc(buf, false); err != nil {
			t.Fatal(err)
		}
	})
	now := allocated(func() { _, err = parseRepoDoc(raw, 0) })
	if err != nil || now > before-2000*3*120 {
		t.Errorf("reading it for rewriting took %d bytes, before %d (%v)", now, before, err)
	}
	t.Logf("2000 snapshots with 3 names of 120 bytes, %d bytes: reading it for rewriting takes %d bytes, before %d", len(buf), now, before)
}

// A repo info file from a writer is decoded without anything but the names
// of its metadata being remembered, and takes the memory of a decoder that
// never remembers, which is less than that of one that always does.
func TestRepoInfoOfAWriterIsNotRemembered(t *testing.T) {
	buf := repoPayload(t, variedRepoDoc(t, 3000))
	raw := stored(t, format.FileTypeRepoInfo, writeSpecVersion, buf)
	open := func(s sharer) (took uint64, sharing bool) {
		took = allocated(func() {
			got, d := readingWith(buf, s)
			if got.strictErr+got.rewriteErr+got.looseErr+got.infoErr != "" || len(got.info.Snapshots) != 3000 {
				t.Fatalf("%+v", got)
			}
			sharing = d.sharing
		})
		return took, sharing
	}
	never, _ := open(sharer{budget: 1 << 30})
	always, _ := open(sharer{sharing: true})
	as, sharing := open(sharerOf(buf))
	if sharing {
		t.Fatal("the decoder remembered a file from this writer")
	}
	var err error
	opened := allocated(func() { _, err = parseRepoInfo(raw, 0) })
	if err != nil {
		t.Fatal(err)
	}
	t.Logf("3000 snapshots, %d bytes: read as a writer and a reader do, %d bytes when nothing is remembered, %d when everything is and %d as a repository does; opening it takes %d",
		len(buf), never, always, as, opened)
	if always < never+never/20 {
		t.Fatalf("remembering takes %d bytes, hardly more than the %d of not remembering", always, never)
	}
	if as > never+never/50 {
		t.Errorf("reading took %d bytes, a decoder that never remembers %d", as, never)
	}
	if opened > never {
		t.Errorf("opening took %d bytes, more than the %d of reading it as a writer and as a reader", opened, never)
	}
}

// A string or a vector is remembered for what it was read as. Here the
// message of a snapshot and the value of its metadata item are the same
// bytes, a string to one and a vector of bytes to the other, and so are a
// deleted tag and the pruned ids of the snapshot: each is what its own
// reading gives, also when the decoder remembers from the start.
func TestRepoInfoOfOneVectorReadTwoWays(t *testing.T) {
	value := flex(t, "a value that is also read as a message")
	doc := &repoDoc{specVersion: writeSpecVersion, tags: map[string]SnapshotID{}, branches: map[string]SnapshotID{"main": docID(0)},
		deletedTags: []string{"d"},
		snapshots: []docSnapshot{{id: docID(0), message: "m", metadata: []rawMetadataItem{{name: "k", value: value}},
			pruned: []SnapshotID{docID(1), docID(2), docID(3)}}}}
	buf := repoPayload(t, doc)
	kinds := repoOffsets(buf)
	point := func(from, to string) {
		t.Helper()
		a, b := kinds[from], kinds[to]
		if len(a) != 1 || len(b) != 1 || a[0].at >= b[0].to {
			t.Fatalf("%d offsets to a %s, %d to a %s", len(a), from, len(b), to)
		}
		binary.LittleEndian.PutUint32(buf[a[0].at:], uint32(b[0].to-a[0].at))
	}
	point("message", "item value")
	point("pruned", "deleted tag")
	want := referenceReading(buf)
	if want.looseErr+want.infoErr+want.strictErr != "" {
		t.Fatalf("%+v", want)
	}
	// The length of a string counts its bytes, that of a vector of ids its
	// ids: the one id starts with the tag.
	if s := want.loose.snapshots[0]; s.message != string(value) || !bytes.Equal(s.metadata[0].value, value) ||
		len(s.pruned) != 1 || s.pruned[0][0] != 'd' || s.pruned[0][1] != 0 || want.loose.deletedTags[0] != "d" {
		t.Fatalf("a message %q, a value %q, pruned ids %v and a deleted tag %q", s.message, s.metadata[0].value, s.pruned, want.loose.deletedTags[0])
	}
	for when, s := range map[string]sharer{"as a repository does": sharerOf(buf), "remembering from the start": {sharing: true}} {
		got, d := readingWith(buf, s)
		if !sameReading(got, want) {
			t.Errorf("%s: it differs", when)
		}
		if d.sharing && (len(d.strings) < 3 || len(d.values) != 1 || len(d.pruned) != 1) {
			t.Errorf("%s: %d strings, %d values and %d vectors of ids remembered", when, len(d.strings), len(d.values), len(d.pruned))
		}
	}
}

// A corrupt repo info file decodes to what it decoded to before, or is the
// error that it was before: repo info files of the fixture repositories and
// documents that have something in every field, with a few of their bytes
// or offsets changed at random, which makes offsets point at other strings,
// vectors and tables, into the middle of them and outside the file.
func TestCorruptRepoInfoDecodesAsBefore(t *testing.T) {
	payloads := fixtureRepoInfos(t)
	payloads["a varied document"] = repoPayload(t, variedRepoDoc(t, 60))
	payloads["a document of 300 snapshots"] = repoPayload(t, variedRepoDoc(t, 300))
	names := make([]string, 0, len(payloads))
	for name := range payloads {
		names = append(names, name)
	}
	sort.Strings(names)
	rng := rand.New(rand.NewPCG(3, 4))
	const each = 60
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
			raw, buf := repoFile(t, buf)
			want := referenceReading(buf)
			if want.looseErr+want.infoErr == "" {
				read++
			} else {
				refused++
			}
			for when, s := range map[string]sharer{
				"as a repository does":       sharerOf(buf),
				"remembering from the start": {sharing: true},
				"remembering after 64 bytes": {budget: 64},
			} {
				got, _ := readingWith(buf, s)
				if !sameReading(got, want) {
					t.Errorf("%s, change %d, %s: it differs: %q %q %q %q, before %q %q %q %q", name, i, when,
						got.strictErr, got.rewriteErr, got.looseErr, got.infoErr, want.strictErr, want.rewriteErr, want.looseErr, want.infoErr)
				}
			}
			if _, err := parseRepoInfo(raw, 0); (err == nil) != (want.looseErr+want.infoErr == "") || (err != nil && (err.Error() != want.looseErr+want.infoErr || !errors.Is(err, ErrFormat))) {
				t.Errorf("%s, change %d: parseRepoInfo: %v, before %q", name, i, err, want.looseErr+want.infoErr)
			}
			if _, err := parseRepoDoc(raw, 0); (err == nil) != (want.strictErr == "") || (err != nil && (err.Error() != want.strictErr || !errors.Is(err, ErrFormat))) {
				t.Errorf("%s, change %d: parseRepoDoc: %v, before %q", name, i, err, want.strictErr)
			}
		}
	}
	if read < len(names)*each/10 || refused < len(names)*each/10 {
		t.Errorf("%d corrupt files were read and %d refused", read, refused)
	}
	t.Logf("%d corrupt repo info files read as before, %d refused as before", read, refused)
}

// A vector that claims more elements than the file has room for is refused
// before anything is allocated for them: the metadata and the pruned ids of
// a snapshot and the ops log, with one element more than would fit in the
// whole file.
func TestRepoInfoOfVectorsLongerThanTheFile(t *testing.T) {
	payload := repoPayload(t, variedRepoDoc(t, 2000))
	starts := map[string]flatbuffers.UOffsetT{}
	for _, kind := range []string{"metadata", "pruned"} {
		// One that has elements, so that it is not an empty vector that
		// other snapshots could hold as well.
		for _, o := range repoOffsets(payload)[kind] {
			if binary.LittleEndian.Uint32(payload[o.to:]) > 0 {
				starts[kind] = o.to
				break
			}
		}
	}
	root := fbs.GetRootAsRepo(payload, 0).Table()
	starts["ops log"] = root.Vector(flatbuffers.UOffsetT(root.Offset(18))) - flatbuffers.SizeUOffsetT
	if n := binary.LittleEndian.Uint32(payload[starts["ops log"]:]); int(n) != fbs.GetRootAsRepo(payload, 0).LatestUpdatesLength() || n == 0 {
		t.Fatalf("the ops log does not start at %d", starts["ops log"])
	}
	for _, kind := range []string{"metadata", "pruned", "ops log"} {
		at := starts[kind]
		if at == 0 {
			t.Fatalf("no %s that has elements", kind)
		}
		for _, n := range []uint32{uint32(len(payload)/4 + 1), 1 << 31, 1<<32 - 1} {
			buf := slices.Clone(payload)
			binary.LittleEndian.PutUint32(buf[at:], n)
			raw := stored(t, format.FileTypeRepoInfo, writeSpecVersion, buf)
			var err error
			took := allocated(func() { _, err = parseRepoInfo(raw, 0) })
			if !errors.Is(err, ErrFormat) {
				t.Errorf("%s of %d elements in a file of %d bytes: %v", kind, n, len(buf), err)
			}
			if took > uint64(2*len(buf)) {
				t.Errorf("%s of %d elements in a file of %d bytes: %d bytes allocated", kind, n, len(buf), took)
			}
		}
	}
}

// The metadata of a snapshot decodes to what it decoded to before, whatever
// its offsets share and whenever the decoder starts to remember: that of
// every snapshot of the fixture repositories, in spec versions 1 and 2, and
// of snapshots from this writer, as they are and with all the offsets of
// each kind pointing at one item, name or value.
func TestSnapshotMetadataDecodesAsBefore(t *testing.T) {
	payloads, specs := fixtureSnapshots(t)
	var items []rawMetadataItem
	for i := 0; i < 40; i++ {
		items = append(items, rawMetadataItem{name: fmt.Sprintf("property-%02d", i), value: flex(t, map[string]any{"n": int64(i), "text": strings.Repeat("v", i)})})
	}
	raw, err := encodeSnapshot(&snapshotSpec{id: SnapshotID{1}, message: "metadata", metadata: items})
	if err != nil {
		t.Fatal(err)
	}
	_, buf, err := format.Decode(raw, format.FileTypeSnapshot, 0)
	if err != nil {
		t.Fatal(err)
	}
	payloads["a snapshot of 40 properties"], specs["a snapshot of 40 properties"] = buf, writeSpecVersion

	files, properties := 0, 0
	shared := map[string]int{}
	for name, payload := range payloads {
		kinds := snapshotMetadataOffsets(payload)
		for _, kind := range []string{"", "metadata item", "item name", "item value"} {
			buf, what := payload, name
			if kind != "" {
				if len(kinds[kind]) < 2 {
					continue
				}
				buf, what = shareAll(payload, kinds[kind]), fmt.Sprintf("%s with one %s", name, kind)
				shared[kind]++
			}
			want, wantErr := referenceSnapshotMetadata(buf, specs[name])
			if wantErr != nil {
				t.Errorf("%s: %v", what, wantErr)
				continue
			}
			files++
			properties += len(want)
			s, err := parseSnapshot(stored(t, format.FileTypeSnapshot, specs[name], buf), 0)
			if err != nil {
				t.Errorf("%s: %v", what, err)
				continue
			}
			if got, err := s.Metadata(); err != nil || !reflect.DeepEqual(got, want) {
				t.Errorf("%s: Metadata differs (%v)", what, err)
			}
			root := fbs.GetRootAsSnapshot(buf, 0)
			for when, sh := range map[string]sharer{"remembering from the start": {sharing: true}, "remembering after 64 bytes": {budget: 64}} {
				d := metadataDecoder{buf: buf, sharer: sh}
				got, err := d.decode(d.items(root.MetadataLength(), root.Metadata, root.MetadataAt), specs[name])
				if err != nil || !reflect.DeepEqual(got, want) {
					t.Errorf("%s, %s: the metadata differs (%v)", what, when, err)
				}
			}
		}
	}
	for _, kind := range []string{"metadata item", "item name", "item value"} {
		if shared[kind] == 0 {
			t.Errorf("no snapshot with one %s", kind)
		}
	}
	if properties == 0 {
		t.Error("no snapshot has properties")
	}
	t.Logf("%d snapshots of %d properties; shared: %v", files, properties, shared)
}

// The metadata of a snapshot takes memory in proportion to the size of the
// snapshot, whatever its offsets share: 1,200 items that are one item, or
// that have one name or one value of 24,000 bytes, which took 1,200 times
// that when each item was decoded on its own.
func TestSnapshotMetadataOfSharedOffsets(t *testing.T) {
	const perByte, many = 64, 1200
	long := strings.Repeat("u", 24000)
	for _, c := range []struct{ kind, name, value string }{
		{"metadata item", "a", "v" + long}, {"item name", "a" + long, "v"}, {"item value", "a", "v" + long},
	} {
		items := []rawMetadataItem{{name: c.name, value: flex(t, c.value)}}
		for i := 1; i < many; i++ {
			items = append(items, rawMetadataItem{name: fmt.Sprintf("k%05d", i), value: flex(t, int64(i))})
		}
		raw, err := encodeSnapshot(&snapshotSpec{id: SnapshotID{1}, message: "metadata", metadata: items})
		if err != nil {
			t.Fatal(err)
		}
		_, base, err := format.Decode(raw, format.FileTypeSnapshot, 0)
		if err != nil {
			t.Fatal(err)
		}
		offsets := snapshotMetadataOffsets(base)[c.kind]
		if len(offsets) < many {
			t.Fatalf("%d offsets to a %s", len(offsets), c.kind)
		}
		buf := shareAll(base, offsets)
		limit := uint64(perByte * len(buf))
		var want map[string]any
		each := allocated(func() { want, err = referenceSnapshotMetadata(buf, writeSpecVersion) })
		if err != nil || each < 2*limit {
			t.Fatalf("one %s: decoded for each offset the metadata takes %d bytes, which is not much more than %d (%v)", c.kind, each, limit, err)
		}
		s, err := parseSnapshot(stored(t, format.FileTypeSnapshot, writeSpecVersion, buf), 0)
		if err != nil {
			t.Fatal(err)
		}
		var got map[string]any
		took := allocated(func() { got, err = s.Metadata() })
		if err != nil || !reflect.DeepEqual(got, want) {
			t.Errorf("one %s: the metadata differs (%v)", c.kind, err)
		}
		if took > limit {
			t.Errorf("one %s: the metadata of a snapshot of %d bytes took %d to decode, more than %d", c.kind, len(buf), took, limit)
		}
		t.Logf("one %s: the metadata of a snapshot of %d bytes took %d to decode, %.1f for each byte; decoded for each offset, %.0f",
			c.kind, len(buf), took, float64(took)/float64(len(buf)), float64(each)/float64(len(buf)))
	}
}

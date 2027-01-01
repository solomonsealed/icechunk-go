package icechunk

import (
	"bytes"
	"fmt"
	"maps"
	"slices"
	"sort"
	"strings"
	"time"

	"github.com/solomonsealed/icechunk-go/internal/fbs"
	"github.com/solomonsealed/icechunk-go/internal/format"
)

// recoverFormat converts a panic raised while walking a malformed flatbuffer
// (the Go flatbuffers runtime does not verify buffers) into an ErrFormat error.
func recoverFormat(err *error) {
	if r := recover(); r != nil {
		*err = fmt.Errorf("%w: corrupt flatbuffer: %v", ErrFormat, r)
	}
}

// vecLen guards allocations sized by a vector length read from a flatbuffer:
// every element occupies at least 4 bytes (an offset or a scalar), so a
// length beyond len(buf)/4 can only come from a corrupt file. It panics,
// which recoverFormat turns into an ErrFormat error.
func vecLen(n int, buf []byte) int {
	if n < 0 || n > len(buf)/4 {
		panic(fmt.Sprintf("vector length %d exceeds buffer size %d", n, len(buf)))
	}
	return n
}

// need refuses a table that lacks a field its schema requires; missing is what
// the table's MissingRequired returned. Upstream's flatbuffers verifier
// refuses such a table. Here its accessors would answer with defaults, so
// that a payload of zero bytes, a table without any field, would read as an
// empty file. It panics, which recoverFormat turns into an ErrFormat error.
func need(missing string) {
	if missing != "" {
		panic(fbs.MissingField + missing)
	}
}

// whole refuses a snapshot or a manifest in which any table lacks a required
// field; why is what the file's CheckRequired returned. Upstream's verifier
// walks a file when it loads it, and so does this: a table is then known to
// have its required fields wherever it is read from afterwards. It panics,
// as need does.
func whole(why string) {
	if why != "" {
		panic(why)
	}
}

// SnapshotInfo summarizes one commit.
type SnapshotInfo struct {
	ID SnapshotID
	// ParentID is nil for the repository's initial snapshot.
	ParentID  *SnapshotID
	FlushedAt time.Time
	Message   string
	// Metadata holds the commit properties (JSON-compatible values). Treat
	// it as read-only: what later calls return has the same map while the
	// repo info file does not change. The snapshots of a file that stores
	// their metadata once share the map too, and properties that it stores
	// once share their value. No writer stores them that way.
	Metadata map[string]any
}

// RepoStatus is the availability state recorded in the repo info file.
type RepoStatus struct {
	// Availability is "online", "read-only" or "offline".
	Availability string
	SetAt        time.Time
	Reason       string
}

// Update is one entry of the repository's operations log (spec v2).
type Update struct {
	// Kind is the update type, e.g. "NewCommit", "TagCreated", "BranchReset".
	Kind      string
	UpdatedAt time.Time
	// Name is the branch or tag the update refers to, if any.
	Name string
	// SnapshotID is the new snapshot for commits; zero otherwise.
	SnapshotID SnapshotID
	// PreviousSnapshotID is set for deletes, resets and amends.
	PreviousSnapshotID SnapshotID
	BackupPath         string
}

// RepoInfo is the decoded `repo` file: the single entry point of a spec v2
// repository holding refs, the snapshot graph, config and the ops log.
type RepoInfo struct {
	SpecVersion    int
	Implementation string
	Branches       map[string]SnapshotID
	Tags           map[string]SnapshotID
	DeletedTags    []string
	// Snapshots is sorted by id; parents are resolved into ParentID.
	Snapshots []SnapshotInfo
	Status    RepoStatus
	// Metadata is the repository-level user metadata.
	Metadata map[string]any
	// Config is the repository configuration as stored (decoded FlexBuffer).
	Config any
	// EnabledFeatureFlags / DisabledFeatureFlags are explicit overrides.
	EnabledFeatureFlags  []uint16
	DisabledFeatureFlags []uint16
	// Updates is the recent operations log, newest first.
	Updates []Update
	// RepoBeforeUpdates points at the previous repo file holding older updates.
	RepoBeforeUpdates string

	file []byte // what it was decoded from, if a read of the same can return it
}

func microsToTime(us uint64) time.Time {
	return time.UnixMicro(int64(us)).UTC()
}

func idFrom12(o *fbs.ObjectId12) SnapshotID {
	var id ObjectID12
	if o != nil {
		copy(id[:], o.Bytes())
	}
	return id
}

// A metadataDecoder decodes the strings and the metadata items of a snapshot
// or of a repo info file, and the paths of a transaction log's moves, in time
// and memory that the size of the file bounds: it decodes once a string or a
// vector that several offsets point at (see sharer), and what they point
// from shares what it decoded to.
type metadataDecoder struct {
	buf []byte
	sharer

	// names is how many names of metadata items are remembered before
	// sharing is set. Names are what the files of a writer share: upstream
	// has always written once the name that several items of a file have,
	// so that the names of a repo info file may count for more than the
	// file holds, as they do with 3 properties in each snapshot at some 40
	// bytes a name. A name that is remembered is not counted again, and
	// such a file is read without anything else being remembered. So many
	// names and no more, because a file in which each item has a name of
	// its own gains nothing from the map.
	names int

	// What the strings and vectors decoded to since sharing was set, by
	// where they start, and the names remembered before that.
	strings map[int]string
	values  map[int][]byte
	vectors map[int][]rawMetadataItem

	// What the items of a vector and the bytes of a value hold, by their
	// first element: a vector or a value that was remembered above is one
	// slice wherever it is held, and is turned into what it holds once too.
	held      map[*rawMetadataItem]map[string]any
	heldValue map[*byte]any
}

// newMetadataDecoder returns a decoder for the metadata of a file that
// remembers so many names of items from the start.
func newMetadataDecoder(buf []byte, names int) metadataDecoder {
	return metadataDecoder{buf: buf, sharer: sharerOf(buf), names: names}
}

// text decodes b, a string of the file. While the decoder remembers, it
// first asks at where the string starts, and hands out what it decoded to
// before if it has.
func (d *metadataDecoder) text(b []byte, at func() int) string {
	pos := -1
	if d.sharing {
		pos = at()
		if s, ok := d.strings[pos]; ok {
			return s
		}
	}
	s := string(b)
	if d.spend(len(s)) {
		remember(&d.strings, pos, s)
	}
	return s
}

// optional is text for a string that its table may lack.
func (d *metadataDecoder) optional(b []byte, at func() int) *string {
	if b == nil {
		return nil
	}
	s := d.text(b, at)
	return &s
}

// name decodes the name of a metadata item, which is text that may be
// remembered from the start.
func (d *metadataDecoder) name(it *fbs.MetadataItem) string {
	at := -1
	if d.sharing || d.names > 0 {
		at = it.NameAt()
		if s, ok := d.strings[at]; ok {
			return s
		}
	}
	s := string(it.Name())
	if d.spend(len(s)) || len(d.strings) < d.names {
		remember(&d.strings, at, s)
	}
	return s
}

func (d *metadataDecoder) value(it *fbs.MetadataItem) []byte {
	at := -1
	if d.sharing {
		at = it.ValueAt()
		if v, ok := d.values[at]; ok {
			return v
		}
	}
	// A value has no room to spare, so that appending to one that is shared
	// copies it; an empty one is nil.
	var v []byte
	if b := it.ValueBytes(); len(b) > 0 {
		v = make([]byte, len(b))
		copy(v, b)
	}
	if d.spend(len(v)) {
		remember(&d.values, at, v)
	}
	return v
}

// items decodes a vector of n metadata items, of which get reads one and
// which starts where at says.
func (d *metadataDecoder) items(n int, get func(*fbs.MetadataItem, int) bool, at func() int) []rawMetadataItem {
	pos := -1
	if d.sharing {
		pos = at()
		if items, ok := d.vectors[pos]; ok {
			return items
		}
	}
	out := make([]rawMetadataItem, vecLen(n, d.buf))
	var it fbs.MetadataItem
	for i := range out {
		get(&it, i)
		need(it.MissingRequired())
		out[i] = rawMetadataItem{name: d.name(&it), value: d.value(&it)}
	}
	if d.spend(4 * n) {
		remember(&d.vectors, pos, out)
	}
	return out
}

// decode turns metadata items into the values they hold, as a file of the
// spec version encodes them. While the decoder remembers, the items of a
// vector it handed out twice decode to one map, and a value that two items
// share to one value.
func (d *metadataDecoder) decode(items []rawMetadataItem, specVersion uint8) (map[string]any, error) {
	remembering := d.sharing && len(items) > 0
	if remembering {
		if md, ok := d.held[&items[0]]; ok {
			return md, nil
		}
	}
	decode := format.DecodeFlexBuffer
	if specVersion == 1 {
		decode = format.DecodeMsgpack
	}
	out := make(map[string]any, len(items))
	for _, it := range items {
		v, err := d.decodeValue(it.value, decode)
		if err != nil {
			return nil, fmt.Errorf("decoding metadata %q: %w", it.name, err)
		}
		out[it.name] = v
	}
	if remembering {
		if d.held == nil {
			d.held = make(map[*rawMetadataItem]map[string]any)
		}
		d.held[&items[0]] = out
	}
	return out, nil
}

func (d *metadataDecoder) decodeValue(value []byte, decode func([]byte) (any, error)) (any, error) {
	if !d.sharing || len(value) == 0 {
		return decode(value)
	}
	if v, ok := d.heldValue[&value[0]]; ok {
		return v, nil
	}
	v, err := decode(value)
	if err != nil {
		return nil, err
	}
	if d.heldValue == nil {
		d.heldValue = make(map[*byte]any)
	}
	d.heldValue[&value[0]] = v
	return v, nil
}

func deref(s *string) string {
	if s == nil {
		return ""
	}
	return *s
}

// parseRepoInfo decodes a `repo` file (header + compressed flatbuffer).
func parseRepoInfo(raw []byte, limit int64) (*RepoInfo, error) {
	h, doc, d, err := decodeRepoDoc(raw, false, limit)
	if err != nil {
		return nil, err
	}
	return d.info(h, doc)
}

// info turns the document that the decoder read, from a file with header h,
// into what readers get.
func (d *repoDecoder) info(h format.Header, doc *repoDoc) (info *RepoInfo, err error) {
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
		md, err := d.decode(s.metadata, 2)
		if err != nil {
			return nil, err
		}
		info.Snapshots[i] = SnapshotInfo{ID: s.id, ParentID: s.parent, FlushedAt: microsToTime(s.flushedAt), Message: s.message, Metadata: md}
	}
	if info.Metadata, err = d.decode(doc.metadata, 2); err != nil {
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

func availabilityName(a fbs.RepoAvailability) string {
	switch a {
	case fbs.RepoAvailabilityOnline:
		return "online"
	case fbs.RepoAvailabilityReadOnly:
		return "read-only"
	case fbs.RepoAvailabilityOffline:
		return "offline"
	}
	return fmt.Sprintf("unknown(%d)", a)
}

// clone returns a copy that a caller may change, but for the metadata of its
// snapshots (see SnapshotInfo.Metadata).
func (ri *RepoInfo) clone() *RepoInfo {
	c := *ri
	c.Branches, c.Tags, c.DeletedTags = maps.Clone(ri.Branches), maps.Clone(ri.Tags), slices.Clone(ri.DeletedTags)
	c.Snapshots, c.Updates = slices.Clone(ri.Snapshots), slices.Clone(ri.Updates)
	c.EnabledFeatureFlags, c.DisabledFeatureFlags = slices.Clone(ri.EnabledFeatureFlags), slices.Clone(ri.DisabledFeatureFlags)
	c.Metadata, _ = cloneValue(ri.Metadata).(map[string]any)
	c.Config = cloneValue(ri.Config)
	c.file = nil
	return &c
}

// cloneValue copies a value decoded from a FlexBuffer.
func cloneValue(v any) any {
	switch v := v.(type) {
	case map[string]any:
		m := maps.Clone(v)
		for k, e := range m {
			m[k] = cloneValue(e)
		}
		return m
	case []any:
		l := slices.Clone(v)
		for i, e := range l {
			l[i] = cloneValue(e)
		}
		return l
	}
	return v
}

// snapshot returns the info for id using binary search over the sorted list.
func (ri *RepoInfo) snapshot(id SnapshotID) (*SnapshotInfo, bool) {
	i, ok := slices.BinarySearchFunc(ri.Snapshots, id, func(s SnapshotInfo, id SnapshotID) int { return bytes.Compare(s.ID[:], id[:]) })
	if !ok {
		return nil, false
	}
	return &ri.Snapshots[i], true
}

// resolve returns the snapshot v selects in the file.
func (ri *RepoInfo) resolve(v Version) (SnapshotID, error) {
	return v.resolveIn(ri.Branches, ri.Tags, func(id SnapshotID) bool { _, ok := ri.snapshot(id); return ok })
}

// BranchNames returns the branch names in sorted order.
func (ri *RepoInfo) BranchNames() []string { return sortedKeys(ri.Branches) }

// TagNames returns the tag names in sorted order.
func (ri *RepoInfo) TagNames() []string { return sortedKeys(ri.Tags) }

func sortedKeys(m map[string]SnapshotID) []string {
	out := make([]string, 0, len(m))
	for k := range m {
		out = append(out, k)
	}
	sort.Strings(out)
	return out
}

// changedAt returns the time of the latest update.
func (ri *RepoInfo) changedAt() time.Time {
	if len(ri.Updates) == 0 {
		return time.Time{}
	}
	return ri.Updates[0].UpdatedAt
}

package icechunk

import (
	"bytes"
	"cmp"
	"fmt"
	"sort"
	"sync"
	"time"

	"github.com/solomonsealed/icechunk-go/internal/fbs"
	"github.com/solomonsealed/icechunk-go/internal/format"
)

// ChunkRefKind says where a chunk's bytes live.
type ChunkRefKind uint8

const (
	// InlineChunk bytes are stored in the manifest itself.
	InlineChunk ChunkRefKind = iota + 1
	// NativeChunk bytes live in the repository under chunks/.
	NativeChunk
	// VirtualChunk bytes live in an external object, addressed by URL.
	VirtualChunk
)

func (k ChunkRefKind) String() string {
	switch k {
	case InlineChunk:
		return "inline"
	case NativeChunk:
		return "native"
	case VirtualChunk:
		return "virtual"
	}
	return "unknown"
}

// ChunkRef locates the encoded bytes of one chunk.
type ChunkRef struct {
	Kind ChunkRefKind
	// Inline holds the chunk bytes for inline refs.
	Inline []byte
	// ID is the chunk file for native refs.
	ID ChunkID
	// Location is the absolute URL of the containing object for virtual refs.
	Location string
	// Offset and Length locate the chunk within its object (native, virtual).
	Offset, Length uint64
	// ETag, when set, must match the virtual object's current ETag.
	ETag string
	// LastModified, when non-zero, is the latest acceptable modification time
	// of the virtual object.
	LastModified time.Time
}

// Size returns the encoded size of the chunk in bytes.
func (c *ChunkRef) Size() uint64 {
	if c.Kind == InlineChunk {
		return uint64(len(c.Inline))
	}
	return c.Length
}

// Manifest is a decoded manifest file. Chunk refs are looked up by binary
// search directly in the flatbuffer; they are never materialized in bulk.
// They were checked for their required fields when the file was parsed, all
// of them.
type Manifest struct {
	header format.Header
	buf    []byte
	root   *fbs.Manifest
	id     ManifestID
	refs   int // the number of chunk refs, of all arrays

	dictOnce sync.Once
	dict     *format.DictDecoder
	dictErr  error
}

func parseManifest(raw []byte, limit int64) (m *Manifest, err error) {
	defer recoverFormat(&err)
	h, buf, err := format.Decode(raw, format.FileTypeManifest, limit)
	if err != nil {
		return nil, err
	}
	m = &Manifest{header: h, buf: buf, root: fbs.GetRootAsManifest(buf, 0)}
	whole(m.root.CheckRequired())
	m.id = idFrom12(m.root.Id(nil))
	var am fbs.ArrayManifest
	for i := range m.root.ArraysLength() {
		m.root.Arrays(&am, i)
		m.refs += am.RefsLength()
	}
	return m, nil
}

// ID returns the manifest id.
func (m *Manifest) ID() ManifestID { return m.id }

// arrayManifest finds the chunk refs of node.
func (m *Manifest) arrayManifest(node NodeID) (*fbs.ArrayManifest, bool) {
	n := m.root.ArraysLength()
	var am fbs.ArrayManifest
	i := sort.Search(n, func(i int) bool {
		m.root.Arrays(&am, i)
		return bytes.Compare(am.NodeId(nil).Bytes(), node[:]) >= 0
	})
	if i >= n {
		return nil, false
	}
	m.root.Arrays(&am, i)
	if !bytes.Equal(am.NodeId(nil).Bytes(), node[:]) {
		return nil, false
	}
	return &am, true
}

func compareIndex(ref *fbs.ChunkRef, coords []uint32) int {
	n := ref.IndexLength()
	for i := 0; i < n && i < len(coords); i++ {
		a, b := ref.Index(i), coords[i]
		if a != b {
			if a < b {
				return -1
			}
			return 1
		}
	}
	switch {
	case n < len(coords):
		return -1
	case n > len(coords):
		return 1
	}
	return 0
}

// lookup finds the chunk ref of node at coords.
func (m *Manifest) lookup(node NodeID, coords []uint32) (ref *ChunkRef, found bool, err error) {
	defer recoverFormat(&err)
	am, ok := m.arrayManifest(node)
	if !ok {
		return nil, false, nil
	}
	n := am.RefsLength()
	var cr fbs.ChunkRef
	i := sort.Search(n, func(i int) bool {
		am.Refs(&cr, i)
		return compareIndex(&cr, coords) >= 0
	})
	if i >= n {
		return nil, false, nil
	}
	am.Refs(&cr, i)
	if compareIndex(&cr, coords) != 0 {
		return nil, false, nil
	}
	ref, err = m.decodeRef(&cr)
	return ref, err == nil, err
}

// compareLead compares the first coordinates of ref with lead.
func compareLead(ref *fbs.ChunkRef, lead []uint32) int {
	for i := 0; i < len(lead) && i < ref.IndexLength(); i++ {
		if a := ref.Index(i); a != lead[i] {
			return cmp.Compare(a, lead[i])
		}
	}
	return 0
}

// forEach calls fn for every chunk ref of node, in coordinate order.
func (m *Manifest) forEach(node NodeID, fn func(coords []uint32, ref *ChunkRef) error) error {
	return m.forEachUnder(node, nil, fn)
}

// forEachUnder is forEach for the chunks whose first coordinates are lead,
// which it finds by binary search: refs are sorted by their coordinates.
func (m *Manifest) forEachUnder(node NodeID, lead []uint32, fn func(coords []uint32, ref *ChunkRef) error) error {
	am, i, err := m.firstUnder(node, lead)
	if err != nil || am == nil {
		return err
	}
	for ; ; i++ {
		coords, ref, err := m.refUnder(am, i, lead)
		if err != nil || ref == nil {
			return err
		}
		// Outside recoverFormat, because fn can be the body of a caller's loop.
		// If that panics, the file is not to blame.
		if err := fn(coords, ref); err != nil {
			return err
		}
	}
}

// firstUnder returns the refs of node, nil if it has none in m, and the index
// of the first whose coordinates begin with lead, if any do.
func (m *Manifest) firstUnder(node NodeID, lead []uint32) (am *fbs.ArrayManifest, first int, err error) {
	defer recoverFormat(&err)
	am, ok := m.arrayManifest(node)
	if !ok || len(lead) == 0 {
		return am, 0, nil
	}
	var cr fbs.ChunkRef
	return am, sort.Search(am.RefsLength(), func(i int) bool {
		am.Refs(&cr, i)
		return compareLead(&cr, lead) >= 0
	}), nil
}

// refUnder decodes ref i of am. The result is nil past the last one whose
// coordinates begin with lead.
func (m *Manifest) refUnder(am *fbs.ArrayManifest, i int, lead []uint32) (coords []uint32, ref *ChunkRef, err error) {
	defer recoverFormat(&err)
	var cr fbs.ChunkRef
	if i >= am.RefsLength() {
		return nil, nil, nil
	}
	am.Refs(&cr, i)
	if compareLead(&cr, lead) > 0 {
		return nil, nil, nil
	}
	coords = appendIndex(make([]uint32, 0, vecLen(cr.IndexLength(), m.buf)), &cr)
	ref, err = m.decodeRef(&cr)
	return coords, ref, err
}

// appendIndex appends the coordinates of cr to coords.
func appendIndex(coords []uint32, cr *fbs.ChunkRef) []uint32 {
	for d := range cr.IndexLength() {
		coords = append(coords, cr.Index(d))
	}
	return coords
}

func (m *Manifest) decodeRef(cr *fbs.ChunkRef) (*ChunkRef, error) {
	ref := &ChunkRef{}
	if err := m.decodeRefTo(ref, cr); err != nil {
		return nil, err
	}
	if ref.Kind == InlineChunk {
		ref.Inline = append([]byte{}, ref.Inline...)
	}
	return ref, nil
}

// decodeRefTo sets ref to what cr says, for a caller that decodes many in turn.
// The bytes of an inline chunk stay in the manifest and are read-only. Location
// keeps its string if cr has the same one, as chunks of one file do, and is left
// as it was if cr has none.
func (m *Manifest) decodeRefTo(ref *ChunkRef, cr *fbs.ChunkRef) error {
	*ref = ChunkRef{Offset: cr.Offset(), Length: cr.Length(), Location: ref.Location}
	var o fbs.ObjectId12
	if id := cr.ChunkId(&o); id != nil {
		ref.Kind, ref.ID = NativeChunk, idFrom12(id)
		return nil
	}
	if comp := cr.CompressedLocationBytes(); comp != nil {
		loc, err := m.decompressLocation(comp)
		if err != nil {
			return err
		}
		ref.Location = loc
	} else if loc := cr.Location(); loc != nil {
		if string(loc) != ref.Location {
			ref.Location = string(loc)
		}
	} else if inline := cr.InlineBytes(); inline != nil {
		ref.Kind, ref.Inline, ref.Offset, ref.Length = InlineChunk, inline, 0, 0
		return nil
	} else {
		return fmt.Errorf("%w: chunk ref is neither inline, native nor virtual", ErrFormat)
	}
	ref.Kind = VirtualChunk
	if etag := cr.ChecksumEtag(); etag != nil {
		ref.ETag = string(etag)
	} else if lm := cr.ChecksumLastModified(); lm > 0 {
		ref.LastModified = time.Unix(int64(lm), 0).UTC()
	}
	return nil
}

// compressionZstdDict is Manifest.compression_algorithm for dictionary zstd.
const compressionZstdDict = 1

func (m *Manifest) decompressLocation(comp []byte) (string, error) {
	m.dictOnce.Do(func() {
		dict := m.root.LocationDictionaryBytes()
		if m.root.CompressionAlgorithm() != compressionZstdDict || dict == nil {
			m.dictErr = fmt.Errorf("%w: manifest has compressed virtual locations but no location dictionary", ErrFormat)
			return
		}
		m.dict, m.dictErr = format.NewDictDecoder(dict)
	})
	if m.dictErr != nil {
		return "", m.dictErr
	}
	location, err := m.dict.Decode(comp)
	if err != nil {
		return "", fmt.Errorf("%w: decompressing virtual chunk location: %v", ErrFormat, err)
	}
	return location, nil
}

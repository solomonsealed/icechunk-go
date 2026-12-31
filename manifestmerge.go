package icechunk

import (
	"slices"

	flatbuffers "github.com/google/flatbuffers/go"

	"github.com/solomonsealed/icechunk-go/internal/fbs"
	"github.com/solomonsealed/icechunk-go/internal/format"
)

// newManifest is what a commit puts in one new manifest: chunks that the
// session wrote, and refs of the manifests that it replaces.
type newManifest struct {
	edits []chunkEntry
	runs  []*refRun
}

// refRun is the refs that one manifest passes on to a new one. It holds only
// where they are, in 4 bytes each, and decodes one of them at a time. A ChunkRef
// for each would take several times the size of the manifest.
type refRun struct {
	m    *Manifest
	am   *fbs.ArrayManifest
	refs []int32 // the indices in am of those that are left, by coordinates

	// The ref that goes next.
	coords []uint32
	ref    ChunkRef
}

// next moves on to the next ref. ok is false if there is none.
func (r *refRun) next() (ok bool, err error) {
	defer recoverFormat(&err)
	if len(r.refs) == 0 {
		return false, nil
	}
	var cr fbs.ChunkRef
	r.am.Refs(&cr, int(r.refs[0]))
	r.refs = r.refs[1:]
	r.coords = appendIndex(r.coords[:0], &cr)
	return true, r.m.decodeRefTo(&r.ref, &cr)
}

// sort puts the refs in the order of their coordinates.
func (r *refRun) sort() {
	var x, y fbs.ChunkRef
	var a, b []uint32
	slices.SortStableFunc(r.refs, func(i, j int32) int {
		r.am.Refs(&x, int(i))
		r.am.Refs(&y, int(j))
		a, b = appendIndex(a[:0], &x), appendIndex(b[:0], &y)
		return compareCoords(a, b)
	})
}

// len returns the number of chunks.
func (nm *newManifest) len() int {
	n := len(nm.edits)
	for _, r := range nm.runs {
		n += len(r.refs)
	}
	return n
}

// file makes the manifest of array n, or nil if it has no chunk.
func (nm *newManifest) file(n *Node) (*manifestFile, error) {
	if nm.len() == 0 {
		return nil, nil
	}
	m := &manifestFile{id: randomID12(), path: n.Path, refs: nm.len()}
	var err error
	m.data, m.extents, err = nm.encode(m.id, n.ID)
	return m, err
}

// encode writes the manifest, with its chunks in the order of their
// coordinates, and returns the box around them. There has to be at least one,
// and none twice. Locations are stored uncompressed. It uses nm up.
func (nm *newManifest) encode(id ManifestID, node NodeID) (file []byte, extents []ChunkRange, err error) {
	// A buffer of about the right size: the builder doubles one that is too
	// small.
	size := 1024
	for _, e := range nm.edits {
		size += 48 + 4*len(e.coords) + len(e.ref.Inline) + len(e.ref.Location) + len(e.ref.ETag)
	}
	for _, r := range nm.runs {
		size += int(int64(len(r.m.buf)) * int64(len(r.refs)) / max(int64(r.m.refs), 1))
	}
	b := flatbuffers.NewBuilder(size)
	refs := make([]flatbuffers.UOffsetT, 0, nm.len())
	add := func(coords []uint32, ref *ChunkRef) {
		if extents == nil {
			extents = make([]ChunkRange, len(coords))
			for d := range extents {
				extents[d] = ChunkRange{From: ^uint32(0)}
			}
		}
		for d, c := range coords {
			extents[d] = ChunkRange{From: min(extents[d].From, c), To: max(extents[d].To, c+1)}
		}
		refs = append(refs, encodeRef(b, coords, ref))
	}

	// The runs are kept in the order of the refs that go next.
	byCoords := func(r, s *refRun) int { return compareCoords(r.coords, s.coords) }
	edits, runs := nm.edits, nm.runs
	slices.SortFunc(edits, func(e, f chunkEntry) int { return compareCoords(e.coords, f.coords) })
	for _, r := range runs {
		if _, err := r.next(); err != nil {
			return nil, nil, err
		}
	}
	slices.SortFunc(runs, byCoords)
	for len(runs) > 0 {
		r := runs[0]
		for len(edits) > 0 && compareCoords(edits[0].coords, r.coords) < 0 {
			add(edits[0].coords, edits[0].ref)
			edits = edits[1:]
		}
		add(r.coords, &r.ref)
		more, err := r.next()
		if err != nil {
			return nil, nil, err
		}
		if !more {
			runs = runs[1:]
			continue
		}
		i, _ := slices.BinarySearchFunc(runs[1:], r, byCoords)
		copy(runs, runs[1:i+1])
		runs[i] = r
	}
	for _, e := range edits {
		add(e.coords, e.ref)
	}

	refsVec := offsetVector(b, refs)
	fbs.ArrayManifestStart(b)
	fbs.ArrayManifestAddNodeId(b, createID8(b, node))
	fbs.ArrayManifestAddRefs(b, refsVec)
	arrays := offsetVector(b, []flatbuffers.UOffsetT{fbs.ArrayManifestEnd(b)})
	fbs.ManifestStart(b)
	fbs.ManifestAddId(b, createID12(b, id))
	fbs.ManifestAddArrays(b, arrays)
	fbs.ManifestAddCompressionAlgorithm(b, 0) // locations stored as plain strings
	b.FinishWithFileIdentifier(fbs.ManifestEnd(b), fileIdentifier)
	file, err = format.Encode(format.FileTypeManifest, writeSpecVersion, b.FinishedBytes())
	return file, extents, err
}

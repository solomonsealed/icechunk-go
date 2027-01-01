package icechunk

import (
	"bytes"
	"cmp"
	"context"
	"fmt"
	"maps"
	"math/rand/v2"
	"os"
	"reflect"
	"slices"
	"strings"
	"testing"
	"time"

	flatbuffers "github.com/google/flatbuffers/go"
	"github.com/klauspost/compress/zstd"

	"github.com/solomonsealed/icechunk-go/internal/fbs"
	"github.com/solomonsealed/icechunk-go/internal/format"
	"github.com/solomonsealed/icechunk-go/storage"
)

// randomManifest is a manifest of the arrays nodes with chunks of every kind at
// coords, in that order. Some locations are compressed, as upstream does, by enc
// with the dictionary dict, and some refs have a checksum that this writer omits.
func randomManifest(t *testing.T, rnd *rand.Rand, enc *zstd.Encoder, dict []byte, nodes []NodeID, coords [][]uint32) *Manifest {
	t.Helper()
	b := flatbuffers.NewBuilder(1024)
	var arrays []flatbuffers.UOffsetT
	want := map[NodeID][]*ChunkRef{} // what the refs decode to
	for _, node := range nodes {
		var refs []flatbuffers.UOffsetT
		for _, c := range coords {
			offset, length := rnd.Uint64N(1<<40), rnd.Uint64N(1<<20)
			ref := &ChunkRef{Kind: VirtualChunk, Offset: offset, Length: length}
			location := fmt.Sprintf("s3://bucket/prefix/file-%010d.nc", rnd.IntN(3))
			kind := rnd.IntN(4)
			index := u32Vector(b, c)
			var data, etag flatbuffers.UOffsetT
			switch kind {
			case 0:
				ref = &ChunkRef{Kind: InlineChunk, Inline: []byte(location)[:rnd.IntN(5)]}
				data = b.CreateByteVector(ref.Inline)
			case 1:
				ref.Location = location
				data = b.CreateString(location)
			case 2:
				ref.Location = location
				data = b.CreateByteVector(enc.EncodeAll([]byte(location), nil))
			case 3:
				ref.Kind, ref.ID = NativeChunk, randomID12()
			}
			checksum := rnd.IntN(4) // an ETag that is empty, one that is not, or none
			if checksum < 2 {
				etag = b.CreateString([]string{"", "etag"}[checksum])
			}
			fbs.ChunkRefStart(b)
			fbs.ChunkRefAddIndex(b, index)
			switch kind {
			case 0:
				fbs.ChunkRefAddInline(b, data)
			case 1:
				fbs.ChunkRefAddLocation(b, data)
			case 2:
				fbs.ChunkRefAddCompressedLocation(b, data)
			case 3:
				fbs.ChunkRefAddChunkId(b, createID12(b, ref.ID))
			}
			fbs.ChunkRefAddOffset(b, offset)
			fbs.ChunkRefAddLength(b, length)
			if checksum < 2 {
				fbs.ChunkRefAddChecksumEtag(b, etag)
			}
			if checksum%2 == 0 {
				fbs.ChunkRefAddChecksumLastModified(b, 1_700_000_000)
			}
			if ref.Kind == VirtualChunk && checksum == 1 {
				ref.ETag = "etag"
			} else if ref.Kind == VirtualChunk && checksum == 2 {
				ref.LastModified = time.Unix(1_700_000_000, 0).UTC()
			}
			want[node] = append(want[node], ref)
			refs = append(refs, fbs.ChunkRefEnd(b))
		}
		vec := offsetVector(b, refs)
		fbs.ArrayManifestStart(b)
		fbs.ArrayManifestAddNodeId(b, createID8(b, node))
		fbs.ArrayManifestAddRefs(b, vec)
		arrays = append(arrays, fbs.ArrayManifestEnd(b))
	}
	vec := offsetVector(b, arrays)
	dictionary := b.CreateByteVector(dict)
	fbs.ManifestStart(b)
	fbs.ManifestAddId(b, createID12(b, randomID12()))
	fbs.ManifestAddArrays(b, vec)
	fbs.ManifestAddLocationDictionary(b, dictionary)
	fbs.ManifestAddCompressionAlgorithm(b, compressionZstdDict)
	b.FinishWithFileIdentifier(fbs.ManifestEnd(b), fileIdentifier)
	m, err := parseManifest(stored(t, format.FileTypeManifest, writeSpecVersion, b.FinishedBytes()), 0)
	if err != nil {
		t.Fatal(err)
	}
	for _, node := range nodes {
		i := 0
		err := m.forEach(node, func(_ []uint32, ref *ChunkRef) error {
			if !reflect.DeepEqual(ref, want[node][i]) {
				t.Fatalf("a ref decodes to %+v, want %+v", ref, want[node][i])
			}
			i++
			return nil
		})
		if err != nil || i != len(coords) {
			t.Fatalf("%d refs of %d, %v", i, len(coords), err)
		}
	}
	return m
}

// The refs that a commit copies from old manifests to new ones without decoding
// them all are the same as if it did: for any manifests, also of several arrays
// or out of order, and any splits, edits and shape, the new manifests are those
// that sorting the decoded refs gives.
func TestSplitManifests(t *testing.T) {
	type written struct {
		file    []byte
		refs    int
		extents []ChunkRange
	}
	dict := []byte("s3://bucket/prefix/file-0123456789.nc")
	enc, err := zstd.NewWriter(nil, zstd.WithEncoderDictRaw(0, dict), zstd.WithEncoderConcurrency(1))
	if err != nil {
		t.Fatal(err)
	}
	defer enc.Close()
	for seed := range uint64(200) {
		rnd := rand.New(rand.NewPCG(seed, 117))
		nd := rnd.IntN(4)
		shape := make([]DimensionShape, nd)
		var dims []any        // the rules of the splits
		all := [][]uint32{{}} // the chunks of a grid that is larger than the array
		for d := range nd {
			shape[d].NumChunks = uint32(1 + rnd.IntN(6))
			if size := rnd.IntN(4); size > 0 {
				dims = append(dims, map[string]any{"condition": map[string]any{"Axis": int64(d)}, "num_chunks": int64(size)})
			}
			var longer [][]uint32
			for _, c := range all {
				for i := range shape[d].NumChunks + 1 {
					longer = append(longer, append(slices.Clone(c), i))
				}
			}
			all = longer
		}
		n := &Node{ID: NodeID{2}, Path: "/a", Type: ArrayNode, Array: &ArrayInfo{Shape: shape}}

		// Each chunk is in one of a few manifests, or in none.
		at := make([][][]uint32, 1+rnd.IntN(4))
		edits := map[string]chunkEntry{}
		for _, c := range all {
			if i := rnd.IntN(len(at) + 1); i < len(at) {
				at[i] = append(at[i], c)
			}
			if rnd.IntN(6) == 0 {
				e := chunkEntry{coords: c}
				if rnd.IntN(3) > 0 {
					e.ref = &ChunkRef{Kind: InlineChunk, Inline: []byte{byte(len(edits))}}
				}
				edits[coordsKey(c)] = e
			}
		}
		var manifests []*Manifest
		for i, coords := range at {
			if rnd.IntN(5) == 0 {
				rnd.Shuffle(len(coords), func(i, j int) { coords[i], coords[j] = coords[j], coords[i] })
			}
			manifests = append(manifests, randomManifest(t, rnd, enc, dict, []NodeID{{1}, {2}, {3}}[rnd.IntN(2):], coords))
			ref := ManifestRef{ID: ManifestID{byte(i)}}
			for d := range nd {
				ref.Extents = append(ref.Extents, ChunkRange{uint32(rnd.IntN(2)), shape[d].NumChunks + 1})
			}
			n.Array.Manifests = append(n.Array.Manifests, ref)
		}
		if rnd.IntN(4) == 0 {
			clear(edits)
		}
		s := &Session{config: map[string]any{"manifest": map[string]any{"splitting": map[string]any{"split_sizes": []any{[]any{"any_array", dims}}}}}}
		as, err := s.splitArray(n, edits, rnd.IntN(3) == 0)
		if err != nil {
			t.Fatal(err)
		}

		var got []written
		kept := func(i int) bool { return as.keeps(n.Array.Manifests[i]) } // of an array without dimensions
		taken := -1
		_, err = as.splitManifests(n, func() (*Manifest, error) {
			for taken++; kept(taken); taken++ {
			}
			return manifests[taken], nil
		}, func(ManifestRef) error { return nil }, func(_ *Node, nm *newManifest) (ManifestRef, error) {
			refs := nm.len()
			file, extents, err := nm.encode(ManifestID{9}, n.ID)
			got = append(got, written{file, refs, extents})
			return ManifestRef{}, err
		})
		if err != nil {
			t.Fatal(err)
		}

		// What decoding every ref gives.
		type part struct {
			split    string
			manifest int
		}
		parts := map[part][]chunkEntry{}
		split := func(coords []uint32) string { return string(as.appendKey(nil, coords)) }
		for _, e := range edits {
			if e.ref != nil && n.Array.validChunkCoord(e.coords) {
				p := part{split(e.coords), -1}
				parts[p] = append(parts[p], e)
			}
		}
		for i, m := range manifests {
			if kept(i) {
				continue
			}
			err := m.forEach(n.ID, func(coords []uint32, ref *ChunkRef) error {
				p := part{split(coords), i}
				if _, edited := edits[coordsKey(coords)]; edited || !n.Array.Manifests[i].contains(coords) || !n.Array.validChunkCoord(coords) {
					return nil
				}
				if as.isDirty(p.split) {
					p.manifest = -1 // one for all chunks of the split
				}
				parts[p] = append(parts[p], chunkEntry{coords, ref})
				return nil
			})
			if err != nil {
				t.Fatal(err)
			}
		}
		var want []written
		for _, p := range slices.SortedFunc(maps.Keys(parts), func(p, q part) int {
			return cmp.Or(cmp.Compare(min(p.manifest, 0), min(q.manifest, 0)), strings.Compare(p.split, q.split), cmp.Compare(p.manifest, q.manifest))
		}) {
			file, extents, err := (&newManifest{edits: parts[p]}).encode(ManifestID{9}, n.ID)
			if err != nil {
				t.Fatal(err)
			}
			want = append(want, written{file, len(parts[p]), extents})
		}
		if !slices.EqualFunc(got, want, func(a, b written) bool {
			return a.refs == b.refs && slices.Equal(a.extents, b.extents) && bytes.Equal(a.file, b.file)
		}) {
			t.Fatalf("seed %d: the %d new manifests are not the %d that decoded refs give", seed, len(got), len(want))
		}
	}
}

// A commit over a manifest that icechunk-python wrote, with compressed virtual
// locations, keeps every ref that it does not change, and so does the next one,
// over a manifest with chunks of every kind.
func TestCommitKeepsRefs(t *testing.T) {
	ctx := context.Background()
	local := storage.NewLocal("testdata/generated/virtual-v2")
	keys, err := local.List(ctx, "")
	if err != nil || len(keys) == 0 {
		t.Skip(os.ErrNotExist)
	}
	objects := map[string][]byte{}
	for _, key := range keys {
		if objects[key], err = local.Get(ctx, key, nil); err != nil {
			t.Fatal(err)
		}
	}
	st := storage.NewMemory(objects)
	refs := func() map[string]*ChunkRef {
		t.Helper()
		repo, err := Open(ctx, st, nil)
		if err != nil {
			t.Fatal(err)
		}
		s, err := repo.ReadonlySession(ctx, AtBranch("main"))
		if err != nil {
			t.Fatal(err)
		}
		all := map[string]*ChunkRef{}
		for e, err := range s.ChunkRefs(ctx, "/virtual") {
			if err != nil {
				t.Fatal(err)
			}
			all[fmt.Sprint(e.Coords)] = e.Ref
		}
		return all
	}
	want := refs()
	if len(want) != 2000 {
		t.Fatalf("the fixture has %d chunks", len(want))
	}
	repo, err := Open(ctx, st, nil)
	if err != nil {
		t.Fatal(err)
	}
	for _, at := range []uint32{0, 700, 1500} {
		s, err := repo.WritableSession(ctx, "main")
		if err != nil {
			t.Fatal(err)
		}
		if err := s.SetChunk(ctx, "/virtual", []uint32{at}, []byte("inline")); err != nil {
			t.Fatal(err)
		}
		if err := s.SetChunk(ctx, "/virtual", []uint32{at + 1}, make([]byte, 600)); err != nil {
			t.Fatal(err)
		}
		if err := s.DeleteChunk(ctx, "/virtual", []uint32{at + 2}); err != nil {
			t.Fatal(err)
		}
		if err := s.SetVirtualRef(ctx, "/virtual", []uint32{at + 3}, VirtualRef{Location: "s3://bucket/other", Offset: 1, Length: 2, ETag: "etag"}); err != nil {
			t.Fatal(err)
		}
		for i := range uint32(4) {
			key := fmt.Sprint([]uint32{at + i})
			if want[key], err = s.ChunkRef(ctx, "/virtual", []uint32{at + i}); err != nil {
				t.Fatal(err)
			}
		}
		delete(want, fmt.Sprint([]uint32{at + 2}))
		if _, err := s.Commit(ctx, "four chunks", nil); err != nil {
			t.Fatal(err)
		}
		if got := refs(); !reflect.DeepEqual(got, want) {
			t.Errorf("after the commit at %d there are %d chunks, want %d, or some differ", at, len(got), len(want))
		}
	}
}

// Changing one chunk takes the same number of allocations however many others
// its manifest has. Each ref took four, and 476 bytes of the heap (#117).
func TestCommitCost(t *testing.T) {
	ctx := context.Background()
	cost := func(chunks int) float64 {
		repo, err := Create(ctx, storage.NewMemory(nil), nil)
		if err != nil {
			t.Fatal(err)
		}
		_, err = repo.Transaction(ctx, "main", "chunks", func(s *Session) error {
			if err := s.SetMetadata(ctx, "/a", flagArray(2*chunks)); err != nil {
				return err
			}
			for i := range uint32(chunks) {
				err := s.SetChunk(ctx, "/a", []uint32{i}, []byte("inline"))
				if i%2 == 1 {
					err = s.SetVirtualRef(ctx, "/a", []uint32{i}, VirtualRef{Location: "s3://bucket/key", Offset: uint64(8 * i), Length: 8})
				}
				if err != nil {
					return err
				}
			}
			return nil
		}, nil)
		if err != nil {
			t.Fatal(err)
		}
		return testing.AllocsPerRun(3, func() {
			_, err := repo.Transaction(ctx, "main", "one chunk", func(s *Session) error {
				return s.SetChunk(ctx, "/a", []uint32{7}, []byte("other"))
			}, nil)
			if err != nil {
				t.Error(err)
			}
		})
	}
	if few, many := cost(100), cost(5000); many > few+100 {
		t.Errorf("a commit of one chunk makes %.0f allocations among 100, and %.0f among 5,000", few, many)
	}
}

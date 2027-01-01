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
// that sorting the decoded refs gives. So they are after a rebase onto other
// manifests, though only those that take refs from them are made again.
func TestSplitManifests(t *testing.T) {
	dict := []byte("s3://bucket/prefix/file-0123456789.nc")
	enc, err := zstd.NewWriter(nil, zstd.WithEncoderDictRaw(0, dict), zstd.WithEncoderConcurrency(1))
	if err != nil {
		t.Fatal(err)
	}
	defer enc.Close()
	reused, made := 0, 0
	for seed := range uint64(200) {
		rnd := rand.New(rand.NewPCG(seed, 117))
		nd := rnd.IntN(4)
		splits := manifestSplits{size: make([]uint32, nd), shape: make([]DimensionShape, nd)}
		all := [][]uint32{{}} // the chunks of a grid that is larger than the array
		for d := range nd {
			splits.shape[d].NumChunks = uint32(1 + rnd.IntN(6))
			splits.size[d] = uint32(rnd.IntN(4))
			var longer [][]uint32
			for _, c := range all {
				for i := range splits.shape[d].NumChunks + 1 {
					longer = append(longer, append(slices.Clone(c), i))
				}
			}
			all = longer
		}
		split := func(coords []uint32) string { return string(splits.appendKey(nil, coords)) }
		n := &Node{ID: NodeID{2}, Path: "/a", Type: ArrayNode, Array: &ArrayInfo{Shape: splits.shape}}
		edits := map[string]chunkEntry{}
		if rnd.IntN(4) > 0 {
			for _, c := range all {
				if rnd.IntN(6) == 0 {
					e := chunkEntry{coords: c}
					if rnd.IntN(3) > 0 {
						e.ref = &ChunkRef{Kind: InlineChunk, Inline: []byte{byte(len(edits))}}
					}
					edits[coordsKey(c)] = e
				}
			}
		}

		// The manifests of the array. No chunk is in two of them. Some hold
		// chunks of one split only, and the others lie across splits.
		type manifest struct {
			ref    ManifestRef
			m      *Manifest
			coords [][]uint32
		}
		var manifests []manifest
		add := func() {
			at := all[rnd.IntN(len(all))]
			within := rnd.IntN(3) > 0 && n.Array.validChunkCoord(at)
			var m manifest
			for _, c := range all {
				taken := slices.ContainsFunc(manifests, func(m manifest) bool {
					return slices.ContainsFunc(m.coords, func(o []uint32) bool { return slices.Equal(c, o) })
				})
				if !taken && rnd.IntN(3) > 0 && (!within || n.Array.validChunkCoord(c) && split(c) == split(at)) {
					m.coords = append(m.coords, c)
				}
			}
			if len(m.coords) == 0 {
				return
			}
			m.ref.ID = randomID12()
			for d := range nd {
				r := ChunkRange{uint32(rnd.IntN(2)), splits.shape[d].NumChunks + 1} // leaves out chunks, and is beyond the grid
				if within {
					r = ChunkRange{at[d], at[d] + 1}
					for _, c := range m.coords {
						r = ChunkRange{min(r.From, c[d]), max(r.To, c[d]+1)}
					}
				}
				m.ref.Extents = append(m.ref.Extents, r)
			}
			coords := slices.Clone(m.coords)
			if rnd.IntN(5) == 0 {
				rnd.Shuffle(len(coords), func(i, j int) { coords[i], coords[j] = coords[j], coords[i] })
			}
			m.m = randomManifest(t, rnd, enc, dict, []NodeID{{1}, {2}, {3}}[rnd.IntN(2):], coords)
			if rnd.IntN(9) == 0 {
				m.m.refs = 0 // it only says how large a buffer to begin with
			}
			manifests = append(manifests, m)
		}
		for range 1 + rnd.IntN(6) {
			add()
		}

		as := splitArray(n, splits, edits, rnd.IntN(4) == 0)
		before := map[string]*manifestFile{} // the new manifests of the last attempt, by what they were made from
		for attempt := range 4 {
			if attempt > 0 && as.rewrite {
				break // no rebase then
			}
			same := attempt > 0 && (len(manifests) == 0 || rnd.IntN(3) == 0)
			if attempt > 0 && !same { // another commit replaces one
				i := rnd.IntN(len(manifests))
				manifests = slices.Delete(manifests, i, i+1)
				add()
			}
			n.Array.Manifests = nil
			for _, m := range manifests {
				n.Array.Manifests = append(n.Array.Manifests, m.ref)
			}
			as.onto(n.Array)
			next := 0
			var got []*manifestFile
			_, err := as.splitManifests(n, func() (*Manifest, error) {
				for next++; !as.reads(manifests[next-1].ref); next++ {
				}
				return manifests[next-1].m, nil
			}, func(ManifestRef) error { return nil }, func(m *manifestFile) ManifestRef {
				got = append(got, m)
				return ManifestRef{}
			})
			if err != nil {
				t.Fatal(err)
			}
			if same && next > 0 {
				t.Errorf("seed %d, attempt %d: manifests are read again, though they are the same", seed, attempt)
			}

			// What decoding every ref gives.
			type part struct {
				split    string
				manifest int
			}
			parts := map[part][]chunkEntry{}
			for _, e := range edits {
				if e.ref != nil && n.Array.validChunkCoord(e.coords) {
					p := part{split(e.coords), -1}
					parts[p] = append(parts[p], e)
				}
			}
			across, inside := "", map[string]string{}
			for i, m := range manifests {
				k, ok := as.within(m.ref.Extents)
				if !ok {
					across += m.ref.ID.String()
				} else if !as.isDirty(k) {
					continue // it is kept
				}
				inside[k] += m.ref.ID.String()
				err := m.m.forEach(n.ID, func(coords []uint32, ref *ChunkRef) error {
					p := part{split(coords), i}
					if _, edited := edits[coordsKey(coords)]; edited || !m.ref.contains(coords) || !n.Array.validChunkCoord(coords) {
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
			if len(got) != len(parts) {
				t.Fatalf("seed %d, attempt %d: %d new manifests, want %d", seed, attempt, len(got), len(parts))
			}
			after := map[string]*manifestFile{}
			for i, p := range slices.SortedFunc(maps.Keys(parts), func(p, q part) int {
				return cmp.Or(cmp.Compare(min(p.manifest, 0), min(q.manifest, 0)), strings.Compare(p.split, q.split), cmp.Compare(p.manifest, q.manifest))
			}) {
				file, extents, err := (&newManifest{edits: parts[p]}).encode(got[i].id, n.ID)
				if err != nil {
					t.Fatal(err)
				}
				if got[i].refs != len(parts[p]) || !slices.Equal(got[i].extents, extents) || !bytes.Equal(got[i].data, file) {
					t.Fatalf("seed %d, attempt %d: new manifest %d is not the one that decoded refs give", seed, attempt, i)
				}
				from := fmt.Sprintf("%x across %s: ", p.split, across)
				if p.manifest < 0 {
					from += "all, with " + inside[p.split]
				} else {
					from += "part of " + manifests[p.manifest].ref.ID.String()
				}
				if m := before[from]; m == got[i] {
					reused++
				} else if m != nil {
					t.Errorf("seed %d, attempt %d: new manifest %d is made again from the same manifests", seed, attempt, i)
				} else {
					made++
				}
				after[from] = got[i]
			}
			before = after
		}
	}
	if t.Logf("%d new manifests used again, %d made", reused, made); min(reused, made) < 300 {
		t.Error("too few")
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

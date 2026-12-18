package bench

import (
	"context"
	"errors"
	"fmt"
	"sync"
	"testing"
	"time"

	icechunk "github.com/solomonsealed/icechunk-go"
	"github.com/solomonsealed/icechunk-go/icezarr"
	"github.com/solomonsealed/icechunk-go/storage/httpstore"
	zarr "github.com/solomonsealed/zarr-go"
)

// httpLatency is how long the HTTP storage of cold reads takes to answer
// each request.
const httpLatency = 5 * time.Millisecond

// rawArray is the zarr.json of an uncompressed little-endian int32 array,
// so that any 4*n bytes are a valid chunk of n elements.
func rawArray(shape, chunks [2]int) []byte {
	return fmt.Appendf(nil, `{"zarr_format":3,"node_type":"array","shape":[%d,%d],"data_type":"int32",
		"chunk_grid":{"name":"regular","configuration":{"chunk_shape":[%d,%d]}},
		"chunk_key_encoding":{"name":"default","configuration":{"separator":"/"}},
		"fill_value":0,"codecs":[{"name":"bytes","configuration":{"endian":"little"}}],"attributes":{}}`,
		shape[0], shape[1], chunks[0], chunks[1])
}

func must(b *testing.B, err error) {
	b.Helper()
	if err != nil {
		b.Fatal(err)
	}
}

// create makes a repository on st, splitting every dimension of every
// array into runs of split chunks (none if split is 0).
func create(b *testing.B, st *counted, split uint32) *icechunk.Repository {
	b.Helper()
	cfg := &icechunk.RepositoryConfig{}
	if split > 0 {
		cfg.ManifestSplitting = []icechunk.SplitRule{{
			Arrays: icechunk.AnyArray(),
			Dims:   []icechunk.DimSplit{{Dim: icechunk.AnyDim(), NumChunks: split}},
		}}
	}
	repo, err := icechunk.CreateWithConfig(context.Background(), st, nil, cfg)
	must(b, err)
	return repo
}

// fill commits a raw int32 array at /a with chunkBytes bytes in each of its
// chunks: inline in the manifest up to 512 bytes, objects of their own
// above.
func fill(b *testing.B, repo *icechunk.Repository, shape, chunks [2]int, chunkBytes int) {
	b.Helper()
	ctx := context.Background()
	s, err := repo.WritableSession(ctx, "main")
	must(b, err)
	must(b, s.CreateNode(ctx, "/a", rawArray(shape, chunks)))
	data := make([]byte, chunkBytes)
	for i := range data {
		data[i] = byte(i)
	}
	for i := range shape[0] / chunks[0] {
		for j := range shape[1] / chunks[1] {
			must(b, s.SetChunk(ctx, "/a", []uint32{uint32(i), uint32(j)}, data))
		}
	}
	_, err = s.Commit(ctx, "fill", nil)
	must(b, err)
}

// floats is a region of noisy values, which compress little, so that
// chunks are stored as objects of their own rather than inline.
func floats(b *testing.B, rows, cols int) *zarr.NDArray {
	b.Helper()
	v := make([]float32, rows*cols)
	for i := range v {
		v[i] = float32(uint32(i)*2654435761>>8) / (1 << 24)
	}
	nd, err := zarr.FromSlice([]uint64{uint64(rows), uint64(cols)}, v)
	must(b, err)
	return nd
}

// BenchmarkOpen opens a repository and resolves its main branch to a
// session, as history and the number of tags grow. Each operation opens
// the repository anew, with nothing cached.
func BenchmarkOpen(b *testing.B) {
	ctx := context.Background()
	for _, commits := range []int{10, 100, 1000} {
		st := newCounted()
		repo := create(b, st, 0)
		for i := range commits {
			s, err := repo.WritableSession(ctx, "main")
			must(b, err)
			_, err = s.Commit(ctx, fmt.Sprint("commit ", i), &icechunk.CommitOptions{AllowEmpty: true})
			must(b, err)
		}
		tip, err := repo.LookupBranch(ctx, "main")
		must(b, err)
		tagged := 0
		for _, tags := range []int{0, 100, 1000} {
			for ; tagged < tags; tagged++ {
				must(b, repo.CreateTag(ctx, fmt.Sprint("t", tagged), tip))
			}
			b.Run(fmt.Sprintf("commits=%d/tags=%d", commits, tags), func(b *testing.B) {
				st.reset()
				b.ReportAllocs()
				for b.Loop() {
					repo, err := icechunk.Open(ctx, st, nil)
					must(b, err)
					_, err = repo.ReadonlySession(ctx, icechunk.AtBranch("main"))
					must(b, err)
				}
				st.report(b)
			})
		}
	}
}

// BenchmarkReadShard reads 3 × 3 values of a 2048 × 2048 float32 array
// stored in shards of 1024 × 1024, with inner chunks of 32 × 32, through
// HTTP storage that answers each request after httpLatency. Cold, each
// operation opens the repository, a session and the array anew; warm, it
// reads again through the same array.
func BenchmarkReadShard(b *testing.B) {
	ctx := context.Background()
	st := newCounted()
	repo := create(b, st, 0)
	s, err := repo.WritableSession(ctx, "main")
	must(b, err)
	arr, err := icezarr.CreateArray(ctx, s, "a", zarr.ArraySpec{
		Shape: []uint64{2048, 2048}, ChunkShape: []uint64{32, 32}, ShardShape: []uint64{1024, 1024},
		DataType: "float32",
	}, nil)
	must(b, err)
	must(b, arr.Write(ctx, []uint64{0, 0}, floats(b, 2048, 2048)))
	_, err = s.Commit(ctx, "shards", nil)
	must(b, err)

	url, served := serve(b, st.mem, httpLatency)
	start, count := []uint64{1500, 1500}, []uint64{3, 3}
	read := func(b *testing.B) *zarr.Array {
		repo, err := icechunk.Open(ctx, httpstore.New(url, nil), nil)
		must(b, err)
		s, err := repo.ReadonlySession(ctx, icechunk.AtBranch("main"))
		must(b, err)
		arr, err := icezarr.OpenArray(ctx, s, "a", nil)
		must(b, err)
		_, err = arr.Read(ctx, start, count)
		must(b, err)
		return arr
	}
	b.Run("cold", func(b *testing.B) {
		served.reset()
		b.ReportAllocs()
		for b.Loop() {
			read(b)
		}
		served.report(b)
	})
	b.Run("warm", func(b *testing.B) {
		arr := read(b)
		served.reset()
		b.ReportAllocs()
		for b.Loop() {
			_, err := arr.Read(ctx, start, count)
			must(b, err)
		}
		served.report(b)
	})
}

// BenchmarkCommitOneChunk commits a change to one chunk of an array of
// 100 × 100 chunks of 1 KiB each, under several manifest split sizes, and
// reports what the commit writes: the chunk, the manifests and the rest
// of the metadata. Each operation commits on top of the last, so the repo
// info file, and meta-B/op with it, grows with the number of operations.
func BenchmarkCommitOneChunk(b *testing.B) {
	ctx := context.Background()
	for _, split := range []uint32{0, 64, 16} {
		b.Run(fmt.Sprintf("split=%d", split), func(b *testing.B) {
			st := newCounted()
			repo := create(b, st, split)
			fill(b, repo, [2]int{1600, 1600}, [2]int{16, 16}, 1024)
			data := make([]byte, 1024)
			st.reset()
			b.ReportAllocs()
			i := 0
			for b.Loop() {
				s, err := repo.WritableSession(ctx, "main")
				must(b, err)
				data[0] = byte(i)
				must(b, s.SetChunk(ctx, "/a", []uint32{uint32(i * 37 % 100), uint32(i * 61 % 100)}, data))
				_, err = s.Commit(ctx, "one chunk", nil)
				must(b, err)
				i++
			}
			st.report(b)
		})
	}
}

// BenchmarkFirstChunks enumerates the first 100 chunk references of an
// array of 1024 × 1024 chunks, with Session.ChunkRefs and with
// Store.WalkKeys, and stops. Each operation opens the repository anew, so
// B/op shows how much of the manifests it must read: all of the one
// manifest unsplit, one of 16 split by 256.
func BenchmarkFirstChunks(b *testing.B) {
	ctx := context.Background()
	for _, split := range []uint32{0, 256} {
		st := newCounted()
		repo := create(b, st, split)
		fill(b, repo, [2]int{1024, 1024}, [2]int{1, 1}, 4)
		session := func(b *testing.B) *icechunk.Session {
			repo, err := icechunk.Open(ctx, st, nil)
			must(b, err)
			s, err := repo.ReadonlySession(ctx, icechunk.AtBranch("main"))
			must(b, err)
			return s
		}
		b.Run(fmt.Sprintf("split=%d/ChunkRefs", split), func(b *testing.B) {
			st.reset()
			b.ReportAllocs()
			for b.Loop() {
				n := 0
				for _, err := range session(b).ChunkRefs(ctx, "/a") {
					must(b, err)
					if n++; n == 100 {
						break
					}
				}
			}
			st.report(b)
		})
		b.Run(fmt.Sprintf("split=%d/WalkKeys", split), func(b *testing.B) {
			st.reset()
			b.ReportAllocs()
			for b.Loop() {
				n := 0
				for _, err := range session(b).Store().WalkKeys(ctx, "a/c/") {
					must(b, err)
					if n++; n == 100 {
						break
					}
				}
			}
			st.report(b)
		})
	}
}

// BenchmarkConcurrentCommits opens a session per writer, has each write
// one chunk, and commits them all at once with rebase. Disjoint writers
// write different chunks, so they all commit, rebasing on each other;
// overlapping writers write the same chunk, so all but one conflict. It
// reports, per commit, the rebases, the conflicts, and the conditional
// writes of the repo info file that were refused and retried.
func BenchmarkConcurrentCommits(b *testing.B) {
	ctx := context.Background()
	for _, writers := range []int{4, 16} {
		for _, overlap := range []bool{false, true} {
			name := fmt.Sprintf("writers=%d/disjoint", writers)
			if overlap {
				name = fmt.Sprintf("writers=%d/overlapping", writers)
			}
			b.Run(name, func(b *testing.B) {
				st := newCounted()
				repo := create(b, st, 0)
				fill(b, repo, [2]int{1, 64}, [2]int{1, 1}, 4)
				var rebases, conflicts int64
				var mu sync.Mutex
				st.reset()
				b.ReportAllocs()
				for b.Loop() {
					sessions := make([]*icechunk.Session, writers)
					for w := range sessions {
						s, err := repo.WritableSession(ctx, "main")
						must(b, err)
						col := uint32(w)
						if overlap {
							col = 0
						}
						must(b, s.SetChunk(ctx, "/a", []uint32{0, col}, []byte{1, 2, 3, byte(w)}))
						sessions[w] = s
					}
					var wg sync.WaitGroup
					for _, s := range sessions {
						wg.Go(func() {
							_, err := s.Commit(ctx, "concurrent", &icechunk.CommitOptions{Rebase: true})
							mu.Lock()
							defer mu.Unlock()
							switch {
							case errors.Is(err, icechunk.ErrConflict):
								conflicts++
							case err != nil:
								b.Error(err)
							default:
								rebases += rebaseAttempts(b, s)
							}
						})
					}
					wg.Wait()
				}
				commits := float64(b.N * writers)
				b.ReportMetric(float64(rebases)/commits, "rebases/commit")
				b.ReportMetric(float64(conflicts)/commits, "conflicts/commit")
				b.ReportMetric(float64(st.failedPuts.Load())/commits, "retries/commit")
			})
		}
	}
}

// rebaseAttempts reads the rebases a commit took from its metadata, where
// commits with rebase record them as upstream's do.
func rebaseAttempts(b *testing.B, s *icechunk.Session) int64 {
	md, err := s.Snapshot().Metadata()
	if err != nil {
		b.Error(err)
		return 0
	}
	ic, _ := md["__icechunk"].(map[string]any)
	switch n := ic["rebase_attempts"].(type) {
	case float64:
		return int64(n)
	case int64:
		return n
	case int:
		return int64(n)
	}
	b.Errorf("rebase_attempts: %#v", ic["rebase_attempts"])
	return 0
}

// BenchmarkReadRegion reads 512 × 512 values of a float32 array of
// 1024 × 1024 in chunks of 128 × 128, through an array opened once: into
// an NDArray (Read), converted to a []float32 (Read+Convert), into a new
// []float32 (ReadSlice) and into one reused across operations (ReadInto).
// StreamChunks consumes the same region, counting decoded bytes as each
// chunk arrives and releasing each chunk before continuing.
func BenchmarkReadRegion(b *testing.B) {
	ctx := context.Background()
	st := newCounted()
	repo := create(b, st, 0)
	s, err := repo.WritableSession(ctx, "main")
	must(b, err)
	arr, err := icezarr.CreateArray(ctx, s, "a", zarr.ArraySpec{
		Shape: []uint64{1024, 1024}, ChunkShape: []uint64{128, 128}, DataType: "float32",
	}, nil)
	must(b, err)
	must(b, arr.Write(ctx, []uint64{0, 0}, floats(b, 1024, 1024)))
	_, err = s.Commit(ctx, "region", nil)
	must(b, err)
	r, err := repo.ReadonlySession(ctx, icechunk.AtBranch("main"))
	must(b, err)
	arr, err = icezarr.OpenArray(ctx, r, "a", nil)
	must(b, err)
	start, count := []uint64{256, 256}, []uint64{512, 512}

	b.Run("Read", func(b *testing.B) {
		st.reset()
		b.ReportAllocs()
		for b.Loop() {
			_, err := arr.Read(ctx, start, count)
			must(b, err)
		}
		st.report(b)
	})
	b.Run("Read+Convert", func(b *testing.B) {
		st.reset()
		b.ReportAllocs()
		for b.Loop() {
			nd, err := arr.Read(ctx, start, count)
			must(b, err)
			_, err = zarr.Convert[float32](nd)
			must(b, err)
		}
		st.report(b)
	})
	b.Run("ReadSlice", func(b *testing.B) {
		st.reset()
		b.ReportAllocs()
		for b.Loop() {
			_, err := zarr.ReadSlice[float32](ctx, arr, start, count)
			must(b, err)
		}
		st.report(b)
	})
	b.Run("ReadInto", func(b *testing.B) {
		dst := make([]float32, count[0]*count[1])
		st.reset()
		b.ReportAllocs()
		for b.Loop() {
			must(b, zarr.ReadInto(ctx, arr, start, count, dst))
		}
		st.report(b)
	})
	b.Run("StreamChunks", func(b *testing.B) {
		wantBytes := int(count[0]*count[1]) * arr.DataType().Size
		st.reset()
		b.ReportAllocs()
		for b.Loop() {
			decodedBytes := 0
			for chunk, err := range arr.StreamChunks(ctx, start, count) {
				must(b, err)
				decodedBytes += len(chunk.Values.Data)
			}
			if decodedBytes != wantBytes {
				b.Fatalf("decoded %d bytes, want %d", decodedBytes, wantBytes)
			}
		}
		st.report(b)
	})
}

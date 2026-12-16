package icechunk_test

import (
	"context"
	"errors"
	"fmt"
	"slices"
	"sync"
	"testing"

	icechunk "github.com/solomonsealed/icechunk-go"
	"github.com/solomonsealed/icechunk-go/icezarr"
	"github.com/solomonsealed/icechunk-go/storage"
	zarr "github.com/solomonsealed/zarr-go"
)

// handleRepo creates a repository whose main branch holds /a, an int32
// array of four elements in chunks of two, with fill value -1. When
// committed is set, the array holds [1 2 3 4] from an earlier commit;
// otherwise it is created, empty, in the returned session.
func handleRepo(t *testing.T, committed bool) (*icechunk.Repository, *icechunk.Session) {
	t.Helper()
	ctx := context.Background()
	repo, err := icechunk.Create(ctx, storage.NewMemory(nil), nil)
	if err != nil {
		t.Fatal(err)
	}
	s, err := repo.WritableSession(ctx, "main")
	if err != nil {
		t.Fatal(err)
	}
	if err := s.SetMetadata(ctx, "/a", int32Array([]uint64{4}, []uint64{2})); err != nil {
		t.Fatal(err)
	}
	if !committed {
		return repo, s
	}
	writeInt32s(t, mustOpen(t, s, "/a"), 0, 1, 2, 3, 4)
	if _, err := s.Commit(ctx, "data", nil); err != nil {
		t.Fatal(err)
	}
	if s, err = repo.WritableSession(ctx, "main"); err != nil {
		t.Fatal(err)
	}
	return repo, s
}

func mustOpen(t *testing.T, s *icechunk.Session, path string) *zarr.Array {
	t.Helper()
	arr, err := icezarr.OpenArray(context.Background(), s, path, nil)
	if err != nil {
		t.Fatalf("open %s: %v", path, err)
	}
	return arr
}

func writeInt32s(t *testing.T, arr *zarr.Array, start uint64, vals ...int32) {
	t.Helper()
	if err := tryWriteInt32s(arr, start, vals...); err != nil {
		t.Fatalf("write %v at %d: %v", vals, start, err)
	}
}

func tryWriteInt32s(arr *zarr.Array, start uint64, vals ...int32) error {
	nd, err := zarr.FromSlice([]uint64{uint64(len(vals))}, vals)
	if err != nil {
		return err
	}
	return arr.Write(context.Background(), []uint64{start}, nd)
}

func handleValues(t *testing.T, arr *zarr.Array) []int32 {
	t.Helper()
	vals, err := tryHandleValues(arr)
	if err != nil {
		t.Fatalf("read: %v", err)
	}
	return vals
}

func tryHandleValues(arr *zarr.Array) ([]int32, error) {
	nd, err := arr.ReadAll(context.Background())
	if err != nil {
		return nil, err
	}
	v, err := nd.Values()
	if err != nil {
		return nil, err
	}
	return v.([]int32), nil
}

// TestArrayHandleAfterCommit: an array opened before a commit reads what a
// freshly opened one reads after it, for new and for committed arrays, and
// after a commit that rebased over another writer's.
func TestArrayHandleAfterCommit(t *testing.T) {
	ctx := context.Background()
	for _, tc := range []struct {
		name      string
		committed bool
		rebase    bool
		want      []int32
	}{
		{"new array", false, false, []int32{7, 8, -1, -1}},
		{"committed array", true, false, []int32{7, 8, 3, 4}},
		{"rebased commit", true, true, []int32{7, 8, 30, 40}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			repo, s := handleRepo(t, tc.committed)
			arr := mustOpen(t, s, "/a")
			writeInt32s(t, arr, 0, 7, 8)
			if tc.rebase {
				other, err := repo.WritableSession(ctx, "main")
				if err != nil {
					t.Fatal(err)
				}
				writeInt32s(t, mustOpen(t, other, "/a"), 2, 30, 40)
				if _, err := other.Commit(ctx, "other", nil); err != nil {
					t.Fatal(err)
				}
			}
			if _, err := s.Commit(ctx, "write", &icechunk.CommitOptions{Rebase: tc.rebase}); err != nil {
				t.Fatal(err)
			}
			if got := readInt32s(t, s, "/a"); !slices.Equal(got, tc.want) {
				t.Fatalf("reopened after commit: %v, want %v", got, tc.want)
			}
			if got := handleValues(t, arr); !slices.Equal(got, tc.want) {
				t.Errorf("handle opened before commit: %v, want %v", got, tc.want)
			}
			if err := tryWriteInt32s(arr, 0, 9); !errors.Is(err, icechunk.ErrReadOnlySession) {
				t.Errorf("write after commit: %v", err)
			}
		})
	}
}

// TestArrayHandleAfterReplace: a handle whose array was deleted, or
// replaced by another at the same path, neither reads nor writes, whether
// or not it wrote before.
func TestArrayHandleAfterReplace(t *testing.T) {
	ctx := context.Background()
	for _, committed := range []bool{false, true} {
		for _, wroteFirst := range []bool{false, true} {
			name := map[bool]string{false: "new", true: "committed"}[committed] +
				map[bool]string{false: "", true: " written"}[wroteFirst]
			t.Run(name, func(t *testing.T) {
				_, s := handleRepo(t, committed)
				arr := mustOpen(t, s, "/a")
				if wroteFirst {
					writeInt32s(t, arr, 0, 5, 6)
				}
				if err := s.DeleteNode(ctx, "/a"); err != nil {
					t.Fatal(err)
				}
				if _, err := tryHandleValues(arr); !errors.Is(err, icechunk.ErrNodeNotFound) {
					t.Errorf("read after delete: %v", err)
				}
				if err := tryWriteInt32s(arr, 0, 7, 8); !errors.Is(err, icechunk.ErrNodeNotFound) {
					t.Errorf("write after delete: %v", err)
				}
				if err := s.SetMetadata(ctx, "/a", int32Array([]uint64{4}, []uint64{2})); err != nil {
					t.Fatal(err)
				}
				if _, err := tryHandleValues(arr); !errors.Is(err, icechunk.ErrNodeNotFound) {
					t.Errorf("read after replace: %v", err)
				}
				if err := tryWriteInt32s(arr, 0, 7, 8); !errors.Is(err, icechunk.ErrNodeNotFound) {
					t.Errorf("write after replace: %v", err)
				}
				// All fill values: zarr deletes the chunk.
				if err := tryWriteInt32s(arr, 2, -1, -1); !errors.Is(err, icechunk.ErrNodeNotFound) {
					t.Errorf("delete after replace: %v", err)
				}
				if err := s.SetChunk(ctx, "/a", []uint32{1}, int32Bytes(3, 4)); err != nil {
					t.Fatal(err)
				}
				if got := readInt32s(t, s, "/a"); !slices.Equal(got, []int32{-1, -1, 3, 4}) {
					t.Errorf("replacement holds %v", got)
				}
			})
		}
	}
}

// TestArrayHandleLayoutChange: once a handle has written, a new zarr.json
// that lays chunks out differently still stops its writes.
func TestArrayHandleLayoutChange(t *testing.T) {
	ctx := context.Background()
	_, s := handleRepo(t, true)
	arr := mustOpen(t, s, "/a")
	writeInt32s(t, arr, 0, 5, 6)
	// Same layout, other attributes: writes go on.
	if err := s.SetMetadata(ctx, "/a", []byte(`{"zarr_format":3,"node_type":"array","shape":[4],"data_type":"int32",
		"chunk_grid":{"name":"regular","configuration":{"chunk_shape":[2]}},
		"chunk_key_encoding":{"name":"default","configuration":{"separator":"/"}},
		"fill_value":-1,"codecs":[{"name":"bytes","configuration":{"endian":"little"}}],
		"attributes":{"units":"m"},"dimension_names":["x"]}`)); err != nil {
		t.Fatal(err)
	}
	writeInt32s(t, arr, 2, 7, 8)
	if err := s.SetMetadata(ctx, "/a", int32Array([]uint64{4}, []uint64{4})); err != nil {
		t.Fatal(err)
	}
	if err := tryWriteInt32s(arr, 0, 9, 9); err == nil {
		t.Error("write through a handle whose chunk grid changed: no error")
	}
	if err := tryWriteInt32s(arr, 0, -1, -1); err == nil {
		t.Error("delete through a handle whose chunk grid changed: no error")
	}
	if data, _, err := s.GetChunk(ctx, "/a", []uint32{0}); err != nil || !slices.Equal(data, int32Bytes(5, 6)) {
		t.Errorf("chunk 0 after the refused writes: %v, %v", data, err)
	}
}

// TestArrayHandleReadsDuringCommit: reads through a handle while its
// session commits see the chunks either as session edits or as committed,
// never as missing.
func TestArrayHandleReadsDuringCommit(t *testing.T) {
	ctx := context.Background()
	for range 20 {
		_, s := handleRepo(t, false)
		arr := mustOpen(t, s, "/a")
		writeInt32s(t, arr, 0, 7, 8, 9, 10)
		want := []int32{7, 8, 9, 10}
		var wg sync.WaitGroup
		errs := make(chan error, 4)
		for range 4 {
			wg.Go(func() {
				for range 50 {
					got, err := tryHandleValues(arr)
					if err == nil && !slices.Equal(got, want) {
						err = fmt.Errorf("read %v during the commit, want %v", got, want)
					}
					if err != nil {
						errs <- err
						return
					}
				}
			})
		}
		if _, err := s.Commit(ctx, "write", nil); err != nil {
			t.Fatal(err)
		}
		wg.Wait()
		close(errs)
		for err := range errs {
			t.Fatal(err)
		}
	}
}

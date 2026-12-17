package icechunk_test

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"log"
	"math"

	icechunk "github.com/solomonsealed/icechunk-go"
	"github.com/solomonsealed/icechunk-go/icezarr"
	"github.com/solomonsealed/icechunk-go/storage"
	zarr "github.com/solomonsealed/zarr-go"
)

// Writing an array and committing it. A commit publishes every change of
// the session in one snapshot, or none of them.
func ExampleSession_Commit() {
	ctx := context.Background()
	// storage.NewLocal("./weather") for a directory, or an object store
	// from package storage/httpstore.
	repo, err := icechunk.Create(ctx, storage.NewMemory(nil), nil)
	if err != nil {
		log.Fatal(err)
	}
	s, err := repo.WritableSession(ctx, "main")
	if err != nil {
		log.Fatal(err)
	}
	temp, err := icezarr.CreateArray(ctx, s, "temperature", zarr.ArraySpec{
		Shape: []uint64{2, 2, 3}, ChunkShape: []uint64{1, 2, 3}, // a chunk a day
		DataType: "float32", FillValue: math.NaN(),
		DimensionNames: []string{"time", "lat", "lon"},
		Attributes:     map[string]any{"units": "degC"},
	}, nil)
	if err != nil {
		log.Fatal(err)
	}
	day, err := zarr.FromSlice([]uint64{1, 2, 3}, []float32{11, 12, 13, 21, 22, 23})
	if err != nil {
		log.Fatal(err)
	}
	if err := temp.Write(ctx, []uint64{0, 0, 0}, day); err != nil {
		log.Fatal(err)
	}
	id, err := s.Commit(ctx, "add day 0", nil)
	if err != nil {
		log.Fatal(err)
	}
	for info, err := range repo.Ancestry(ctx, icechunk.AtBranch("main")) {
		if err != nil {
			log.Fatal(err)
		}
		fmt.Printf("%s (the new commit: %t)\n", info.Message, info.ID == id)
	}
	// Output:
	// add day 0 (the new commit: true)
	// Repository initialized (the new commit: false)
}

// weatherStorage returns a storage holding the repository the
// Session.Commit example writes.
func weatherStorage(ctx context.Context) storage.Storage {
	st := storage.NewMemory(nil)
	repo, err := icechunk.Create(ctx, st, nil)
	if err != nil {
		log.Fatal(err)
	}
	s, err := repo.WritableSession(ctx, "main")
	if err != nil {
		log.Fatal(err)
	}
	temp, err := icezarr.CreateArray(ctx, s, "temperature", zarr.ArraySpec{
		Shape: []uint64{2, 2, 3}, ChunkShape: []uint64{1, 2, 3},
		DataType: "float32", FillValue: math.NaN(),
		DimensionNames: []string{"time", "lat", "lon"},
		Attributes:     map[string]any{"units": "degC"},
	}, nil)
	if err != nil {
		log.Fatal(err)
	}
	day, err := zarr.FromSlice([]uint64{1, 2, 3}, []float32{11, 12, 13, 21, 22, 23})
	if err != nil {
		log.Fatal(err)
	}
	if err := temp.Write(ctx, []uint64{0, 0, 0}, day); err != nil {
		log.Fatal(err)
	}
	if _, err := s.Commit(ctx, "add day 0", nil); err != nil {
		log.Fatal(err)
	}
	return st
}

// Writing in a transaction: the function's writes are committed if it
// returns nil, and nothing is committed otherwise.
func ExampleRepository_Transaction() {
	ctx := context.Background()
	repo, err := icechunk.Create(ctx, storage.NewMemory(nil), nil)
	if err != nil {
		log.Fatal(err)
	}
	_, err = repo.Transaction(ctx, "main", "add temperature", func(s *icechunk.Session) error {
		temp, err := icezarr.CreateArray(ctx, s, "temperature", zarr.ArraySpec{
			Shape: []uint64{3}, ChunkShape: []uint64{3}, DataType: "float32", FillValue: math.NaN(),
		}, nil)
		if err != nil {
			return err
		}
		values, err := zarr.FromSlice([]uint64{3}, []float32{11, 12, 13})
		if err != nil {
			return err
		}
		return temp.Write(ctx, []uint64{0}, values)
	}, nil)
	if err != nil {
		log.Fatal(err)
	}
	_, err = repo.Transaction(ctx, "main", "add humidity", func(s *icechunk.Session) error {
		return errors.New("no humidity today")
	}, nil)
	fmt.Println(err)
	for info, err := range repo.Ancestry(ctx, icechunk.AtBranch("main")) {
		if err != nil {
			log.Fatal(err)
		}
		fmt.Println(info.Message)
	}
	// Output:
	// no humidity today
	// add temperature
	// Repository initialized
}

// Session.Store is a Zarr v3 key/value view of the session, with
// upstream's key layout, for Zarr libraries to read and write through.
// Package icezarr adapts it to zarr-go's store interfaces.
func ExampleSession_Store() {
	ctx := context.Background()
	repo, err := icechunk.Open(ctx, weatherStorage(ctx), nil)
	if err != nil {
		log.Fatal(err)
	}
	s, err := repo.ReadonlySession(ctx, icechunk.AtBranch("main"))
	if err != nil {
		log.Fatal(err)
	}
	store := s.Store()
	// Node by node, a node's zarr.json before its chunks.
	for key, err := range store.WalkKeys(ctx, "temperature/") {
		if err != nil {
			log.Fatal(err)
		}
		fmt.Println(key)
	}
	doc, err := store.Get(ctx, "temperature/zarr.json")
	if err != nil {
		log.Fatal(err)
	}
	var meta struct {
		Shape      []uint64       `json:"shape"`
		Attributes map[string]any `json:"attributes"`
	}
	if err := json.Unmarshal(doc, &meta); err != nil {
		log.Fatal(err)
	}
	fmt.Println(meta.Shape, meta.Attributes)
	// Output:
	// temperature/zarr.json
	// temperature/c/0/0/0
	// [2 2 3] map[units:degC]
}

// printManifests prints the region of the chunk grid each manifest of the
// array at path covers in snapshot id.
func printManifests(ctx context.Context, repo *icechunk.Repository, id icechunk.SnapshotID, path string) {
	snap, err := repo.Snapshot(ctx, id)
	if err != nil {
		log.Fatal(err)
	}
	n, err := snap.Node(path)
	if err != nil {
		log.Fatal(err)
	}
	for _, m := range n.Array.Manifests {
		fmt.Println(m.Extents)
	}
}

// A repository whose arrays keep the references to their chunks in
// manifests of at most 4 x 4 chunks along their y and x dimensions. Real
// repositories use larger splits, such as 64 x 64 chunks.
func ExampleCreateWithConfig() {
	ctx := context.Background()
	cfg := &icechunk.RepositoryConfig{ManifestSplitting: []icechunk.SplitRule{{
		Arrays: icechunk.AnyArray(),
		Dims: []icechunk.DimSplit{
			{Dim: icechunk.DimensionName("^y$"), NumChunks: 4},
			{Dim: icechunk.DimensionName("^x$"), NumChunks: 4},
		},
	}}}
	repo, err := icechunk.CreateWithConfig(ctx, storage.NewMemory(nil), nil, cfg)
	if err != nil {
		log.Fatal(err)
	}
	s, err := repo.WritableSession(ctx, "main")
	if err != nil {
		log.Fatal(err)
	}
	arr, err := icezarr.CreateArray(ctx, s, "/elevation", zarr.ArraySpec{
		Shape: []uint64{60, 60}, ChunkShape: []uint64{10, 10},
		DataType: "int16", FillValue: 0, DimensionNames: []string{"y", "x"},
	}, nil)
	if err != nil {
		log.Fatal(err)
	}
	values := make([]int16, 60*60)
	for i := range values {
		values[i] = int16(i)
	}
	nd, err := zarr.FromSlice([]uint64{60, 60}, values)
	if err != nil {
		log.Fatal(err)
	}
	if err := arr.Write(ctx, []uint64{0, 0}, nd); err != nil {
		log.Fatal(err)
	}
	id, err := s.Commit(ctx, "elevation", nil)
	if err != nil {
		log.Fatal(err)
	}
	// The 6 x 6 chunks are split at chunk 4 along each dimension.
	printManifests(ctx, repo, id, "/elevation")
	// Output:
	// [{0 4} {0 4}]
	// [{0 4} {4 6}]
	// [{4 6} {0 4}]
	// [{4 6} {4 6}]
}

// Changing the rules of an existing repository, then splitting the
// manifests of every array by them at once.
func ExampleRepository_SetManifestSplitting() {
	ctx := context.Background()
	repo, err := icechunk.Create(ctx, storage.NewMemory(nil), nil)
	if err != nil {
		log.Fatal(err)
	}
	s, err := repo.WritableSession(ctx, "main")
	if err != nil {
		log.Fatal(err)
	}
	arr, err := icezarr.CreateArray(ctx, s, "/elevation", zarr.ArraySpec{
		Shape: []uint64{60, 60}, ChunkShape: []uint64{10, 10},
		DataType: "int16", FillValue: 0, DimensionNames: []string{"y", "x"},
	}, nil)
	if err != nil {
		log.Fatal(err)
	}
	values := make([]int16, 60*60)
	for i := range values {
		values[i] = int16(i + 1)
	}
	nd, err := zarr.FromSlice([]uint64{60, 60}, values)
	if err != nil {
		log.Fatal(err)
	}
	if err := arr.Write(ctx, []uint64{0, 0}, nd); err != nil {
		log.Fatal(err)
	}
	if _, err := s.Commit(ctx, "elevation", nil); err != nil {
		log.Fatal(err)
	}

	// Split along y alone, in runs of 3 chunks.
	err = repo.SetManifestSplitting(ctx, []icechunk.SplitRule{{
		Arrays: icechunk.PathMatches("^/elevation$"),
		Dims:   []icechunk.DimSplit{{Dim: icechunk.Axis(0), NumChunks: 3}},
	}})
	if err != nil {
		log.Fatal(err)
	}
	id, err := repo.RewriteManifests(ctx, "main", "split elevation by 3 rows of chunks", nil)
	if err != nil {
		log.Fatal(err)
	}
	printManifests(ctx, repo, id, "/elevation")
	// Output:
	// [{0 3} {0 6}]
	// [{3 6} {0 6}]
}

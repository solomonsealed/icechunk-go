package icechunk_test

import (
	"context"
	"fmt"
	"log"

	icechunk "github.com/solomonsealed/icechunk-go"
	"github.com/solomonsealed/icechunk-go/storage"
	zarr "github.com/solomonsealed/zarr-go"
)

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
	arr, err := s.CreateArray(ctx, "/elevation", zarr.ArraySpec{
		Shape: []uint64{60, 60}, ChunkShape: []uint64{10, 10},
		DataType: "int16", FillValue: 0, DimensionNames: []string{"y", "x"},
	})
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
	arr, err := s.CreateArray(ctx, "/elevation", zarr.ArraySpec{
		Shape: []uint64{60, 60}, ChunkShape: []uint64{10, 10},
		DataType: "int16", FillValue: 0, DimensionNames: []string{"y", "x"},
	})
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

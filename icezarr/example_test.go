package icezarr_test

import (
	"context"
	"fmt"
	"log"
	"math"

	icechunk "github.com/solomonsealed/icechunk-go"
	"github.com/solomonsealed/icechunk-go/icezarr"
	"github.com/solomonsealed/icechunk-go/storage"
	zarr "github.com/solomonsealed/zarr-go"
)

// A daily writer appends to an array with zarr-go, one commit a day, and a
// reader opens the result with zarr-go too.
func Example() {
	ctx := context.Background()
	repo, err := icechunk.Create(ctx, storage.NewMemory(nil), nil)
	if err != nil {
		log.Fatal(err)
	}

	w, err := repo.WritableSession(ctx, "main")
	if err != nil {
		log.Fatal(err)
	}
	_, err = zarr.CreateArray(ctx, icezarr.NewStore(w), "temperature", zarr.ArraySpec{
		Shape: []uint64{0, 3}, ChunkShape: []uint64{1, 3}, DataType: "float32",
		DimensionNames: []string{"time", "station"}, Attributes: map[string]any{"units": "degC"},
	}, nil)
	if err != nil {
		log.Fatal(err)
	}
	if _, err := w.Commit(ctx, "create temperature", nil); err != nil {
		log.Fatal(err)
	}

	for _, day := range [][]float32{{11.5, 12, 9.25}, {13, 12.5, 10}} {
		w, err := repo.WritableSession(ctx, "main")
		if err != nil {
			log.Fatal(err)
		}
		temp, err := zarr.OpenArray(ctx, icezarr.NewStore(w), "temperature", nil)
		if err != nil {
			log.Fatal(err)
		}
		nd, err := zarr.FromSlice([]uint64{1, 3}, day)
		if err != nil {
			log.Fatal(err)
		}
		if err := temp.Append(ctx, nd, 0); err != nil {
			log.Fatal(err)
		}
		if _, err := w.Commit(ctx, "another day", nil); err != nil {
			log.Fatal(err)
		}
	}

	r, err := repo.ReadonlySession(ctx, icechunk.AtBranch("main"))
	if err != nil {
		log.Fatal(err)
	}
	temp, err := zarr.OpenArray(ctx, icezarr.NewStore(r), "temperature", nil)
	if err != nil {
		log.Fatal(err)
	}
	nd, err := temp.ReadAll(ctx)
	if err != nil {
		log.Fatal(err)
	}
	values, err := zarr.Convert[float32](nd)
	if err != nil {
		log.Fatal(err)
	}
	fmt.Println(temp.Shape(), temp.Attributes()["units"], values)
	// Output: [2 3] degC [11.5 12 9.25 13 12.5 10]
}

// Creating an array, writing a day to it and committing; then reading a
// region of it into Go values.
func ExampleOpenArray() {
	ctx := context.Background()
	repo, err := icechunk.Create(ctx, storage.NewMemory(nil), nil)
	if err != nil {
		log.Fatal(err)
	}
	w, err := repo.WritableSession(ctx, "main")
	if err != nil {
		log.Fatal(err)
	}
	temp, err := icezarr.CreateArray(ctx, w, "temperature", zarr.ArraySpec{
		Shape: []uint64{2, 2, 3}, ChunkShape: []uint64{1, 2, 3}, // a chunk a day
		DataType: "float32", FillValue: math.NaN(),
		DimensionNames: []string{"time", "lat", "lon"},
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
	if _, err := w.Commit(ctx, "add day 0", nil); err != nil {
		log.Fatal(err)
	}

	s, err := repo.ReadonlySession(ctx, icechunk.AtBranch("main")) // or AtTag, AtSnapshot
	if err != nil {
		log.Fatal(err)
	}
	temp, err = icezarr.OpenArray(ctx, s, "temperature", nil)
	if err != nil {
		log.Fatal(err)
	}
	// Day 0, both latitudes, the first two longitudes.
	region, err := temp.Read(ctx, []uint64{0, 0, 0}, []uint64{1, 2, 2}) // start, count
	if err != nil {
		log.Fatal(err)
	}
	values, err := zarr.Convert[float32](region) // in row-major order
	if err != nil {
		log.Fatal(err)
	}
	fmt.Println(region.Shape, values)
	// Day 1 was never written, so it reads as the fill value.
	region, err = temp.Read(ctx, []uint64{1, 0, 0}, []uint64{1, 1, 1})
	if err != nil {
		log.Fatal(err)
	}
	values, err = zarr.Convert[float32](region)
	if err != nil {
		log.Fatal(err)
	}
	fmt.Println(values)
	// Output:
	// [1 2 2] [11 12 21 22]
	// [NaN]
}

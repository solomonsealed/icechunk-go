package icezarr_test

import (
	"context"
	"fmt"
	"log"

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

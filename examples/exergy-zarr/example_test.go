package exergyzarr_test

import (
	"context"
	"fmt"
	"log"

	exergy "github.com/exergy-dev/zarr-go"
	icechunk "github.com/solomonsealed/icechunk-go"
	"github.com/solomonsealed/icechunk-go/examples/exergy-zarr"
	"github.com/solomonsealed/icechunk-go/storage"
)

// exergy reads part of a sharded array of a repository's main branch.
func ExampleNew() {
	ctx := context.Background()
	repo, err := icechunk.Open(ctx, storage.NewLocal("../../testdata/generated/codecs-v2"), nil)
	if err != nil {
		log.Fatal(err)
	}
	s, err := repo.ReadonlySession(ctx, icechunk.AtBranch("main"))
	if err != nil {
		log.Fatal(err)
	}
	a, err := exergy.OpenArray[float64](ctx, exergyzarr.New(s), "codecs/sharded")
	if err != nil {
		log.Fatal(err)
	}
	row := make([]float64, 4)
	if err := a.Read(ctx, exergy.Selection{{Start: 2, Stop: 3}, {Start: 1, Stop: 5}}, row); err != nil {
		log.Fatal(err)
	}
	fmt.Printf("%v %.3f\n", a.Shape(), row)
	// Output:
	// [13 11] [-9.401 -9.245 -9.431 -11.948]
}

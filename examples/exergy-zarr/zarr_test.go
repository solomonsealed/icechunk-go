package exergyzarr_test

import (
	"context"
	"errors"
	"math"
	"slices"
	"testing"

	exergy "github.com/exergy-dev/zarr-go"
	"github.com/exergy-dev/zarr-go/store"
	icechunk "github.com/solomonsealed/icechunk-go"
	"github.com/solomonsealed/icechunk-go/examples/exergy-zarr"
	"github.com/solomonsealed/icechunk-go/icezarr"
	"github.com/solomonsealed/icechunk-go/storage"
	zarr "github.com/solomonsealed/zarr-go"
)

const testdata = "../../testdata"

// fixture opens the main branch of generated/codecs-v2 read-only.
func fixture(t *testing.T) *icechunk.Session {
	t.Helper()
	ctx := context.Background()
	repo, err := icechunk.Open(ctx, storage.NewLocal(testdata+"/generated/codecs-v2"), nil)
	if err != nil {
		t.Fatal(err)
	}
	s, err := repo.ReadonlySession(ctx, icechunk.AtBranch("main"))
	if err != nil {
		t.Fatal(err)
	}
	return s
}

// newRepo creates a repository in a new directory, which it returns too.
func newRepo(t *testing.T) (*icechunk.Repository, string) {
	t.Helper()
	dir := t.TempDir()
	repo, err := icechunk.Create(context.Background(), storage.NewLocal(dir), nil)
	if err != nil {
		t.Fatal(err)
	}
	return repo, dir
}

// readOpenArray reads count elements from start of the array at path with
// icezarr.OpenArray.
func readOpenArray[T zarr.Number](t *testing.T, s *icechunk.Session, path string, start, count []uint64) []T {
	t.Helper()
	ctx := context.Background()
	a, err := icezarr.OpenArray(ctx, s, path, nil)
	if err != nil {
		t.Fatal(err)
	}
	nd, err := a.Read(ctx, start, count)
	if err != nil {
		t.Fatal(err)
	}
	v, err := zarr.Convert[T](nd)
	if err != nil {
		t.Fatal(err)
	}
	return v
}

func sameBits(a, b []float64) bool {
	return slices.EqualFunc(a, b, func(x, y float64) bool { return math.Float64bits(x) == math.Float64bits(y) })
}

// Six arrays of codecs-v2, sharded ones included, read through exergy as
// icezarr.OpenArray reads them, whole and as rows [2, 11) by columns
// [1, 9).
func TestReadsLikeOpenArray(t *testing.T) {
	ctx := context.Background()
	s := fixture(t)
	st := exergyzarr.New(s)
	if _, ok := st.(store.Writer); ok {
		t.Error("the store of a read-only session is a store.Writer")
	}
	if _, err := exergy.CreateGroup(ctx, st, "g"); !errors.Is(err, store.ErrReadOnly) {
		t.Errorf("create through a read-only session: %v, want store.ErrReadOnly", err)
	}
	for _, name := range []string{"nocompress", "zstd", "gzip", "bigendian", "sharded", "sharded_index_start"} {
		path := "codecs/" + name
		a, err := exergy.OpenArray[float64](ctx, st, path)
		if err != nil {
			t.Fatalf("%s: %v", path, err)
		}
		if shape := a.Shape(); !slices.Equal(shape, []int64{13, 11}) {
			t.Fatalf("%s: shape %v", path, shape)
		}
		for _, sel := range []exergy.Selection{
			exergy.All(a.Shape()),
			{{Start: 2, Stop: 11}, {Start: 1, Stop: 9}},
		} {
			got := make([]float64, sel.NumElements())
			if err := a.Read(ctx, sel, got); err != nil {
				t.Fatalf("%s %v: %v", path, sel, err)
			}
			start := []uint64{uint64(sel[0].Start), uint64(sel[1].Start)}
			count := []uint64{uint64(sel[0].Length()), uint64(sel[1].Length())}
			want := readOpenArray[float64](t, s, path, start, count)
			if !sameBits(got, want) {
				t.Errorf("%s %v: exergy read %v, OpenArray %v", path, sel, got, want)
			}
			if !slices.ContainsFunc(want, func(v float64) bool { return v != 0 }) {
				t.Errorf("%s %v: nothing but zeros", path, sel)
			}
		}
	}
}

// exergy creates a group and an array through a writable session and
// writes the array, in part over a chunk written before. The session
// commits; then exergy and icezarr.OpenArray read the array back, and the
// store refuses further writes.
func TestWriteCommitRead(t *testing.T) {
	ctx := context.Background()
	repo, _ := newRepo(t)
	s, err := repo.WritableSession(ctx, "main")
	if err != nil {
		t.Fatal(err)
	}
	st := exergyzarr.New(s)
	if _, ok := st.(store.Writer); !ok {
		t.Fatal("the store of a writable session is not a store.Writer")
	}
	if _, err := exergy.CreateGroup(ctx, st, ""); err != nil {
		t.Fatal(err)
	}
	a, err := exergy.CreateArray[float32](ctx, st, "temperature", []int64{3, 2}, []int64{2, 2},
		exergy.WithFillValue(float32(-1)))
	if err != nil {
		t.Fatal(err)
	}
	if err := a.Write(ctx, exergy.Selection{{Start: 0, Stop: 2}, {Start: 0, Stop: 2}}, []float32{7, 8, 9, 10}); err != nil {
		t.Fatal(err)
	}
	if err := a.Write(ctx, exergy.Selection{{Start: 1, Stop: 2}, {Start: 0, Stop: 1}}, []float32{42}); err != nil {
		t.Fatal(err)
	}
	want := []float32{7, 8, 42, 10, -1, -1}
	read := func(a *exergy.Array[float32]) []float32 {
		t.Helper()
		got := make([]float32, 6)
		if err := a.Read(ctx, exergy.All(a.Shape()), got); err != nil {
			t.Fatal(err)
		}
		return got
	}
	if got := read(a); !slices.Equal(got, want) {
		t.Errorf("before commit: %v, want %v", got, want)
	}
	if _, err := exergy.CreateArray[float32](ctx, st, "temperature", []int64{5}, []int64{5}); !errors.Is(err, store.ErrAlreadyExists) {
		t.Errorf("second create: %v, want store.ErrAlreadyExists", err)
	}
	if _, err := s.Commit(ctx, "temperature from exergy", nil); err != nil {
		t.Fatal(err)
	}

	err = a.Write(ctx, exergy.Selection{{Start: 2, Stop: 3}, {Start: 0, Stop: 2}}, []float32{1, 2})
	if !errors.Is(err, store.ErrReadOnly) || !errors.Is(err, icechunk.ErrReadOnlySession) {
		t.Errorf("write after commit: %v, want store.ErrReadOnly and icechunk.ErrReadOnlySession", err)
	}
	for _, path := range []string{"g", "temperature"} {
		if _, err := exergy.CreateGroup(ctx, st, path); !errors.Is(err, store.ErrReadOnly) {
			t.Errorf("create %s after commit: %v, want store.ErrReadOnly", path, err)
		}
	}
	if err := st.(store.Writer).Delete(ctx, "temperature/zarr.json"); !errors.Is(err, store.ErrReadOnly) {
		t.Errorf("delete after commit: %v, want store.ErrReadOnly", err)
	}

	r, err := repo.ReadonlySession(ctx, icechunk.AtBranch("main"))
	if err != nil {
		t.Fatal(err)
	}
	b, err := exergy.OpenArray[float32](ctx, exergyzarr.New(r), "temperature")
	if err != nil {
		t.Fatal(err)
	}
	if got := read(b); !slices.Equal(got, want) {
		t.Errorf("committed, through exergy: %v, want %v", got, want)
	}
	if got := readOpenArray[float32](t, r, "/temperature", []uint64{0, 0}, []uint64{3, 2}); !slices.Equal(got, want) {
		t.Errorf("committed, through OpenArray: %v, want %v", got, want)
	}
}

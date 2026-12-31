package main

import (
	"bytes"
	"context"
	"fmt"
	"math"
	"strings"
	"sync"
	"testing"

	icechunk "github.com/solomonsealed/icechunk-go"
	"github.com/solomonsealed/icechunk-go/icezarr"
	"github.com/solomonsealed/icechunk-go/storage"
	zarr "github.com/solomonsealed/zarr-go"
)

// countingLocal is local storage that counts reads by key.
type countingLocal struct {
	*storage.Local
	mu    sync.Mutex
	reads map[string]int
}

func (c *countingLocal) Get(ctx context.Context, key string, opts *storage.GetOptions) ([]byte, error) {
	c.mu.Lock()
	c.reads[key]++
	c.mu.Unlock()
	return c.Local.Get(ctx, key, opts)
}

// info shows a spec v2 repository from one read of its repo info file.
func TestInfoReadsRepoInfoOnce(t *testing.T) {
	ctx := context.Background()
	st := &countingLocal{Local: storage.NewLocal("../../testdata/upstream/test-repo-v2"), reads: map[string]int{}}
	repo, err := icechunk.Open(ctx, st, nil)
	if err != nil {
		t.Fatal(err)
	}
	clear(st.reads)
	var out bytes.Buffer
	info(ctx, &out, repo)
	if n := st.reads["repo"]; n != 1 {
		t.Errorf("info read the repo info file %d times, want 1", n)
	}
	for _, want := range []string{
		"  main                     2768FV3XW5ZXYM84XNNG\n",
		"  my-branch                H7T8YA6KR5TH32F3PS10\n",
		"  it also works!           H7T8YA6KR5TH32F3PS10\n",
		"  it works!                QTP2RTYS5YQW8RPSQ93G\n",
		`"inline_chunk_threshold_bytes": 12`,
	} {
		if !strings.Contains(out.String(), want) {
			t.Errorf("info output lacks %q:\n%s", want, out.String())
		}
	}
}

// A command finds a branch, tag or snapshot id in one read of a spec v2
// repository's repo info file.
func TestSessionReadsRepoInfoOnce(t *testing.T) {
	ctx := context.Background()
	st := &countingLocal{Local: storage.NewLocal("../../testdata/upstream/test-repo-v2"), reads: map[string]int{}}
	repo, err := icechunk.Open(ctx, st, nil)
	if err != nil {
		t.Fatal(err)
	}
	for _, ref := range []string{"my-branch", "it also works!", "H7T8YA6KR5TH32F3PS10"} {
		clear(st.reads)
		if id := session(ctx, repo, ref).SnapshotID().String(); id != "H7T8YA6KR5TH32F3PS10" || st.reads["repo"] != 1 {
			t.Errorf("%s is snapshot %s after %d reads of the repo info file, want 1", ref, id, st.reads["repo"])
		}
	}
}

// read -json prints variable-length bytes in base64: JSON strings cannot
// hold those that are not UTF-8.
func TestReadJSONBytes(t *testing.T) {
	ctx := context.Background()
	repo, err := icechunk.Create(ctx, storage.NewMemory(nil), nil)
	if err != nil {
		t.Fatal(err)
	}
	s, err := repo.WritableSession(ctx, "main")
	if err != nil {
		t.Fatal(err)
	}
	arr, err := icezarr.CreateArray(ctx, s, "b", zarr.ArraySpec{Shape: []uint64{3}, DataType: "variable_length_bytes"}, nil)
	if err != nil {
		t.Fatal(err)
	}
	nd, err := zarr.FromValues([]uint64{3}, arr.DataType(), []string{"\xff\xfe\x00A", "", "ok"})
	if err != nil {
		t.Fatal(err)
	}
	if err := arr.Write(ctx, []uint64{0}, nd); err != nil {
		t.Fatal(err)
	}
	for sel, want := range map[string]string{
		"":    `{"shape":[3],"dtype":"variable_length_bytes","data":["//4AQQ==","","b2s="]}`,
		"0:0": `{"shape":[0],"dtype":"variable_length_bytes","data":[]}`,
	} {
		var out bytes.Buffer
		read(ctx, &out, s, "b", sel, true)
		if got := out.String(); got != want+"\n" {
			t.Errorf("read -json -slice %q printed %swant %s", sel, got, want)
		}
	}
}

// read prints a line for each row, with every digit of an integer. It took the
// values through JSON, which rounded integers to float64 (#137).
func TestReadPrintsRows(t *testing.T) {
	ctx := context.Background()
	repo, err := icechunk.Create(ctx, storage.NewMemory(nil), nil)
	if err != nil {
		t.Fatal(err)
	}
	s, err := repo.WritableSession(ctx, "main")
	if err != nil {
		t.Fatal(err)
	}
	for i, c := range []struct {
		dataType string
		shape    []uint64
		values   any
		want     string
	}{
		{"int64", []uint64{2, 2}, []int64{1735689600000000001, 9007199254740993, 1234567, -3}, "[1735689600000000001 9007199254740993]\n[1234567 -3]\n"},
		{"uint64", []uint64{2}, []uint64{math.MaxUint64, 1}, "[18446744073709551615 1]\n"},
		{"int32", []uint64{2}, []int32{20261229, 7}, "[20261229 7]\n"},
		{"uint8", []uint64{2, 2}, []uint8{1, 2, 3, 4}, "[1 2]\n[3 4]\n"},
		{"int16", []uint64{1, 2, 1}, []int16{-5, 6}, "[-5]\n[6]\n"},
		{"float32", []uint64{2, 2}, []float32{0.1, 1e-7, 16777216, 1e10}, "[0.1 1e-07]\n[1.6777216e+07 1e+10]\n"},
		{"float64", []uint64{2, 2}, []float64{1e8, math.NaN(), math.Inf(-1), -2.5}, "[1e+08 NaN]\n[-Inf -2.5]\n"},
		{"complex64", []uint64{2}, []complex64{1 + 2i, 3}, "[(1+2i) (3+0i)]\n"},
		{"bool", []uint64{2}, []bool{true, false}, "[true false]\n"},
		{"string", []uint64{2}, []string{"a b", "é"}, "[a b é]\n"},
		{"r16", []uint64{2}, [][]byte{{0, 1}, {254, 255}}, "[AAE= /v8=]\n"},
		{"int64", nil, []int64{9007199254740993}, "9007199254740993\n"},
		{"int64", []uint64{2, 0}, []int64{}, "[]\n"},
	} {
		name := fmt.Sprintf("a%d", i)
		arr, err := icezarr.CreateArray(ctx, s, name, zarr.ArraySpec{Shape: c.shape, DataType: c.dataType}, nil)
		if err != nil {
			t.Fatalf("%s: %v", c.dataType, err)
		}
		nd, err := zarr.FromValues(c.shape, arr.DataType(), c.values)
		if err != nil {
			t.Fatalf("%s: %v", c.dataType, err)
		}
		if err := arr.Write(ctx, make([]uint64, len(c.shape)), nd); err != nil {
			t.Fatal(err)
		}
		var out bytes.Buffer
		read(ctx, &out, s, name, "", false)
		if _, got, _ := strings.Cut(out.String(), "\n"); got != c.want {
			t.Errorf("%s %v printed\n%swant\n%s", c.dataType, c.shape, got, c.want)
		}
	}
}

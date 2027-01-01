package icezarr_test

import (
	"bytes"
	"context"
	"fmt"
	"net/url"
	"strings"
	"testing"
	"time"

	icechunk "github.com/solomonsealed/icechunk-go"
	"github.com/solomonsealed/icechunk-go/icezarr"
	"github.com/solomonsealed/icechunk-go/internal/format"
	"github.com/solomonsealed/icechunk-go/serve"
	"github.com/solomonsealed/icechunk-go/storage"
	zarr "github.com/solomonsealed/zarr-go"
)

// gridDoc is the zarr.json of a uint8 array with a chunk grid.
func gridDoc(length uint64, grid, codecs, attributes string) string {
	return fmt.Sprintf(`{"zarr_format":3,"node_type":"array","shape":[%d],"data_type":"uint8","chunk_grid":%s,`+
		`"chunk_key_encoding":{"name":"default","configuration":{"separator":"/"}},"fill_value":0,"codecs":[%s],"attributes":%s}`, length, grid, codecs, attributes)
}

func rectilinear(shapes string) string {
	return `{"name":"rectilinear","configuration":{"kind":"inline","chunk_shapes":[` + shapes + `]}}`
}

// zarr.json can give one chunk size for a dimension of any length. OpenArray
// described each chunk and did not return (#127). Icechunk's writers refuse
// this form, so the test puts it into a stored snapshot.
func TestOpenArrayWithEndlessGrid(t *testing.T) {
	ctx := context.Background()
	const bytesCodec = `{"name":"bytes"}`
	endless := gridDoc(1<<40, rectilinear("1"), bytesCodec, "{}")
	stored := gridDoc(8, rectilinear("[[1,8]]"), bytesCodec, "{}")
	stored += strings.Repeat(" ", len(endless)-len(stored))
	mem := storage.NewMemory(nil)
	repo, err := icechunk.Create(ctx, mem, nil)
	if err != nil {
		t.Fatal(err)
	}
	id, err := repo.Transaction(ctx, "main", "array", func(s *icechunk.Session) error { return s.SetMetadata(ctx, "/a", []byte(stored)) }, nil)
	if err != nil {
		t.Fatal(err)
	}
	key := "snapshots/" + id.String()
	raw, err := mem.Get(ctx, key, nil)
	if err != nil {
		t.Fatal(err)
	}
	_, buf, err := format.Decode(raw, format.FileTypeSnapshot, 0)
	if err != nil {
		t.Fatal(err)
	}
	if raw, err = format.Encode(format.FileTypeSnapshot, 2, bytes.Replace(buf, []byte(stored), []byte(endless), 1)); err != nil {
		t.Fatal(err)
	}
	if _, err := mem.Put(ctx, key, raw, nil); err != nil {
		t.Fatal(err)
	}
	if repo, err = icechunk.Open(ctx, mem, nil); err != nil {
		t.Fatal(err)
	}

	done := make(chan string)
	go func() {
		a, err := icezarr.OpenArray(ctx, readonly(t, repo), "a", nil)
		if err != nil {
			t.Errorf("OpenArray: %v", err)
		} else if a.Shape()[0] != 1<<40 {
			t.Errorf("shape %v", a.Shape())
		}
		u, _ := url.Parse("/array/a?slice=0:1")
		r := (&serve.Service{Repo: repo}).Handle(ctx, &serve.Request{Method: "GET", URL: u})
		done <- fmt.Sprintf("%d %s", r.Status, r.Body)
	}()
	select {
	case got := <-done:
		if want := `200 {"shape":[1],"dtype":"uint8","data":[0]}`; got != want {
			t.Errorf("GET /array/a?slice=0:1: %s, want %s", got, want)
		}
	case <-time.After(20 * time.Second):
		t.Fatal("OpenArray does not return")
	}
}

// An array writes on after its zarr.json has changed only if its chunks still
// lie where they did when it was opened.
func TestWritesAfterAChangedGrid(t *testing.T) {
	ctx := context.Background()
	const bytesCodec = `{"name":"bytes"}`
	regular := func(n int) string {
		return fmt.Sprintf(`{"name":"regular","configuration":{"chunk_shape":[%d]}}`, n)
	}
	sharded := func(n int) string {
		return fmt.Sprintf(`{"name":"sharding_indexed","configuration":{"chunk_shape":[%d],"codecs":[{"name":"bytes"}],"index_codecs":[{"name":"bytes","configuration":{"endian":"little"}},{"name":"crc32c"}],"index_location":"end"}}`, n)
	}
	for _, c := range []struct {
		name          string
		opened, later string
		refused       bool
	}{
		{"attributes", gridDoc(8, rectilinear("[4,4]"), bytesCodec, "{}"), gridDoc(8, rectilinear("[4,4]"), bytesCodec, `{"k":1}`), false},
		{"the same chunks as runs", gridDoc(12, rectilinear("[4,4,4]"), bytesCodec, "{}"), gridDoc(12, rectilinear("[[4,2],4]"), bytesCodec, "{}"), false},
		{"other chunks", gridDoc(8, rectilinear("[4,4]"), bytesCodec, "{}"), gridDoc(8, rectilinear("[4,2,2]"), bytesCodec, "{}"), true},
		{"a longer array of regular chunks", gridDoc(8, regular(4), bytesCodec, "{}"), gridDoc(12, regular(4), bytesCodec, "{}"), false},
		{"other regular chunks", gridDoc(8, regular(4), bytesCodec, "{}"), gridDoc(8, regular(2), bytesCodec, "{}"), true},
		{"other inner chunks", gridDoc(8, regular(4), sharded(2), "{}"), gridDoc(8, regular(4), sharded(1), "{}"), true},
	} {
		t.Run(c.name, func(t *testing.T) {
			_, w := newRepo(t)
			if err := w.SetMetadata(ctx, "/a", []byte(c.opened)); err != nil {
				t.Fatal(err)
			}
			a, err := icezarr.OpenArray(ctx, w, "a", nil)
			if err != nil {
				t.Fatal(err)
			}
			if err := w.SetMetadata(ctx, "/a", []byte(c.later)); err != nil {
				t.Fatal(err)
			}
			values, err := zarr.FromSlice([]uint64{4}, []uint8{1, 2, 3, 4})
			if err != nil {
				t.Fatal(err)
			}
			err = a.Write(ctx, []uint64{0}, values)
			if c.refused != (err != nil && strings.Contains(err.Error(), "its zarr.json has changed since the array was opened")) || !c.refused && err != nil {
				t.Errorf("write: %v, want refused: %v", err, c.refused)
			}
		})
	}
}

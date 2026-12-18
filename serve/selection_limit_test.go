package serve_test

import (
	"math"
	"net/url"
	"strings"
	"testing"

	icechunk "github.com/solomonsealed/icechunk-go"
	"github.com/solomonsealed/icechunk-go/serve"
	"github.com/solomonsealed/icechunk-go/storage"
)

// GET /array/<path> bounds its answer by the product of the selection's
// shape, a uint64 that wraps: an array of 2^32 x 2^32 elements counts as 0
// elements and passes the MaxElements check.
func TestArrayElementCountOverflow(t *testing.T) {
	ctx := t.Context()
	repo, err := icechunk.Create(ctx, storage.NewMemory(nil), nil)
	if err != nil {
		t.Fatal(err)
	}
	s, err := repo.WritableSession(ctx, "main")
	if err != nil {
		t.Fatal(err)
	}
	doc := []byte(`{"zarr_format":3,"node_type":"array","shape":[4294967296,4294967296],"data_type":"int8",
		"chunk_grid":{"name":"regular","configuration":{"chunk_shape":[1024,1024]}},
		"chunk_key_encoding":{"name":"default","configuration":{"separator":"/"}},
		"fill_value":0,"codecs":[{"name":"bytes"}],"attributes":{}}`)
	if err := s.SetMetadata(ctx, "/big", doc); err != nil {
		t.Fatal(err)
	}
	if _, err := s.Commit(ctx, "big", nil); err != nil {
		t.Fatal(err)
	}
	for _, limit := range []uint64{0, math.MaxUint64} {
		svc := &serve.Service{Repo: repo, MaxElements: limit}
		u := &url.URL{Path: "/array/big"}
		resp := svc.Handle(ctx, &serve.Request{Method: "GET", URL: u})
		if resp.Status != 400 || !strings.Contains(string(resp.Body), "limit") {
			t.Errorf("limit %d: status %d, body %s; want 400 from MaxElements", limit, resp.Status, resp.Body)
		}
		// A zero-length selection has no elements, despite the large array shape.
		u.RawQuery = "slice=0:1,0:0"
		if resp := svc.Handle(ctx, &serve.Request{Method: "GET", URL: u}); resp.Status != 200 {
			t.Errorf("empty selection: status %d, body %s", resp.Status, resp.Body)
		}
	}
}

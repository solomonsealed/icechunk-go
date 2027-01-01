package serve

import (
	"context"
	"encoding/json"
	"fmt"
	"slices"
	"strings"
	"testing"

	icechunk "github.com/solomonsealed/icechunk-go"
	"github.com/solomonsealed/icechunk-go/storage"
)

// GET /chunks answers with at most MaxChunkRefs refs, which offset can page
// through. A client that asks for more than there are gets them all, and is
// told if they are too many for one answer.
func TestChunksLimit(t *testing.T) {
	ctx := context.Background()
	repo, err := icechunk.Create(ctx, storage.NewMemory(nil), nil)
	if err != nil {
		t.Fatal(err)
	}
	s := &Service{Repo: repo, WriteToken: "secret"}
	if r := do(t, s, "POST", "/arrays/a", "secret", `{"shape":[25],"chunk_shape":[1],"data_type":"int8"}`); r.Status != 201 {
		t.Fatalf("create: %d %s", r.Status, r.Body)
	}
	if r := do(t, s, "PUT", "/array/a", "secret", `{"shape":[25],"data":[`+strings.Repeat("1,", 24)+`1]}`); r.Status != 201 {
		t.Fatalf("write: %d %s", r.Status, r.Body)
	}
	for _, c := range []struct {
		most        int
		query       string
		first, last int // the refs of the answer, or
		refused     string
	}{
		{0, "", 0, 25, ""},
		{0, "limit=1000000000", 0, 25, ""},
		{25, "limit=1000000000", 0, 25, ""},
		{10, "", 0, 10, ""},
		{10, "limit=4", 0, 4, ""},
		{10, "limit=10", 0, 10, ""},
		{10, "limit=11", 0, 0, "limit of 10 chunk refs"},
		{10, "limit=1000000000", 0, 0, "limit of 10 chunk refs"},
		{10, "limit=10&offset=10", 10, 20, ""},
		{10, "limit=10&offset=20", 20, 25, ""},
		{10, "limit=1000000000&offset=20", 20, 25, ""},
		{10, "limit=1000000000&offset=14", 0, 0, "limit of 10 chunk refs"},
		{10, "offset=25", 25, 25, ""},
		{10, "offset=1000000000", 25, 25, ""},
		{10, "limit=0", 0, 0, `invalid limit "0"`},
		{10, "offset=-1", 0, 0, `invalid offset "-1"`},
		{10, "offset=x", 0, 0, `invalid offset "x"`},
	} {
		t.Run(fmt.Sprintf("%d %s", c.most, c.query), func(t *testing.T) {
			r := get(t, &Service{Repo: repo, MaxChunkRefs: c.most}, "/chunks/a?"+c.query, nil)
			if c.refused != "" {
				var e struct{ Error string }
				if json.Unmarshal(r.Body, &e); r.Status != 400 || !strings.Contains(e.Error, c.refused) {
					t.Errorf("%d %s, want 400 and %q", r.Status, r.Body, c.refused)
				}
				return
			}
			var refs []struct{ Coords []int }
			if err := json.Unmarshal(r.Body, &refs); r.Status != 200 || err != nil {
				t.Fatalf("%d %s, %v", r.Status, r.Body, err)
			}
			got, want := []int{}, []int{}
			for _, ref := range refs {
				got = append(got, ref.Coords...)
			}
			for i := c.first; i < c.last; i++ {
				want = append(want, i)
			}
			if !slices.Equal(got, want) {
				t.Errorf("chunks %v, want %v", got, want)
			}
		})
	}
}

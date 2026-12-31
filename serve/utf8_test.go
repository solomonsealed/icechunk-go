package serve

import (
	"bytes"
	"context"
	"slices"
	"strings"
	"testing"

	icechunk "github.com/solomonsealed/icechunk-go"
	"github.com/solomonsealed/icechunk-go/internal/format"
	"github.com/solomonsealed/icechunk-go/storage"
)

// A request that would store a string that is not UTF-8 answers 400 and
// stores nothing, chunks included (#112). JSON bodies are UTF-8 too: decoding
// another one would change it.
func TestWritesNotUTF8(t *testing.T) {
	ctx := context.Background()
	st := storage.NewMemory(nil)
	repo, err := icechunk.Create(ctx, st, nil)
	if err != nil {
		t.Fatal(err)
	}
	s := &Service{Repo: repo, WriteToken: "secret"}
	// Chunks of 1000 bytes are too large to be kept in a manifest.
	spec := `{"shape":[1000],"chunk_shape":[1000],"data_type":"int8","fill_value":0,"codecs":[{"name":"bytes"}],"attributes":{"a":"é"}}`
	ones := `{"shape":[1000],"data":[1` + strings.Repeat(",1", 999) + `]}`
	if r := do(t, s, "POST", "/arrays/w?message=caf%C3%A9", "secret", spec); r.Status != 201 {
		t.Fatalf("create: %d %s", r.Status, r.Body)
	}
	if r := do(t, s, "POST", "/arrays/text", "secret", `{"shape":[1],"data_type":"string"}`); r.Status != 201 {
		t.Fatalf("create: %d %s", r.Status, r.Body)
	}
	tip, keys := repoState(t, s, st)
	for _, c := range []struct{ name, method, target, body string }{
		{"message of a new array", "POST", "/arrays/b?message=caf%E9", spec},
		{"message of new values", "PUT", "/array/w?message=caf%E9", ones},
		{"path", "POST", "/arrays/caf%E9", spec},
		{"attribute", "POST", "/arrays/b", strings.Replace(spec, "é", "\xe9", 1)},
		{"value", "PUT", "/array/text", `{"shape":[1],"data":["caf` + "\xe9" + `"]}`},
	} {
		if r := do(t, s, c.method, c.target, "secret", c.body); r.Status != 400 || !bytes.Contains(r.Body, []byte("UTF-8")) {
			t.Errorf("%s: %d %s, want 400 and why", c.name, r.Status, r.Body)
		}
		if id, now := repoState(t, s, st); id != tip || !slices.Equal(now, keys) {
			t.Errorf("%s: main went from %s to %s, objects from %v to %v", c.name, tip, id, keys, now)
		}
	}
	if snap, err := repo.Snapshot(ctx, tip); err != nil || snap.Message() != "create array /text" {
		t.Errorf("last commit: %v", err)
	}
	if r := get(t, s, "/log", nil); !bytes.Contains(r.Body, []byte(`"café"`)) {
		t.Errorf("the log lacks the message café: %s", r.Body)
	}
}

// Values can be written to an array whose path is not UTF-8, as earlier
// versions stored it. The message that names it is.
func TestWriteToPathNotUTF8(t *testing.T) {
	ctx := context.Background()
	st := storage.NewMemory(nil)
	repo, err := icechunk.Create(ctx, st, nil)
	if err != nil {
		t.Fatal(err)
	}
	s := &Service{Repo: repo, WriteToken: "secret"}
	if r := do(t, s, "POST", "/arrays/caf_", "secret", `{"shape":[2],"data_type":"int8"}`); r.Status != 201 {
		t.Fatalf("create: %d %s", r.Status, r.Body)
	}
	id, _ := repoState(t, s, st)
	key := "snapshots/" + id.String()
	raw, err := st.Get(ctx, key, nil)
	if err != nil {
		t.Fatal(err)
	}
	h, buf, err := format.Decode(raw, format.FileTypeSnapshot, 0)
	if err != nil {
		t.Fatal(err)
	}
	if raw, err = format.Encode(format.FileTypeSnapshot, h.SpecVersion, bytes.Replace(buf, []byte("caf_"), []byte("caf\xe9"), 1)); err != nil {
		t.Fatal(err)
	}
	if _, err := st.Put(ctx, key, raw, nil); err != nil {
		t.Fatal(err)
	}
	if repo, err = icechunk.Open(ctx, st, nil); err != nil {
		t.Fatal(err)
	}
	s.Repo = repo
	if r := do(t, s, "PUT", "/array/caf%E9", "secret", `{"shape":[2],"data":[1,2]}`); r.Status != 201 {
		t.Fatalf("write: %d %s", r.Status, r.Body)
	}
	id, _ = repoState(t, s, st)
	if snap, err := repo.Snapshot(ctx, id); err != nil || snap.Message() != "write /caf\ufffd at [0]" {
		t.Errorf("message %q, %v", snap.Message(), err)
	}
}

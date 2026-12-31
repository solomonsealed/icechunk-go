package icechunk

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"maps"
	"reflect"
	"slices"
	"strings"
	"testing"
	"time"
	"unicode/utf8"

	"github.com/solomonsealed/icechunk-go/internal/fbs"
	"github.com/solomonsealed/icechunk-go/storage"
)

const latin1 = "caf\xe9" // "café" in ISO 8859-1

// arrayDoc is the zarr.json of an array with one attribute and one dimension
// name, which may hold any bytes.
func arrayDoc(attribute, dimension string) []byte {
	quote := func(s string) string {
		if b, _ := json.Marshal(s); utf8.ValidString(s) {
			return string(b)
		}
		return `"` + s + `"`
	}
	return []byte(`{"zarr_format":3,"node_type":"array","shape":[4],"data_type":"int8",
		"chunk_grid":{"name":"regular","configuration":{"chunk_shape":[1]}},
		"chunk_key_encoding":{"name":"default","configuration":{"separator":"/"}},
		"fill_value":0,"codecs":[{"name":"bytes"}],
		"attributes":{"a":` + quote(attribute) + `},"dimension_names":[` + quote(dimension) + `]}`)
}

// stringWrites store a string from a caller, one way each: prefix and text.
// The repository has an array at /a.
var stringWrites = []struct {
	name, prefix string
	write        func(ctx context.Context, r *Repository, s *Session, text string) error
}{
	{"commit message", "", func(ctx context.Context, r *Repository, s *Session, text string) error {
		_, err := s.Commit(ctx, text, &CommitOptions{AllowEmpty: true})
		return err
	}},
	{"metadata key", "", commitMetadata(func(text string) map[string]any { return map[string]any{text: 1} })},
	{"metadata value", "", commitMetadata(func(text string) map[string]any { return map[string]any{"k": text} })},
	{"metadata in a list", "", commitMetadata(func(text string) map[string]any { return map[string]any{"k": []string{"x", text}} })},
	{"metadata in a struct", "", commitMetadata(func(text string) map[string]any {
		return map[string]any{"k": &struct{ Name any }{text}}
	})},
	{"transaction message", "", func(ctx context.Context, r *Repository, s *Session, text string) error {
		_, err := r.Transaction(ctx, "main", text, uploadChunk, nil)
		return err
	}},
	{"transaction metadata", "", func(ctx context.Context, r *Repository, s *Session, text string) error {
		_, err := r.Transaction(ctx, "main", "m", uploadChunk, &CommitOptions{Metadata: map[string]any{"k": text}})
		return err
	}},
	{"rewrite message", "", func(ctx context.Context, r *Repository, s *Session, text string) error {
		_, err := r.RewriteManifests(ctx, "main", text, nil)
		return err
	}},
	{"branch", "", func(ctx context.Context, r *Repository, s *Session, text string) error {
		return r.CreateBranch(ctx, text, InitialSnapshotID)
	}},
	{"tag", "", func(ctx context.Context, r *Repository, s *Session, text string) error {
		return r.CreateTag(ctx, text, InitialSnapshotID)
	}},
	{"CreateGroup path", "/new/", func(ctx context.Context, r *Repository, s *Session, text string) error {
		return s.CreateGroup(ctx, "/new/"+text+"/below", nil)
	}},
	{"SetMetadata path", "/new", func(ctx context.Context, r *Repository, s *Session, text string) error {
		return s.SetMetadata(ctx, "/new"+text, arrayDoc("", ""))
	}},
	{"Store.Set path", "/new", func(ctx context.Context, r *Repository, s *Session, text string) error {
		return s.Store().Set(ctx, "new"+text+"/zarr.json", arrayDoc("", ""))
	}},
	{"Store.SetIfNotExists path", "/new", func(ctx context.Context, r *Repository, s *Session, text string) error {
		return s.Store().SetIfNotExists(ctx, "new"+text+"/zarr.json", arrayDoc("", ""))
	}},
	{"group attribute", "", func(ctx context.Context, r *Repository, s *Session, text string) error {
		return s.CreateGroup(ctx, "/g", map[string]any{"a": []any{text}})
	}},
	{"group attribute key", "", func(ctx context.Context, r *Repository, s *Session, text string) error {
		return s.CreateGroup(ctx, "/g", map[string]any{"a": map[string]int{text: 1}})
	}},
	{"attribute in a zarr.json", "", func(ctx context.Context, r *Repository, s *Session, text string) error {
		return s.SetMetadata(ctx, "/a", arrayDoc(text, ""))
	}},
	{"dimension name", "", func(ctx context.Context, r *Repository, s *Session, text string) error {
		return s.CreateNode(ctx, "/b", arrayDoc("", text))
	}},
	{"virtual chunk location", "s3://bucket/", func(ctx context.Context, r *Repository, s *Session, text string) error {
		return s.SetVirtualRef(ctx, "/a", []uint32{0}, VirtualRef{Location: "s3://bucket/" + text, Length: 1})
	}},
	{"virtual chunk ETag", "", func(ctx context.Context, r *Repository, s *Session, text string) error {
		return s.SetVirtualRef(ctx, "/a", []uint32{0}, VirtualRef{Location: "s3://bucket/x", Length: 1, ETag: text})
	}},
	{"split rule for paths", "", func(ctx context.Context, r *Repository, s *Session, text string) error {
		return r.SetManifestSplitting(ctx, []SplitRule{{Arrays: And(AnyArray(), PathMatches(text)), Dims: []DimSplit{{AnyDim(), 2}}}})
	}},
	{"split rule for dimensions", "", func(ctx context.Context, r *Repository, s *Session, text string) error {
		return r.SetManifestSplitting(ctx, []SplitRule{{Arrays: AnyArray(), Dims: []DimSplit{{DimensionName(text), 2}}}})
	}},
}

func commitMetadata(md func(text string) map[string]any) func(context.Context, *Repository, *Session, string) error {
	return func(ctx context.Context, r *Repository, s *Session, text string) error {
		_, err := s.Commit(ctx, "m", &CommitOptions{AllowEmpty: true, Metadata: md(text)})
		return err
	}
}

// uploadChunk stores a chunk too large for a manifest, which leaves an object
// behind even if the transaction then fails.
func uploadChunk(s *Session) error {
	return s.SetChunk(context.Background(), "/a", []uint32{1}, make([]byte, 1000))
}

// stringRepo returns a repository with an array at /a, and a session on it.
func stringRepo(t *testing.T) (*storage.Memory, *Repository, *Session) {
	t.Helper()
	ctx := t.Context()
	mem := storage.NewMemory(nil)
	r, err := Create(ctx, mem, nil)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := r.Transaction(ctx, "main", "array", func(s *Session) error { return s.CreateNode(ctx, "/a", arrayDoc("", "")) }, nil); err != nil {
		t.Fatal(err)
	}
	s, err := r.WritableSession(ctx, "main")
	if err != nil {
		t.Fatal(err)
	}
	return mem, r, s
}

// objectsOf returns every object in mem.
func objectsOf(t *testing.T, mem *storage.Memory) map[string][]byte {
	t.Helper()
	keys, err := mem.List(t.Context(), "")
	if err != nil {
		t.Fatal(err)
	}
	objects := map[string][]byte{}
	for _, k := range keys {
		if objects[k], err = mem.Get(t.Context(), k, nil); err != nil {
			t.Fatal(err)
		}
	}
	return objects
}

// stringsIn returns the strings a repository gives back.
func stringsIn(t *testing.T, r *Repository) (out []string) {
	t.Helper()
	ctx := t.Context()
	var add func(v any)
	add = func(v any) {
		switch x := v.(type) {
		case string:
			out = append(out, x)
		case []any:
			for _, e := range x {
				add(e)
			}
		case map[string]any:
			for k, e := range x {
				add(k)
				add(e)
			}
		}
	}
	r.Refresh()
	info, err := r.RepoInfo(ctx)
	if err != nil {
		t.Fatal(err)
	}
	add(info.Config)
	for _, s := range info.Snapshots {
		add(s.Message)
		add(s.Metadata)
	}
	out = append(out, info.BranchNames()...)
	out = append(out, info.TagNames()...)
	s, err := r.ReadonlySession(ctx, AtBranch("main"))
	if err != nil {
		t.Fatal(err)
	}
	nodes, err := s.Nodes()
	if err != nil {
		t.Fatal(err)
	}
	for _, n := range nodes {
		add(n.Path)
		attrs, err := s.Attributes(n.Path)
		if err != nil {
			t.Fatal(err)
		}
		add(attrs)
		if n.Type == ArrayNode {
			out = append(out, n.Array.DimensionNames...)
		}
	}
	ref, err := s.ChunkRef(ctx, "/a", []uint32{0})
	if err != nil {
		t.Fatal(err)
	}
	if ref != nil {
		out = append(out, ref.Location, ref.ETag)
	}
	return out
}

// A string that is not UTF-8 is refused wherever a caller hands one over, and
// nothing is stored: icechunk-python opens no file that holds one, so that a
// single commit message would shut it out of the whole repository (#112).
func TestStringsNotUTF8Refused(t *testing.T) {
	for _, w := range stringWrites {
		t.Run(w.name, func(t *testing.T) {
			mem, r, s := stringRepo(t)
			before := objectsOf(t, mem)
			// The second is the lone surrogate that Python calls "\ud800".
			for _, text := range []string{latin1, "\xed\xa0\x80"} {
				if err := w.write(t.Context(), r, s, text); !errors.Is(err, ErrNotUTF8) {
					t.Errorf("%q: %v, want ErrNotUTF8", text, err)
				}
			}
			if s.HasUncommittedChanges() {
				t.Error("the session keeps a part of the write")
			}
			if after := objectsOf(t, mem); !maps.EqualFunc(before, after, bytes.Equal) {
				t.Errorf("objects %v, had %v", slices.Sorted(maps.Keys(after)), slices.Sorted(maps.Keys(before)))
			}
		})
	}
	mem := storage.NewMemory(nil)
	cfg := &RepositoryConfig{ManifestSplitting: []SplitRule{{Arrays: NameMatches(latin1)}}}
	if _, err := CreateWithConfig(t.Context(), mem, nil, cfg); !errors.Is(err, ErrNotUTF8) || !errors.Is(err, ErrInvalidConfig) {
		t.Errorf("CreateWithConfig: %v, want ErrNotUTF8 and ErrInvalidConfig", err)
	}
	if n := len(objectsOf(t, mem)); n != 0 {
		t.Errorf("CreateWithConfig stored %d objects", n)
	}
}

// Every string that is UTF-8 is stored as it is, as upstream stores it. What
// icechunk-python reads is checked by testdata/check_go_writer.py.
func TestStringsUTF8Kept(t *testing.T) {
	for _, w := range stringWrites {
		t.Run(w.name, func(t *testing.T) {
			for _, text := range []string{"", "é", "e\u0301", "😀", "x/y", "x\ny", "a\x00b", "\ufffd\uffff\x7f\u0085\u2028"} {
				if w.prefix == "/new/" && text == "" {
					continue // no path
				}
				_, r, s := stringRepo(t)
				if err := w.write(t.Context(), r, s, text); err != nil {
					t.Errorf("%q: %v", text, err)
					continue
				}
				if s.HasUncommittedChanges() {
					if _, err := s.Commit(t.Context(), "m", nil); err != nil {
						t.Errorf("%q: %v", text, err)
					}
				}
				if got := stringsIn(t, r); !slices.Contains(got, w.prefix+text) {
					t.Errorf("%q is not among %q", w.prefix+text, got)
				}
			}
		})
	}
}

// JSON can hold half of a surrogate pair, which UTF-8 cannot. Upstream refuses
// one in a dimension name and keeps it in an attribute.
func TestHalfSurrogatePairs(t *testing.T) {
	for _, c := range []struct {
		escaped string
		ok      bool
	}{
		{`\ud800`, false}, {`x\uDC00y`, false}, {`\ude00\ud83d`, false}, {`\ud83d\ud83d\ude00`, false}, {`\\\udfff`, false},
		{`\ud83d\ude00`, true}, {`\uD83D\uDE00`, true}, {`\\ud800`, true}, {`\ufffd`, true}, {`\u00d8`, true},
	} {
		_, _, s := stringRepo(t)
		doc := bytes.Replace(arrayDoc("x", "@"), []byte("@"), []byte(c.escaped), 1)
		err := s.SetMetadata(t.Context(), "/b", doc)
		if c.ok && err != nil || !c.ok && (!errors.Is(err, ErrNotUTF8) || !errors.Is(err, ErrInvalidMetadata)) {
			t.Errorf("dimension name %s: %v", c.escaped, err)
		}
		doc = bytes.Replace(arrayDoc("@", "x"), []byte("@"), []byte(c.escaped), 1)
		if err := s.SetMetadata(t.Context(), "/c", doc); err != nil {
			t.Errorf("attribute %s: %v", c.escaped, err)
		}
		if n, err := s.Node("/c"); err != nil || !bytes.Equal(n.ZarrMetadata, doc) {
			t.Errorf("attribute %s: %v, stored %s", c.escaped, err, n.ZarrMetadata)
		}
	}
}

// A repository that holds such strings, as earlier versions wrote them, can
// still be read, and what they name changed and deleted.
func TestStoredStringsNotUTF8(t *testing.T) {
	ctx := t.Context()
	_, r, s := stringRepo(t)
	path := "/" + latin1
	s.cs.newNodes[path] = &Node{ID: randomNodeID(), Path: path, Type: ArrayNode, ZarrMetadata: arrayDoc("", ""),
		Array: &ArrayInfo{Shape: []DimensionShape{{ArrayLength: 4, NumChunks: 4}}, DimensionNames: []string{""}}}
	tip, err := s.Commit(ctx, "m", nil)
	if err != nil {
		t.Fatal(err)
	}
	if err := r.refUpdate(ctx, func(doc *repoDoc) (docUpdate, error) {
		doc.branches[latin1], doc.tags[latin1] = tip, tip
		for i := range doc.snapshots {
			doc.snapshots[i].message = latin1
			doc.snapshots[i].metadata = append(doc.snapshots[i].metadata, rawMetadataItem{name: latin1, value: doc.snapshots[0].metadata[0].value})
		}
		return docUpdate{typ: fbs.UpdateTypeBranchCreatedUpdate, name: latin1}, nil
	}); err != nil {
		t.Fatal(err)
	}
	if got := stringsIn(t, r); !slices.Contains(got, path) || !slices.Contains(got, latin1) {
		t.Errorf("the strings read are %q", got)
	}
	if _, err := r.ReadonlySession(ctx, AtTag(latin1)); err != nil {
		t.Error(err)
	}
	if s, err = r.WritableSession(ctx, latin1); err != nil {
		t.Fatal(err)
	}
	for _, step := range []struct {
		name string
		do   func() error
	}{
		{"SetChunk", func() error { return s.SetChunk(ctx, path, []uint32{0}, []byte{1}) }},
		{"SetMetadata", func() error { return s.SetMetadata(ctx, path, arrayDoc("new", "")) }},
		{"Commit", func() error { _, err := s.Commit(ctx, "m", nil); return err }},
		{"ResetBranch", func() error { return r.ResetBranch(ctx, latin1, tip) }},
		{"DeleteBranch", func() error { return r.DeleteBranch(ctx, latin1) }},
		{"DeleteTag", func() error { return r.DeleteTag(ctx, latin1) }},
	} {
		if err := step.do(); err != nil {
			t.Errorf("%s: %v", step.name, err)
		}
	}
}

type hexText string

func (h hexText) MarshalText() ([]byte, error) { return fmt.Appendf(nil, "%x", string(h)), nil }

type embedded struct{ Name string }

// checkValueUTF8 looks at what json.Marshal would store, and at nothing else.
func TestCheckValueUTF8(t *testing.T) {
	type name string
	for i, c := range []struct {
		v  any
		ok bool
	}{
		{nil, true},
		{map[string]any{"a": []any{nil, 1, 2.5, true, "é", json.Number("1"), (*string)(nil)}}, true},
		{[]byte(latin1), true}, // stored as base64
		{[3]byte{0xe9}, true},
		{time.Now(), true},
		{hexText(latin1), true},
		{map[hexText]*hexText{"é": new(hexText)}, true},
		{json.RawMessage(`"\ufffd"`), true},
		{struct {
			hidden, Left string `json:"-"`
			embedded
		}{latin1, latin1, embedded{"é"}}, true},
		{latin1, false},
		{name(latin1), false},
		{[]name{latin1}, false},
		{[1]any{latin1}, false},
		{map[name]int{latin1: 1}, false},
		{map[int]*[]string{1: {latin1}}, false},
		{json.RawMessage(`"` + latin1 + `"`), false},
		{&struct{ embedded }{embedded{latin1}}, false},
		{struct {
			X any `json:"x,omitempty"`
		}{latin1}, false},
	} {
		if _, err := json.Marshal(c.v); err != nil {
			t.Fatal(err)
		}
		if err := checkValueUTF8("value", reflect.ValueOf(c.v)); errors.Is(err, ErrNotUTF8) == c.ok {
			t.Errorf("case %d, %T: %v", i, c.v, err)
		}
	}
}

// A FlexBuffer ends a key at its first zero byte, so a key in a metadata
// value that holds one would come back cut off, as icechunk-python's do.
func TestMetadataKeyWithZeroByte(t *testing.T) {
	mem, _, s := stringRepo(t)
	before := objectsOf(t, mem)
	_, err := s.Commit(t.Context(), "m", &CommitOptions{AllowEmpty: true, Metadata: map[string]any{"k": map[string]any{"a\x00b": 1}}})
	if err == nil || !strings.Contains(err.Error(), "zero byte") {
		t.Errorf("got %v, want an error about the zero byte", err)
	}
	if after := objectsOf(t, mem); !maps.EqualFunc(before, after, bytes.Equal) {
		t.Error("the refused commit stored something")
	}
}

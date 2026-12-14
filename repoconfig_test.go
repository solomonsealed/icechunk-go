package icechunk

import (
	"context"
	"encoding/binary"
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"reflect"
	"slices"
	"testing"

	"github.com/solomonsealed/icechunk-go/internal/format"
	"github.com/solomonsealed/icechunk-go/storage"
)

// splittingRules are the rules of the "splitting" writer scenario
// (testdata/writer/scenarios.json), written with this module's API.
var splittingRules = []SplitRule{
	{PathMatches("/1m/"), []DimSplit{{DimensionName("y"), 2}, {DimensionName("x"), 3}}},
	{Or(NameMatches("^zz$"), And(PathMatches("first"), AnyArray())), []DimSplit{{Axis(0), 3}, {AnyDim(), 2}}},
	{And(PathMatches("^/other/"), Or()), []DimSplit{{AnyDim(), 1}}},
	{NameMatches("("), []DimSplit{{AnyDim(), 1}}},
	{PathMatches("^/(1m|other|first)/"), []DimSplit{{AnyDim(), 4}}},
}

// The config CreateWithConfig stores is the one icechunk-python stores for
// the same rules, value for value and FlexBuffer type for type, but for
// the storage settings upstream adds to it.
func TestSplitConfigLikeUpstream(t *testing.T) {
	raw, err := os.ReadFile("testdata/writer/initial/splitting/repo")
	if err != nil {
		t.Skip("splitting fixture not present")
	}
	doc, err := parseRepoDoc(raw, 0)
	if err != nil {
		t.Fatal(err)
	}
	want, err := format.FlexTypes(doc.config)
	if err != nil {
		t.Fatal(err)
	}
	enc, err := (&RepositoryConfig{ManifestSplitting: splittingRules}).encode()
	if err != nil {
		t.Fatal(err)
	}
	got, err := format.FlexTypes(enc)
	if err != nil {
		t.Fatal(err)
	}
	wm, _ := want.(map[string]any)
	gm, _ := got.(map[string]any)
	if wm["storage"] == nil || gm["storage"] != "Null" {
		t.Errorf("storage: upstream %v, go %v", wm["storage"], gm["storage"])
	}
	delete(wm, "storage")
	delete(gm, "storage")
	if !reflect.DeepEqual(gm, wm) {
		g, _ := json.MarshalIndent(gm, "", " ")
		w, _ := json.MarshalIndent(wm, "", " ")
		t.Errorf("config:\n%s\nupstream:\n%s", g, w)
	}
}

func TestEncodeRepositoryConfig(t *testing.T) {
	for _, cfg := range []*RepositoryConfig{nil, {}, {ManifestSplitting: []SplitRule{}}} {
		if enc, err := cfg.encode(); enc != nil || err != nil {
			t.Errorf("%v.encode() = %d bytes, %v; want nothing stored", cfg, len(enc), err)
		}
	}
	enc, err := (&RepositoryConfig{ManifestSplitting: []SplitRule{{AnyArray(), []DimSplit{{Axis(1), 7}}}}}).encode()
	if err != nil {
		t.Fatal(err)
	}
	doc, err := format.DecodeFlexBuffer(enc)
	if err != nil {
		t.Fatal(err)
	}
	got, _ := json.Marshal(doc)
	const want = `{"caching":null,"compression":null,"get_partial_values_concurrency":null,` +
		`"inline_chunk_threshold_bytes":null,"manifest":{"max_concurrent_manifest_fetches_during_commit":null,` +
		`"preload":null,"splitting":{"split_sizes":[["any_array",[{"condition":{"Axis":1},"num_chunks":7}]]]},` +
		`"virtual_chunk_location_compression":null},"max_concurrent_decodes":null,"max_concurrent_requests":null,` +
		`"num_updates_per_repo_info_file":null,"previous_file":null,"repo_update_retries":null,"storage":null,` +
		`"virtual_chunk_containers":null}`
	if string(got) != want {
		t.Errorf("config = %s\nwant %s", got, want)
	}
}

// Rules this module refuses to store, where upstream stores them anyway or
// cannot express them, and rules it stores as upstream does though they
// match nothing.
func TestSplitRuleValidation(t *testing.T) {
	ctx := context.Background()
	for name, rules := range map[string][]SplitRule{
		"zero array condition":  {{Dims: []DimSplit{{AnyDim(), 1}}}},
		"zero nested condition": {{Arrays: And(AnyArray(), Or(ArrayCondition{})), Dims: []DimSplit{{AnyDim(), 1}}}},
		"zero dim condition":    {{Arrays: AnyArray(), Dims: []DimSplit{{NumChunks: 1}}}},
		"negative axis":         {{Arrays: AnyArray(), Dims: []DimSplit{{Axis(-1), 1}}}},
		"zero num chunks":       {{Arrays: AnyArray(), Dims: []DimSplit{{AnyDim(), 0}}}},
	} {
		st := storage.NewMemory(nil)
		if _, err := CreateWithConfig(ctx, st, nil, &RepositoryConfig{ManifestSplitting: rules}); !errors.Is(err, ErrInvalidConfig) {
			t.Errorf("CreateWithConfig, %s: %v, want ErrInvalidConfig", name, err)
		}
		if _, err := Open(ctx, st, nil); err == nil {
			t.Errorf("CreateWithConfig, %s: created a repository", name)
		}
		repo, err := Create(ctx, st, nil)
		if err != nil {
			t.Fatal(err)
		}
		if err := repo.SetManifestSplitting(ctx, rules); !errors.Is(err, ErrInvalidConfig) {
			t.Errorf("SetManifestSplitting, %s: %v, want ErrInvalidConfig", name, err)
		}
	}
	accepted := []SplitRule{
		{NameMatches("("), []DimSplit{{AnyDim(), 1}}},
		{Or(), []DimSplit{{DimensionName("["), 2}}},
		{And(), nil},
	}
	repo, err := CreateWithConfig(ctx, storage.NewMemory(nil), nil, &RepositoryConfig{ManifestSplitting: accepted})
	if err != nil {
		t.Fatalf("CreateWithConfig with patterns that match nothing: %v", err)
	}
	if err := repo.SetManifestSplitting(ctx, accepted); err != nil {
		t.Errorf("SetManifestSplitting with patterns that match nothing: %v", err)
	}
}

// splitSizes follows upstream's get_split_sizes: every rule matching the
// array applies, and each dimension takes its size from the first rule with
// a condition matching it. The expectations were checked against
// icechunk-python 2.4.1.
func TestSplitSizes(t *testing.T) {
	config := func(raw string) any {
		var cfg any
		if err := json.Unmarshal([]byte(`{"manifest": {"splitting": {"split_sizes": `+raw+`}}}`), &cfg); err != nil {
			t.Fatal(err)
		}
		return cfg
	}
	node := func(path string, dims ...string) *Node {
		a := &ArrayInfo{DimensionNames: dims}
		for range dims {
			a.Shape = append(a.Shape, DimensionShape{ArrayLength: 9, NumChunks: 9})
		}
		return &Node{Path: path, Type: ArrayNode, Array: a}
	}
	nested := config(`[
		[{"or": [{"name_matches": {"regex": "^zz$"}}, {"and": [{"path_matches": {"regex": "first"}}, "any_array"]}]},
		 [{"condition": "Any", "num_chunks": 2}, {"condition": {"Axis": 0}, "num_chunks": 3}]],
		[{"path_matches": {"regex": ".*"}},
		 [{"condition": {"Axis": 0}, "num_chunks": 4}, {"condition": {"DimensionName": "^x$"}, "num_chunks": 5}]]]`)
	union := config(`[
		[{"path_matches": {"regex": "/1m/"}},
		 [{"condition": {"DimensionName": "y"}, "num_chunks": 2}, {"condition": {"DimensionName": "x"}, "num_chunks": 3}]],
		["any_array", [{"condition": "Any", "num_chunks": 4}]]]`)
	nothing := config(`[
		[{"name_matches": {"regex": "("}}, [{"condition": "Any", "num_chunks": 2}]],
		[{"or": []}, [{"condition": "Any", "num_chunks": 3}]],
		[{"and": []}, [{"condition": {"DimensionName": "("}, "num_chunks": 4}, {"condition": {"Axis": 1}, "num_chunks": 4294967295}]]]`)
	for _, c := range []struct {
		config any
		n      *Node
		want   []uint32
	}{
		{nil, node("/a", "x"), []uint32{0}},
		{nested, node("/first", ""), []uint32{2}},
		{nested, node("/second", "", "x", "y"), []uint32{4, 5, 0}},
		{nested, node("/zz", "", ""), []uint32{2, 2}},
		{union, node("/1m/a", "band", "y", "x"), []uint32{4, 2, 3}},
		{union, node("/1m/c", "yy", "lat_x"), []uint32{2, 3}},
		{union, node("/other/b", "yy", "xyz"), []uint32{4, 4}},
		{union, &Node{Path: "/1m/unnamed", Type: ArrayNode, Array: &ArrayInfo{Shape: make([]DimensionShape, 2)}}, []uint32{4, 4}},
		{nothing, node("/a/(", "y", "x"), []uint32{0, 0}},
	} {
		got, err := splitSizes(c.config, c.n)
		if err != nil || !slices.Equal(got, c.want) {
			t.Errorf("splitSizes(%s) = %v, %v; want %v", c.n.Path, got, err, c.want)
		}
	}
	// Upstream stores a split size of 0 but cannot commit the arrays it
	// applies to; neither can this module.
	zero := config(`[["any_array", [{"condition": {"Axis": 1}, "num_chunks": 0}]]]`)
	if _, err := splitSizes(zero, node("/a", "x")); err != nil {
		t.Errorf("split size 0 for a missing axis: %v", err)
	}
	if _, err := splitSizes(zero, node("/a", "x", "y")); !errors.Is(err, ErrInvalidConfig) {
		t.Errorf("split size 0: %v, want ErrInvalidConfig", err)
	}
}

func TestCreateWithConfig(t *testing.T) {
	ctx := context.Background()
	st := storage.NewMemory(nil)
	rules := []SplitRule{{PathMatches("^/a$"), []DimSplit{{AnyDim(), 10}}}}
	repo, err := CreateWithConfig(ctx, st, nil, &RepositoryConfig{ManifestSplitting: rules})
	if err != nil {
		t.Fatal(err)
	}
	info, err := repo.RepoInfo(ctx)
	if err != nil {
		t.Fatal(err)
	}
	got, _ := json.Marshal(storedSplitting(info.Config))
	if want := `{"split_sizes":[[{"path_matches":{"regex":"^/a$"}},[{"condition":"Any","num_chunks":10}]]]}`; string(got) != want {
		t.Errorf("stored splitting = %s, want %s", got, want)
	}
	if len(info.Updates) != 1 || info.Updates[0].Kind != "RepoInitialized" {
		t.Errorf("updates = %+v, want one RepoInitialized", info.Updates)
	}
	if _, err := CreateWithConfig(ctx, st, nil, &RepositoryConfig{ManifestSplitting: rules}); !errors.Is(err, ErrAlreadyExists) {
		t.Errorf("second CreateWithConfig: %v, want ErrAlreadyExists", err)
	}
	for _, cfg := range []*RepositoryConfig{nil, {}} {
		repo, err := CreateWithConfig(ctx, storage.NewMemory(nil), nil, cfg)
		if err != nil {
			t.Fatal(err)
		}
		info, err := repo.RepoInfo(ctx)
		if err != nil {
			t.Fatal(err)
		}
		if info.Config != nil {
			t.Errorf("CreateWithConfig(%v) stored config %v", cfg, info.Config)
		}
	}
}

// SetManifestSplitting replaces the splitting of the config icechunk-python
// stored for the "config" writer scenario and keeps every other setting.
func TestSetManifestSplittingKeepsSettings(t *testing.T) {
	ctx := context.Background()
	src := "testdata/writer/initial/config"
	if _, err := os.Stat(src); err != nil {
		t.Skip("config fixture not present")
	}
	dir := t.TempDir()
	if err := os.CopyFS(dir, os.DirFS(src)); err != nil {
		t.Fatal(err)
	}
	repo, err := Open(ctx, storage.NewLocal(dir), nil)
	if err != nil {
		t.Fatal(err)
	}
	before, err := repo.RepoInfo(ctx)
	if err != nil {
		t.Fatal(err)
	}
	rules := []SplitRule{{NameMatches("v"), []DimSplit{{DimensionName("^t$"), 5}}}}
	if err := repo.SetManifestSplitting(ctx, rules); err != nil {
		t.Fatal(err)
	}
	after, err := repo.RepoInfo(ctx)
	if err != nil {
		t.Fatal(err)
	}
	if after.Updates[0].Kind != "ConfigChanged" || len(after.Updates) != len(before.Updates)+1 {
		t.Errorf("updates = %+v, want a ConfigChanged added", after.Updates)
	}
	splitting, _ := json.Marshal(storedSplitting(after.Config))
	if want := `{"split_sizes":[[{"name_matches":{"regex":"v"}},[{"condition":{"DimensionName":"^t$"},"num_chunks":5}]]]}`; string(splitting) != want {
		t.Errorf("stored splitting = %s, want %s", splitting, want)
	}
	strip := func(cfg any) string {
		b, _ := json.Marshal(cfg)
		var m map[string]any
		_ = json.Unmarshal(b, &m)
		delete(m["manifest"].(map[string]any), "splitting")
		b, _ = json.Marshal(m)
		return string(b)
	}
	if b, a := strip(before.Config), strip(after.Config); a != b {
		t.Errorf("other settings changed:\n%s\nwas\n%s", a, b)
	}
	if err := repo.SetManifestSplitting(ctx, nil); err != nil {
		t.Fatal(err)
	}
	info, err := repo.RepoInfo(ctx)
	if err != nil {
		t.Fatal(err)
	}
	if got, _ := json.Marshal(storedSplitting(info.Config)); string(got) != `{"split_sizes":[]}` {
		t.Errorf("splitting without rules = %s", got)
	}
}

func TestSetManifestSplittingNeedsSpecV2(t *testing.T) {
	ctx := context.Background()
	src := "testdata/generated/features-v1"
	if _, err := os.Stat(src); err != nil {
		t.Skip("features-v1 fixture not present")
	}
	dir := t.TempDir()
	if err := os.CopyFS(dir, os.DirFS(src)); err != nil {
		t.Fatal(err)
	}
	repo, err := Open(ctx, storage.NewLocal(dir), nil)
	if err != nil {
		t.Fatal(err)
	}
	if err := repo.SetManifestSplitting(ctx, nil); err == nil {
		t.Error("SetManifestSplitting on a spec v1 repository succeeded")
	}
	if _, err := repo.RewriteManifests(ctx, "main", "rewrite", nil); err == nil {
		t.Error("RewriteManifests on a spec v1 repository succeeded")
	}
}

// int32Vector is the zarr.json of a 1-D uncompressed int32 array of n
// chunks of one element each.
func int32Vector(n int) []byte {
	return fmt.Appendf(nil, `{"zarr_format":3,"node_type":"array","shape":[%d],"data_type":"int32",
		"chunk_grid":{"name":"regular","configuration":{"chunk_shape":[1]}},
		"chunk_key_encoding":{"name":"default","configuration":{"separator":"/"}},
		"fill_value":0,"codecs":[{"name":"bytes","configuration":{"endian":"little"}}],
		"attributes":{},"dimension_names":["t"]}`, n)
}

func manifestsOf(t *testing.T, repo *Repository, id SnapshotID, path string) []ManifestRef {
	t.Helper()
	snap, err := repo.Snapshot(context.Background(), id)
	if err != nil {
		t.Fatal(err)
	}
	n, err := snap.Node(path)
	if err != nil {
		t.Fatal(err)
	}
	return n.Array.Manifests
}

func extentsOf(refs []ManifestRef) string {
	s := ""
	for _, r := range refs {
		s += fmt.Sprint(r.Extents)
	}
	return s
}

// A commit writes one manifest per split it changes and keeps the others;
// SetManifestSplitting applies to sessions opened afterwards, and
// RewriteManifests re-splits every array.
func TestManifestSplitting(t *testing.T) {
	ctx := context.Background()
	repo, err := CreateWithConfig(ctx, storage.NewMemory(nil), nil, &RepositoryConfig{ManifestSplitting: []SplitRule{
		{PathMatches("^/v$"), []DimSplit{{DimensionName("t"), 10}}},
	}})
	if err != nil {
		t.Fatal(err)
	}
	s, err := repo.WritableSession(ctx, "main")
	if err != nil {
		t.Fatal(err)
	}
	if err := s.SetMetadata(ctx, "/v", int32Vector(100)); err != nil {
		t.Fatal(err)
	}
	if err := s.SetMetadata(ctx, "/w", int32Vector(20)); err != nil {
		t.Fatal(err)
	}
	chunk := func(v int) []byte { return binary.LittleEndian.AppendUint32(nil, uint32(v)) }
	for i := range 100 {
		if err := s.SetChunk(ctx, "/v", []uint32{uint32(i)}, chunk(i+1)); err != nil {
			t.Fatal(err)
		}
	}
	for i := range 20 {
		if err := s.SetChunk(ctx, "/w", []uint32{uint32(i)}, chunk(i+1)); err != nil {
			t.Fatal(err)
		}
	}
	c1, err := s.Commit(ctx, "c1", nil)
	if err != nil {
		t.Fatal(err)
	}
	v1 := manifestsOf(t, repo, c1, "/v")
	if got := extentsOf(v1); got != "[{0 10}][{10 20}][{20 30}][{30 40}][{40 50}][{50 60}][{60 70}][{70 80}][{80 90}][{90 100}]" {
		t.Errorf("c1 /v manifests %s", got)
	}
	if got := extentsOf(manifestsOf(t, repo, c1, "/w")); got != "[{0 20}]" {
		t.Errorf("c1 /w manifests %s", got)
	}

	// Changing chunk 15 rewrites the manifest of split 1 alone; a session
	// opened before SetManifestSplitting keeps the rules it started with.
	s, err = repo.WritableSession(ctx, "main")
	if err != nil {
		t.Fatal(err)
	}
	if err := repo.SetManifestSplitting(ctx, []SplitRule{{AnyArray(), []DimSplit{{AnyDim(), 25}}}}); err != nil {
		t.Fatal(err)
	}
	if err := s.SetChunk(ctx, "/v", []uint32{15}, chunk(-1)); err != nil {
		t.Fatal(err)
	}
	c2, err := s.Commit(ctx, "c2", nil)
	if err != nil {
		t.Fatal(err)
	}
	v2 := manifestsOf(t, repo, c2, "/v")
	if extentsOf(v2) != extentsOf(v1) {
		t.Errorf("c2 /v manifests %s", extentsOf(v2))
	}
	for i := range v2 {
		if changed := v2[i].ID != v1[i].ID; changed != (i == 1) {
			t.Errorf("c2 manifest %d changed: %v", i, changed)
		}
	}

	// RewriteManifests splits every array by the new rules.
	if _, err := repo.RewriteManifests(ctx, "main", "rewrite", &CommitOptions{Rebase: true}); !errors.Is(err, errRewriteRebase) {
		t.Errorf("RewriteManifests with Rebase: %v", err)
	}
	c3, err := repo.RewriteManifests(ctx, "main", "rewrite", &CommitOptions{Metadata: map[string]any{"by": "test"}})
	if err != nil {
		t.Fatal(err)
	}
	if got := extentsOf(manifestsOf(t, repo, c3, "/v")); got != "[{0 25}][{25 50}][{50 75}][{75 100}]" {
		t.Errorf("rewritten /v manifests %s", got)
	}
	if got := extentsOf(manifestsOf(t, repo, c3, "/w")); got != "[{0 20}]" {
		t.Errorf("rewritten /w manifests %s", got)
	}
	snap, err := repo.Snapshot(ctx, c3)
	if err != nil {
		t.Fatal(err)
	}
	md, err := snap.Metadata()
	if err != nil {
		t.Fatal(err)
	}
	got, _ := json.Marshal(md)
	if want := `{"__icechunk":{"splitting_config":{"split_sizes":[["any_array",[{"condition":"Any","num_chunks":25}]]]}},"by":"test"}`; string(got) != want {
		t.Errorf("rewrite metadata = %s, want %s", got, want)
	}
	rs, err := repo.ReadonlySession(ctx, AtSnapshot(c3))
	if err != nil {
		t.Fatal(err)
	}
	for i := range 100 {
		want := chunk(i + 1)
		if i == 15 {
			want = chunk(-1)
		}
		data, err := rs.Store().Get(ctx, fmt.Sprintf("v/c/%d", i))
		if err != nil || !slices.Equal(data, want) {
			t.Fatalf("chunk %d = %v, %v; want %v", i, data, err, want)
		}
	}
}

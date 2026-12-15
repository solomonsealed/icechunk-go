package icechunk

import (
	"context"
	"regexp"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/solomonsealed/icechunk-go/storage"
)

// Settings merge as upstream's Settings::merge: the config given to Open
// over the persisted one, field by field, and the metadata and chunks
// classes fall back to the storage class.
func TestResolveWriteSettings(t *testing.T) {
	on, off := true, false
	persisted := map[string]any{"storage": map[string]any{
		"storage_class": "STANDARD_IA", "metadata_storage_class": nil, "chunks_storage_class": "INTELLIGENT_TIERING",
		"unsafe_use_metadata": false, "unsafe_use_conditional_update": false,
	}}
	for _, c := range []struct {
		name     string
		config   any
		override StorageSettings
		want     writeSettings
	}{
		{"none", nil, StorageSettings{}, writeSettings{metadata: true}},
		{"no storage entry", map[string]any{"inline_chunk_threshold_bytes": uint64(64)}, StorageSettings{}, writeSettings{metadata: true}},
		{"persisted", persisted, StorageSettings{},
			writeSettings{storageClass: "STANDARD_IA", metadataClass: "STANDARD_IA", chunksClass: "INTELLIGENT_TIERING"}},
		{"overridden", persisted, StorageSettings{StorageClass: "ONEZONE_IA", MetadataStorageClass: "GLACIER_IR", UnsafeUseMetadata: &on},
			writeSettings{storageClass: "ONEZONE_IA", metadataClass: "GLACIER_IR", chunksClass: "INTELLIGENT_TIERING", metadata: true}},
		{"override only", nil, StorageSettings{ChunksStorageClass: "X", UnsafeUseMetadata: &off},
			writeSettings{chunksClass: "X"}},
	} {
		if got := resolveWriteSettings(c.config, c.override); got != c.want {
			t.Errorf("%s: %+v, want %+v", c.name, got, c.want)
		}
	}

	w := writeSettings{storageClass: "S", metadataClass: "M", chunksClass: "C", metadata: true}
	if o := w.chunk(); o.StorageClass != "C" || o.Metadata != nil || o.IfMatch != "" {
		t.Errorf("chunk: %+v", o)
	}
	if o := (writeSettings{metadata: true}).chunk(); o != nil {
		t.Errorf("chunk without a class: %+v", o)
	}
	if o := w.file(fileTypeManifest); o.StorageClass != "M" || o.Metadata["icfiletype"] != "manifest" || o.Metadata["icspecver"] != "2" ||
		o.Metadata["icclient"] != "ic-2.4.1" || o.Metadata["iccompalg"] != "zstd" || len(o.Metadata) != 4 {
		t.Errorf("file: %+v", o)
	}
	uuid := regexp.MustCompile(`^[0-9a-f]{8}-[0-9a-f]{4}-4[0-9a-f]{3}-[89ab][0-9a-f]{3}-[0-9a-f]{12}$`)
	a, b := w.repoInfo(2, storage.PutOptions{IfMatch: "v"}), w.repoInfo(2, storage.PutOptions{IfNotExists: true})
	if a.StorageClass != "S" || a.IfMatch != "v" || a.Metadata["icfiletype"] != "repo-info" || !uuid.MatchString(a.Metadata[storage.WriteIDMetadataKey]) ||
		!b.IfNotExists || a.Metadata[storage.WriteIDMetadataKey] == b.Metadata[storage.WriteIDMetadataKey] {
		t.Errorf("conditional repo info writes: %+v, %+v", a, b)
	}
	if o := w.repoInfo(2, storage.PutOptions{}); o.Metadata[storage.WriteIDMetadataKey] != "" || len(o.Metadata) != 4 {
		t.Errorf("repo info backup: %+v", o)
	}
	if o := (writeSettings{}).repoInfo(2, storage.PutOptions{IfMatch: "v"}); o.Metadata != nil {
		t.Errorf("repo info without metadata: %+v", o)
	}
}

// Retries merge as the other settings: those of Options over the persisted
// storage.retries (as icechunk-python 2.4.1 persists it), field by field.
// Fields set in neither stay zero, for the storage's defaults.
func TestResolveRetries(t *testing.T) {
	persisted := func(r any) map[string]any {
		return map[string]any{"storage": map[string]any{"storage_class": nil, "retries": r}}
	}
	full := persisted(map[string]any{"max_tries": uint64(3), "initial_backoff_ms": uint64(50), "max_backoff_ms": int64(2000)})
	for _, c := range []struct {
		name     string
		config   any
		override storage.Retries
		want     storage.Retries
	}{
		{"none", nil, storage.Retries{}, storage.Retries{}},
		{"no storage entry", map[string]any{"repo_update_retries": nil}, storage.Retries{}, storage.Retries{}},
		{"no retries", persisted(nil), storage.Retries{}, storage.Retries{}},
		{"persisted", full, storage.Retries{}, storage.Retries{MaxTries: 3, InitialBackoff: 50 * time.Millisecond, MaxBackoff: 2 * time.Second}},
		{"partial", persisted(map[string]any{"max_tries": uint64(1), "initial_backoff_ms": nil}), storage.Retries{},
			storage.Retries{MaxTries: 1}},
		// Upstream waits no time at all; 0 here would be the default.
		{"no waits", persisted(map[string]any{"initial_backoff_ms": uint64(0), "max_backoff_ms": uint64(0)}), storage.Retries{},
			storage.Retries{InitialBackoff: time.Nanosecond, MaxBackoff: time.Nanosecond}},
		{"overridden", full, storage.Retries{MaxTries: 20, MaxBackoff: time.Minute},
			storage.Retries{MaxTries: 20, InitialBackoff: 50 * time.Millisecond, MaxBackoff: time.Minute}},
		{"override only", nil, storage.Retries{InitialBackoff: time.Second}, storage.Retries{InitialBackoff: time.Second}},
	} {
		if got := resolveRetries(c.config, c.override); got != c.want {
			t.Errorf("%s: %+v, want %+v", c.name, got, c.want)
		}
	}
}

// retriesStore records the retries each request asks of the storage.
type retriesStore struct {
	*storage.Memory
	mu   sync.Mutex
	seen map[string]storage.Retries
}

func (s *retriesStore) note(ctx context.Context, op, key string) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.seen[op+" "+key] = storage.RetriesOf(ctx)
}

func (s *retriesStore) Get(ctx context.Context, key string, opts *storage.GetOptions) ([]byte, error) {
	s.note(ctx, "GET", key)
	return s.Memory.Get(ctx, key, opts)
}

func (s *retriesStore) GetVersion(ctx context.Context, key string) ([]byte, string, error) {
	s.note(ctx, "GET", key)
	return s.Memory.GetVersion(ctx, key)
}

func (s *retriesStore) Put(ctx context.Context, key string, data []byte, opts *storage.PutOptions) (string, error) {
	s.note(ctx, "PUT", key)
	return s.Memory.Put(ctx, key, data, opts)
}

// Every request of a repository, from its creation on, is retried as its
// storage settings say, whatever the caller's context says.
func TestRepositoryRequestRetries(t *testing.T) {
	want := storage.Retries{MaxTries: 3, InitialBackoff: time.Second, MaxBackoff: 3 * time.Minute}
	callers := storage.WithRetries(context.Background(), storage.Retries{MaxTries: 7})
	st := &retriesStore{Memory: storage.NewMemory(nil), seen: map[string]storage.Retries{}}
	r, err := Create(callers, st, &Options{StorageSettings: StorageSettings{Retries: storage.Retries{MaxTries: 3, InitialBackoff: time.Second}}})
	if err != nil {
		t.Fatal(err)
	}
	s, err := r.WritableSession(callers, "main")
	if err != nil {
		t.Fatal(err)
	}
	// A chunk above the inline threshold, so that it is stored on its own.
	st2 := s.Store()
	if err := st2.Set(callers, "a/zarr.json", []byte(`{"zarr_format":3,"node_type":"array","shape":[1024],"data_type":"int8",
		"chunk_grid":{"name":"regular","configuration":{"chunk_shape":[1024]}},
		"chunk_key_encoding":{"name":"default","configuration":{"separator":"/"}},
		"fill_value":0,"codecs":[{"name":"bytes"}],"attributes":{}}`)); err != nil {
		t.Fatal(err)
	}
	if err := st2.Set(callers, "a/c/0", make([]byte, 1024)); err != nil {
		t.Fatal(err)
	}
	if _, err := s.Commit(callers, "c", nil); err != nil {
		t.Fatal(err)
	}
	r2, err := Open(callers, st, &Options{StorageSettings: StorageSettings{Retries: storage.Retries{MaxTries: 3, InitialBackoff: time.Second}}})
	if err != nil {
		t.Fatal(err)
	}
	rs, err := r2.ReadonlySession(callers, AtBranch("main"))
	if err != nil {
		t.Fatal(err)
	}
	if data, err := rs.Store().Get(callers, "a/c/0"); err != nil || len(data) != 1024 {
		t.Fatalf("chunk: %d bytes, %v", len(data), err)
	}
	kinds := map[string]bool{}
	for k, got := range st.seen {
		kinds[strings.SplitN(strings.TrimPrefix(strings.TrimPrefix(k, "GET "), "PUT "), "/", 2)[0]] = true
		if got != want {
			t.Errorf("%s: %+v, want %+v", k, got, want)
		}
	}
	for _, k := range []string{"repo", "snapshots", "transactions", "manifests", "chunks"} {
		if !kinds[k] {
			t.Errorf("no request for %s seen: %v", k, st.seen)
		}
	}
}

// The settings of Options override the persisted ones, field by field; with
// neither, the caller's context says how requests are retried.
func TestRepositoryRetriesMerge(t *testing.T) {
	callers := storage.WithRetries(context.Background(), storage.Retries{MaxTries: 7})
	r := &Repository{info: &RepoInfo{Config: map[string]any{"storage": map[string]any{"retries": map[string]any{
		"max_tries": uint64(5), "initial_backoff_ms": uint64(20), "max_backoff_ms": uint64(60_000),
	}}}}}
	r.opts.StorageSettings.Retries.MaxBackoff = time.Hour
	want := storage.Retries{MaxTries: 5, InitialBackoff: 20 * time.Millisecond, MaxBackoff: time.Hour}
	for name, ctx := range map[string]context.Context{
		"req": r.req(callers), "reqArray": r.reqArray(callers, "/a"), "reqChunk": r.reqChunk(callers, "/a", []uint32{0}),
		"req of an attributed request": r.req(storage.WithUserAgent(callers, "x")),
	} {
		if got := storage.RetriesOf(ctx); got != want {
			t.Errorf("%s: %+v, want %+v", name, got, want)
		}
	}
	r.info, r.opts.StorageSettings.Retries = nil, storage.Retries{}
	if got := storage.RetriesOf(r.req(callers)); got.MaxTries != 7 {
		t.Errorf("no settings: %+v, want the caller's", got)
	}
}

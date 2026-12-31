package gcsstore_test

import (
	"context"
	"crypto/md5"
	"errors"
	"fmt"
	"net/http"
	"net/http/httptest"
	"os"
	"slices"
	"strconv"
	"sync"
	"testing"
	"time"

	gcs "cloud.google.com/go/storage"
	icechunk "github.com/solomonsealed/icechunk-go"
	"github.com/solomonsealed/icechunk-go/storage"
	"github.com/solomonsealed/icechunk-go/storage/gcsstore"
	"github.com/solomonsealed/icechunk-go/storage/storagetest"
	"google.golang.org/api/option"
)

// emulator returns a client of the GCS emulator STORAGE_EMULATOR_HOST
// names (such as fake-gcs-server) and a new bucket in it, or skips the
// test.
func emulator(t *testing.T) (*gcs.Client, string) {
	t.Helper()
	if os.Getenv("STORAGE_EMULATOR_HOST") == "" {
		t.Skip("STORAGE_EMULATOR_HOST is not set (e.g. localhost:4443 for fake-gcs-server)")
	}
	ctx := context.Background()
	client, err := gcs.NewClient(ctx)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { client.Close() })
	bucket := fmt.Sprintf("icechunk-%d", time.Now().UnixNano())
	if err := client.Bucket(bucket).Create(ctx, "test", nil); err != nil {
		t.Fatal(err)
	}
	return client, bucket
}

// The store answers as the other storages do (storage/storagetest).
func TestContract(t *testing.T) {
	client, bucket := emulator(t)
	storagetest.Run(t, gcsstore.NewWithClient(client, bucket, "repo"), storagetest.Options{})
}

// Objects keep their storage class and user metadata, and copies keep the
// source's metadata, given a storage class or not. (fake-gcs-server gives
// every copy the STANDARD class, so the copy's class is not checked.)
func TestClassAndMetadata(t *testing.T) {
	client, bucket := emulator(t)
	ctx := context.Background()
	st := gcsstore.NewWithClient(client, bucket, "repo")
	md := map[string]string{"icfiletype": "repo-info"}
	v, err := st.Put(ctx, "src", []byte("data"), &storage.PutOptions{StorageClass: "NEARLINE", Metadata: md})
	if err != nil {
		t.Fatal(err)
	}
	attrs, err := client.Bucket(bucket).Object("repo/src").Attrs(ctx)
	if err != nil || attrs.Metadata["icfiletype"] != "repo-info" || attrs.StorageClass != "NEARLINE" {
		t.Fatalf("written with metadata %v and class NEARLINE: %+v, %v", md, attrs, err)
	}
	for _, class := range []string{"", "COLDLINE"} {
		dst := "dst" + class
		if _, err := st.Copy(ctx, "src", dst, &storage.PutOptions{IfMatch: v, StorageClass: class}); err != nil {
			t.Fatal(err)
		}
		attrs, err := client.Bucket(bucket).Object("repo/" + dst).Attrs(ctx)
		if err != nil {
			t.Fatal(err)
		}
		if attrs.Metadata["icfiletype"] != "repo-info" {
			t.Errorf("copy with storage class %q: metadata %v, want %v", class, attrs.Metadata, md)
		}
	}
}

// A repository on GCS takes commits, and reads back what they wrote.
func TestRepository(t *testing.T) {
	client, bucket := emulator(t)
	ctx := context.Background()
	st := gcsstore.NewWithClient(client, bucket, "repos/weather")
	repo, err := icechunk.Create(ctx, st, nil)
	if err != nil {
		t.Fatal(err)
	}
	array := []byte(`{"zarr_format":3,"node_type":"array","shape":[4],"data_type":"uint8",
		"chunk_grid":{"name":"regular","configuration":{"chunk_shape":[2]}},
		"chunk_key_encoding":{"name":"default","configuration":{"separator":"/"}},
		"fill_value":0,"codecs":[{"name":"bytes"}],"attributes":{}}`)
	for i, chunk := range [][]byte{{1, 2}, {3, 4}} {
		s, err := repo.WritableSession(ctx, "main")
		if err != nil {
			t.Fatal(err)
		}
		if i == 0 {
			if err := s.CreateNode(ctx, "/a", array); err != nil {
				t.Fatal(err)
			}
		}
		if err := s.SetChunk(ctx, "/a", []uint32{uint32(i)}, chunk); err != nil {
			t.Fatal(err)
		}
		if _, err := s.Commit(ctx, fmt.Sprint("commit ", i), nil); err != nil {
			t.Fatal(err)
		}
	}
	repo, err = icechunk.Open(ctx, gcsstore.NewWithClient(client, bucket, "repos/weather"), nil)
	if err != nil {
		t.Fatal(err)
	}
	s, err := repo.ReadonlySession(ctx, icechunk.AtBranch("main"))
	if err != nil {
		t.Fatal(err)
	}
	for i, want := range []string{"\x01\x02", "\x03\x04"} {
		if got, err := s.Store().Get(ctx, fmt.Sprintf("a/c/%d", i)); err != nil || string(got) != want {
			t.Errorf("chunk %d: %q, %v", i, got, err)
		}
	}
	if keys, err := st.List(ctx, "snapshots/"); err != nil || len(keys) != 3 {
		t.Errorf("snapshots: %q, %v", keys, err)
	}
}

// Requests GCS throttles are tried again as storage.Retry says, and fail
// with storage.ErrThrottled once the tries run out.
func TestRetries(t *testing.T) {
	var mu sync.Mutex
	requests := 0
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		mu.Lock()
		requests++
		n := requests
		mu.Unlock()
		if n%2 == 1 {
			http.Error(w, `{"error":{"code":503,"message":"try again"}}`, http.StatusServiceUnavailable)
			return
		}
		w.Header().Set("X-Goog-Generation", "7")
		w.Write([]byte("data"))
	}))
	defer srv.Close()
	ctx := context.Background()
	st, err := gcsstore.New(ctx, gcsstore.Config{Bucket: "b", Anonymous: true}, option.WithEndpoint(srv.URL+"/storage/v1/"))
	if err != nil {
		t.Fatal(err)
	}
	fast := storage.Retries{MaxTries: 2, InitialBackoff: time.Millisecond}
	data, err := st.Get(storage.WithRetries(ctx, fast), "k", nil)
	if err != nil || string(data) != "data" {
		t.Fatalf("Get after a 503: %q, %v", data, err)
	}
	once := storage.Retries{MaxTries: 1}
	if _, err := st.Get(storage.WithRetries(ctx, once), "k", nil); !errors.Is(err, storage.ErrThrottled) {
		t.Errorf("Get with one try, answered 503: %v, want ErrThrottled", err)
	}
	mu.Lock()
	defer mu.Unlock()
	if requests != 3 {
		t.Errorf("%d requests, want 3", requests)
	}
}

// A read with a storage.LastRead has GCS send the object only if its content is
// another. GetVersion returns the generation of the last write whatever it wrote.
func TestUnchangedObjectIsNotSent(t *testing.T) {
	content, generation := "one", 1
	var answers []int
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		etag := fmt.Sprintf(`"%x"`, md5.Sum([]byte(content)))
		w.Header().Set("ETag", etag)
		w.Header().Set("X-Goog-Generation", strconv.Itoa(generation))
		if r.Header.Get("If-None-Match") == etag {
			answers = append(answers, 304)
			w.WriteHeader(http.StatusNotModified)
			return
		}
		answers = append(answers, 200)
		w.Write([]byte(content))
	}))
	defer srv.Close()
	ctx := storage.WithLastRead(context.Background(), &storage.LastRead{})
	st, err := gcsstore.New(ctx, gcsstore.Config{Bucket: "b", Anonymous: true}, option.WithEndpoint(srv.URL+"/storage/v1/"))
	if err != nil {
		t.Fatal(err)
	}
	for _, c := range []struct {
		content string
		answers []int
	}{
		{"one", []int{200, 304, 200}},
		{"two", []int{200, 304, 200}},
		{"two", []int{304, 304, 200}}, // written again
	} {
		content, answers = c.content, nil
		for range 2 {
			if data, err := st.Get(ctx, "k", nil); err != nil || string(data) != content {
				t.Errorf("Get = %q, %v, want %q", data, err, content)
			}
		}
		if data, v, err := st.GetVersion(ctx, "k"); err != nil || string(data) != content || v != strconv.Itoa(generation) {
			t.Errorf("GetVersion = %q, %q, %v, want %q, %d", data, v, err, content, generation)
		}
		if !slices.Equal(answers, c.answers) {
			t.Errorf("generation %d: answers %d, want %d", generation, answers, c.answers)
		}
		generation++
	}
}

// Credentials are one of upstream's kinds, or none.
func TestConfig(t *testing.T) {
	ctx := context.Background()
	if _, err := gcsstore.New(ctx, gcsstore.Config{Bucket: "b", Anonymous: true, BearerToken: "t"}); err == nil {
		t.Error("two kinds of credentials accepted")
	}
	if _, err := gcsstore.New(ctx, gcsstore.Config{Anonymous: true}); err == nil {
		t.Error("no bucket accepted")
	}
}

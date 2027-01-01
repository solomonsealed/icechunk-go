package azurestore_test

import (
	"context"
	"crypto/rand"
	"errors"
	"fmt"
	"io"
	"net"
	"net/http"
	"net/http/httptest"
	"os"
	"slices"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/Azure/azure-sdk-for-go/sdk/azcore"
	"github.com/Azure/azure-sdk-for-go/sdk/storage/azblob"
	"github.com/Azure/azure-sdk-for-go/sdk/storage/azblob/blob"
	"github.com/Azure/azure-sdk-for-go/sdk/storage/azblob/container"
	"github.com/Azure/azure-sdk-for-go/sdk/storage/azblob/sas"
	icechunk "github.com/solomonsealed/icechunk-go"
	"github.com/solomonsealed/icechunk-go/storage"
	"github.com/solomonsealed/icechunk-go/storage/azurestore"
	"github.com/solomonsealed/icechunk-go/storage/storagetest"
)

// This is Azurite's public development key, never a production credential.
const emulatorKey = "Eby8vdM02xNOcqFlqUwJPLlmEtlCDXJ1OUzFT50uSRZ6IFsuFq2UVErCz4I6tq/K1SZFPTOtr/KBHBeksoGMGw=="

func emulator(t *testing.T) (azurestore.Config, *container.Client) {
	t.Helper()
	endpoint := os.Getenv("ICECHUNK_AZURITE_ENDPOINT")
	if endpoint == "" {
		t.Skip("ICECHUNK_AZURITE_ENDPOINT is not set (e.g. http://127.0.0.1:10000/devstoreaccount1)")
	}
	cfg := azurestore.Config{
		Account:   "devstoreaccount1",
		Container: "icechunk-" + strings.ToLower(rand.Text()),
		Prefix:    "repos/weather",
		Endpoint:  endpoint,
		AccessKey: emulatorKey,
	}
	cred, err := azblob.NewSharedKeyCredential(cfg.Account, cfg.AccessKey)
	if err != nil {
		t.Fatal(err)
	}
	client, err := azblob.NewClientWithSharedKeyCredential(endpoint, cred, nil)
	if err != nil {
		t.Fatal(err)
	}
	c := client.ServiceClient().NewContainerClient(cfg.Container)
	if _, err := c.Create(t.Context(), nil); err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		defer cancel()
		if _, err := c.Delete(ctx, nil); err != nil {
			t.Errorf("removing the test container: %v", err)
		}
	})
	return cfg, c
}

func newStore(t *testing.T, cfg azurestore.Config, opts *azblob.ClientOptions) *azurestore.Store {
	t.Helper()
	s, err := azurestore.New(cfg, opts)
	if err != nil {
		t.Fatal(err)
	}
	return s
}

func TestContract(t *testing.T) {
	cfg, _ := emulator(t)
	storagetest.Run(t, newStore(t, cfg, nil), storagetest.Options{})
}

func TestTierAndMetadata(t *testing.T) {
	cfg, c := emulator(t)
	ctx := t.Context()
	s := newStore(t, cfg, nil)
	for _, src := range []string{"source", "directory with spaces/100%#+"} {
		v, err := s.Put(ctx, src, []byte("data"), &storage.PutOptions{
			StorageClass: "Cool",
			Metadata:     map[string]string{"icfiletype": "repo-info"},
		})
		if err != nil {
			t.Fatal(err)
		}
		dst := src + "-copy"
		if _, err := s.Copy(ctx, src, dst, &storage.PutOptions{StorageClass: "Hot", IfMatch: v}); err != nil {
			t.Fatal(err)
		}
		for key, tier := range map[string]blob.AccessTier{src: blob.AccessTierCool, dst: blob.AccessTierHot} {
			a, err := c.NewBlobClient(cfg.Prefix+"/"+key).GetProperties(ctx, nil)
			if err != nil {
				t.Fatal(err)
			}
			fileType := ""
			for name, value := range a.Metadata {
				if strings.EqualFold(name, "icfiletype") && value != nil {
					fileType = *value
				}
			}
			if a.AccessTier == nil || *a.AccessTier != string(tier) {
				t.Errorf("%q does not have tier %s", key, tier)
			}
			if fileType != "repo-info" {
				t.Errorf("%q has file type %q, want repo-info", key, fileType)
			}
		}
	}
}

type transportFunc func(*http.Request) (*http.Response, error)

func (f transportFunc) Do(req *http.Request) (*http.Response, error) { return f(req) }

// Readers that read together and then decode together keep the connections
// that they need, unless the options have a transport of their own.
func TestConnectionsAreKept(t *testing.T) {
	const readers, rounds = 16, 5
	var conns, own atomic.Int64
	var arrived sync.WaitGroup // of the requests of a round, so that each takes a connection
	srv := httptest.NewUnstartedServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		arrived.Done()
		arrived.Wait()
		w.Write([]byte("0123456789"))
	}))
	srv.Config.ConnState = func(_ net.Conn, s http.ConnState) {
		if s == http.StateNew {
			conns.Add(1)
		}
	}
	srv.Start()
	defer srv.Close()
	cfg := azurestore.Config{Account: "account", Container: "data", Endpoint: srv.URL, Anonymous: true}
	read := func(opts *azblob.ClientOptions) {
		st := newStore(t, cfg, opts)
		for range rounds {
			arrived.Add(readers)
			var wg sync.WaitGroup
			for range readers {
				wg.Go(func() {
					if _, err := st.Get(t.Context(), "x", nil); err != nil {
						t.Error(err)
					}
				})
			}
			wg.Wait()
		}
	}
	read(nil)
	if n := conns.Load(); n > readers {
		t.Errorf("%d readers opened %d connections in %d rounds", readers, n, rounds)
	}
	read(&azblob.ClientOptions{ClientOptions: azcore.ClientOptions{Transport: transportFunc(func(req *http.Request) (*http.Response, error) {
		own.Add(1)
		return http.DefaultClient.Do(req)
	})}})
	if n := own.Load(); n != readers*rounds {
		t.Errorf("%d of %d requests went through the transport of the options", n, readers*rounds)
	}
}

func TestConditionalWriteReadBack(t *testing.T) {
	cfg, _ := emulator(t)
	ctx := storage.WithRetries(t.Context(), storage.Retries{MaxTries: 2, InitialBackoff: time.Microsecond})
	var writes int
	opts := &azblob.ClientOptions{ClientOptions: azcore.ClientOptions{Transport: transportFunc(func(req *http.Request) (*http.Response, error) {
		res, err := http.DefaultClient.Do(req)
		if req.Method == http.MethodPut {
			writes++
			if writes == 1 && err == nil && res.StatusCode == http.StatusCreated {
				// The first write landed, but its caller sees a throttling
				// response. The retry finds the ETag condition has changed.
				res.Body.Close()
				return &http.Response{
					StatusCode: http.StatusServiceUnavailable,
					Header:     http.Header{"X-Ms-Error-Code": {"ServerBusy"}},
					Body:       http.NoBody,
					Request:    req,
				}, nil
			}
		}
		return res, err
	})}}
	s := newStore(t, cfg, opts)
	id := map[string]string{storage.WriteIDMetadataKey: "first-write"}
	v, err := s.Put(ctx, "repo", []byte("one"), &storage.PutOptions{IfNotExists: true, Metadata: id})
	if err != nil || v == "" || writes != 2 {
		t.Fatalf("recovered write: version %q, err %v, writes %d", v, err, writes)
	}
	other := map[string]string{storage.WriteIDMetadataKey: "another-write"}
	if _, err := s.Put(ctx, "repo", []byte("two"), &storage.PutOptions{IfNotExists: true, Metadata: other}); !errors.Is(err, storage.ErrPreconditionFailed) {
		t.Errorf("another write to repo: %v, want failed precondition", err)
	}
	if data, etag, err := s.GetVersion(ctx, "repo"); string(data) != "one" || etag != v || err != nil {
		t.Errorf("GetVersion = %q, %q, %v; want one, %q", data, etag, err, v)
	}
}

// A read with a storage.LastRead has Azure send the blob only if it has changed.
func TestUnchangedBlobIsNotSent(t *testing.T) {
	cfg, _ := emulator(t)
	var answers []int
	s := newStore(t, cfg, &azblob.ClientOptions{ClientOptions: azcore.ClientOptions{Transport: transportFunc(func(req *http.Request) (*http.Response, error) {
		res, err := http.DefaultTransport.RoundTrip(req)
		if err == nil {
			answers = append(answers, res.StatusCode)
		}
		return res, err
	})}})
	ctx := storage.WithLastRead(t.Context(), &storage.LastRead{})
	for _, content := range []string{"one", "two"} {
		if _, err := s.Put(ctx, "repo", []byte(content), nil); err != nil {
			t.Fatal(err)
		}
		answers = nil
		for range 3 {
			if data, err := s.Get(ctx, "repo", nil); err != nil || string(data) != content {
				t.Errorf("Get = %q, %v, want %q", data, err, content)
			}
		}
		if want := []int{200, 304, 304}; !slices.Equal(answers, want) {
			t.Errorf("answers %d, want %d", answers, want)
		}
	}
}

func TestSAS(t *testing.T) {
	cfg, c := emulator(t)
	ctx := t.Context()
	// Seed a private blob using the emulator's shared key, then read it
	// with a container SAS that grants only reads.
	if _, err := newStore(t, cfg, nil).Put(ctx, "private", []byte("contents"), nil); err != nil {
		t.Fatal(err)
	}
	u, err := c.GetSASURL(sas.ContainerPermissions{Read: true}, time.Now().Add(time.Hour), nil)
	if err != nil {
		t.Fatal(err)
	}
	_, cfg.SASToken, _ = strings.Cut(u, "?")
	cfg.AccessKey = ""
	s := newStore(t, cfg, nil)
	if data, err := s.Get(ctx, "private", nil); string(data) != "contents" || err != nil {
		t.Errorf("private blob with SAS: %q, %v", data, err)
	}
}

func TestBearerToken(t *testing.T) {
	const account = "dummyaccount"
	opts := &azblob.ClientOptions{ClientOptions: azcore.ClientOptions{Transport: transportFunc(func(req *http.Request) (*http.Response, error) {
		if got := req.Header.Get("Authorization"); got != "Bearer fake-access-token" {
			t.Errorf("Authorization = %q", got)
		}
		if got := req.URL.String(); got != "https://"+account+".blob.core.windows.net/private/name" {
			t.Errorf("URL = %q", got)
		}
		return &http.Response{StatusCode: http.StatusOK, Header: http.Header{"Etag": {`"abc"`}}, Body: io.NopCloser(strings.NewReader("data")), Request: req}, nil
	})}}
	cfg := azurestore.Config{Account: account, Container: "private", BearerToken: "fake-access-token"}
	s := newStore(t, cfg, opts)
	if data, v, err := s.GetVersion(t.Context(), "name"); string(data) != "data" || v != `"abc"` || err != nil {
		t.Fatalf("GetVersion = %q, %q, %v", data, v, err)
	}
}

func TestListRetriesPage(t *testing.T) {
	var markers []string
	opts := &azblob.ClientOptions{ClientOptions: azcore.ClientOptions{Transport: transportFunc(func(req *http.Request) (*http.Response, error) {
		query := req.URL.Query()
		if got := query.Get("prefix"); got != "repos/weather/chunks/" {
			t.Errorf("prefix = %q", got)
		}
		markers = append(markers, query.Get("marker"))
		res := &http.Response{StatusCode: http.StatusOK, Header: make(http.Header), Request: req}
		switch len(markers) {
		case 1:
			res.Body = io.NopCloser(strings.NewReader(`<EnumerationResults><Blobs><Blob><Name>repos/weather/chunks/first</Name></Blob></Blobs><NextMarker>next</NextMarker></EnumerationResults>`))
		case 2:
			res.StatusCode = http.StatusServiceUnavailable
			res.Header.Set("x-ms-error-code", "ServerBusy")
			res.Body = http.NoBody
		case 3:
			res.Body = io.NopCloser(strings.NewReader(`<EnumerationResults><Blobs><Blob><Name>repos/weather/chunks/second</Name></Blob></Blobs><NextMarker /></EnumerationResults>`))
		default:
			t.Fatalf("unexpected request with marker %q", query.Get("marker"))
		}
		return res, nil
	})}}
	s := newStore(t, azurestore.Config{Account: "dummyaccount", Container: "public", Prefix: "repos/weather", Anonymous: true}, opts)
	ctx := storage.WithRetries(t.Context(), storage.Retries{MaxTries: 2, InitialBackoff: time.Microsecond})
	if got, err := s.List(ctx, "chunks/"); !slices.Equal(got, []string{"chunks/first", "chunks/second"}) || err != nil {
		t.Errorf("List returned %q, %v", got, err)
	}
	if !slices.Equal(markers, []string{"", "next", "next"}) {
		t.Errorf("page markers = %q", markers)
	}
}

func TestRepository(t *testing.T) {
	cfg, _ := emulator(t)
	ctx := t.Context()
	s := newStore(t, cfg, nil)
	repo, err := icechunk.Create(ctx, s, nil)
	if err != nil {
		t.Fatal(err)
	}
	array := []byte(`{"zarr_format":3,"node_type":"array","shape":[4],"data_type":"uint8","chunk_grid":{"name":"regular","configuration":{"chunk_shape":[2]}},"chunk_key_encoding":{"name":"default","configuration":{"separator":"/"}},"fill_value":0,"codecs":[{"name":"bytes"}],"attributes":{}}`)
	for i, chunk := range [][]byte{{1, 2}, {3, 4}} {
		w, err := repo.WritableSession(ctx, "main")
		if err != nil {
			t.Fatal(err)
		}
		if i == 0 {
			if err := w.CreateNode(ctx, "/a", array); err != nil {
				t.Fatal(err)
			}
		}
		if err := w.SetChunk(ctx, "/a", []uint32{uint32(i)}, chunk); err != nil {
			t.Fatal(err)
		}
		if _, err := w.Commit(ctx, fmt.Sprintf("commit %d", i), nil); err != nil {
			t.Fatal(err)
		}
	}
	reopened, err := icechunk.Open(ctx, newStore(t, cfg, nil), nil)
	if err != nil {
		t.Fatal(err)
	}
	r, err := reopened.ReadonlySession(ctx, icechunk.AtBranch("main"))
	if err != nil {
		t.Fatal(err)
	}
	for i, want := range []string{"\x01\x02", "\x03\x04"} {
		if data, err := r.Store().Get(ctx, fmt.Sprintf("a/c/%d", i)); string(data) != want || err != nil {
			t.Errorf("chunk %d: %q, %v", i, data, err)
		}
	}
}

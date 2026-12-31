package httpstore_test

import (
	"context"
	"net"
	"net/http"
	"net/http/httptest"
	"sync"
	"sync/atomic"
	"testing"

	"github.com/solomonsealed/icechunk-go/storage"
	"github.com/solomonsealed/icechunk-go/storage/httpstore"
)

// counted counts the requests that go through a client's transport.
type counted struct {
	http.RoundTripper
	n atomic.Int64
}

func (c *counted) RoundTrip(r *http.Request) (*http.Response, error) {
	c.n.Add(1)
	return c.RoundTripper.RoundTrip(r)
}

// Readers that read together and then decode together keep the connections
// that they need. A program's own client or default transport is used as it is.
func TestConnectionsAreKept(t *testing.T) {
	const readers, rounds = 16, 5
	var conns atomic.Int64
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
	read := func(t *testing.T, st storage.Storage) int64 {
		t.Helper()
		conns.Store(0)
		for range rounds {
			arrived.Add(readers)
			var wg sync.WaitGroup
			for range readers {
				wg.Go(func() {
					if _, err := st.Get(context.Background(), "x", nil); err != nil {
						t.Error(err)
					}
				})
			}
			wg.Wait()
		}
		return conns.Load()
	}
	s3 := storage.S3Config{Bucket: "bucket", Endpoint: srv.URL, AccessKeyID: "AK", SecretAccessKey: "SK"}
	for name, st := range map[string]storage.Storage{
		"HTTP":              httpstore.New(srv.URL, nil),
		"HTTP with options": httpstore.New(srv.URL, &httpstore.Options{Header: http.Header{"X": {"y"}}}),
		"S3":                httpstore.NewS3(s3, nil),
	} {
		if n := read(t, st); n > readers {
			t.Errorf("%s: %d readers opened %d connections in %d rounds", name, readers, n, rounds)
		}
	}

	std := http.DefaultTransport
	defer func() { http.DefaultTransport, http.DefaultClient.Transport = std, nil }()
	own := &counted{RoundTripper: std}
	for _, c := range []struct {
		name string
		opts *httpstore.Options
		set  func()
	}{
		{"a client in the options", &httpstore.Options{Client: &http.Client{Transport: own}}, func() {}},
		{"the default client's transport", nil, func() { http.DefaultClient.Transport = own }},
		{"http.DefaultTransport", nil, func() { http.DefaultTransport, http.DefaultClient.Transport = own, nil }},
	} {
		own.n.Store(0)
		c.set()
		read(t, httpstore.New(srv.URL, c.opts))
		if n := own.n.Load(); n != readers*rounds {
			t.Errorf("%s: %d of %d requests went through it", c.name, n, readers*rounds)
		}
	}
}

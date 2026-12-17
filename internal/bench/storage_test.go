package bench

import (
	"bytes"
	"context"
	"errors"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/solomonsealed/icechunk-go/storage"
)

// counts are the requests a benchmark makes and the bytes they move.
type counts struct {
	reqs     atomic.Int64 // every request
	getBytes atomic.Int64 // read, by Get and GetVersion
	// written by Put, by kind of object
	chunkBytes, manifestBytes, metaBytes atomic.Int64
	failedPuts                           atomic.Int64 // conditional writes refused
}

func (c *counts) reset() {
	for _, n := range []*atomic.Int64{&c.reqs, &c.getBytes, &c.chunkBytes, &c.manifestBytes, &c.metaBytes, &c.failedPuts} {
		n.Store(0)
	}
}

// report reports the counts per operation. Call it after the b.Loop loop,
// having reset them before it.
func (c *counts) report(b *testing.B) {
	n := float64(b.N)
	b.ReportMetric(float64(c.reqs.Load())/n, "reqs/op")
	b.ReportMetric(float64(c.getBytes.Load())/n, "get-B/op")
	if w := c.chunkBytes.Load() + c.manifestBytes.Load() + c.metaBytes.Load(); w > 0 {
		b.ReportMetric(float64(c.chunkBytes.Load())/n, "chunk-B/op")
		b.ReportMetric(float64(c.manifestBytes.Load())/n, "manifest-B/op")
		b.ReportMetric(float64(c.metaBytes.Load())/n, "meta-B/op")
	}
}

func (c *counts) written(key string, n int) {
	switch {
	case strings.HasPrefix(key, "chunks/"):
		c.chunkBytes.Add(int64(n))
	case strings.HasPrefix(key, "manifests/"):
		c.manifestBytes.Add(int64(n))
	default:
		c.metaBytes.Add(int64(n))
	}
}

// counted is in-memory storage that counts what goes through it. It has
// the capabilities of storage.Memory.
type counted struct {
	*counts
	mem *storage.Memory
}

func newCounted() *counted { return &counted{counts: &counts{}, mem: storage.NewMemory(nil)} }

func (s *counted) Get(ctx context.Context, key string, opts *storage.GetOptions) ([]byte, error) {
	s.reqs.Add(1)
	data, err := s.mem.Get(ctx, key, opts)
	s.getBytes.Add(int64(len(data)))
	return data, err
}

func (s *counted) GetVersion(ctx context.Context, key string) ([]byte, string, error) {
	s.reqs.Add(1)
	data, v, err := s.mem.GetVersion(ctx, key)
	s.getBytes.Add(int64(len(data)))
	return data, v, err
}

func (s *counted) Put(ctx context.Context, key string, data []byte, opts *storage.PutOptions) (string, error) {
	s.reqs.Add(1)
	v, err := s.mem.Put(ctx, key, data, opts)
	if errors.Is(err, storage.ErrPreconditionFailed) {
		s.failedPuts.Add(1)
	} else if err == nil {
		s.written(key, len(data))
	}
	return v, err
}

func (s *counted) Delete(ctx context.Context, key string) error {
	s.reqs.Add(1)
	return s.mem.Delete(ctx, key)
}

func (s *counted) List(ctx context.Context, prefix string) ([]string, error) {
	s.reqs.Add(1)
	return s.mem.List(ctx, prefix)
}

func (s *counted) LastModified(ctx context.Context, key string) (time.Time, error) {
	s.reqs.Add(1)
	return s.mem.LastModified(ctx, key)
}

var (
	_ storage.Writer   = (*counted)(nil)
	_ storage.Lister   = (*counted)(nil)
	_ storage.ModTimer = (*counted)(nil)
)

// serve serves the objects of mem over HTTP, answering each request after
// latency, as a distant object store would, and counts the requests and
// the bytes it sends. Read it with httpstore.New(url, nil).
func serve(b *testing.B, mem *storage.Memory, latency time.Duration) (url string, c *counts) {
	c = &counts{}
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		c.reqs.Add(1)
		time.Sleep(latency)
		key := strings.TrimPrefix(r.URL.Path, "/")
		data, err := mem.Get(r.Context(), key, nil)
		if errors.Is(err, storage.ErrNotFound) {
			http.NotFound(w, r)
			return
		} else if err != nil {
			http.Error(w, err.Error(), http.StatusInternalServerError)
			return
		}
		http.ServeContent(countingWriter{w, c}, r, "", time.Time{}, bytes.NewReader(data))
	}))
	b.Cleanup(srv.Close)
	return srv.URL, c
}

type countingWriter struct {
	http.ResponseWriter
	c *counts
}

func (w countingWriter) Write(p []byte) (int, error) {
	n, err := w.ResponseWriter.Write(p)
	w.c.getBytes.Add(int64(n))
	return n, err
}

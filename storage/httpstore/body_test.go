package httpstore_test

import (
	"bytes"
	"context"
	"errors"
	"net/http"
	"net/http/httptest"
	"runtime"
	"strconv"
	"strings"
	"sync/atomic"
	"testing"

	"github.com/solomonsealed/icechunk-go/storage"
	"github.com/solomonsealed/icechunk-go/storage/httpstore"
)

// A read of a range allocates about its size, whatever the server sends, and
// does not wait for what it did not ask for.
func TestRangeReadIsBounded(t *testing.T) {
	ctx := context.Background()
	const mib = 1 << 20
	object := make([]byte, 64*mib)
	for i := range 64 {
		object[i*mib] = byte(i)
	}
	want := object[8*mib : 16*mib]
	for _, c := range []struct {
		name     string
		status   int
		body     []byte
		stated   bool // the answer has a Content-Length
		err      string
		allocate float64 // the most that a read allocates, in MiB
	}{
		{"range", 206, want, true, "", 1.1 * 8},
		{"object instead of the range", 200, object, false, "", 1.1 * 8},
		{"object instead of the range, size stated", 200, object, true, "", 1.1 * 8},
		{"longer range", 206, object, false, "the server sent more than the 8388608 bytes asked for", 6 * 8},
		{"longer range, size stated", 206, object, true, "the server sent more than the 8388608 bytes asked for", 1},
		{"large error", 403, object, true, "status 403", 1},
	} {
		var sent atomic.Int64
		srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			if c.stated {
				w.Header().Set("Content-Length", strconv.Itoa(len(c.body)))
			}
			w.WriteHeader(c.status)
			for at := 0; at < len(c.body); at += mib {
				if _, err := w.Write(c.body[at : at+mib]); err != nil {
					return // the client has gone
				}
				sent.Add(mib)
			}
		}))
		for kind, st := range map[string]storage.Storage{
			"HTTP": httpstore.New(srv.URL, nil),
			"S3":   httpstore.NewS3(storage.S3Config{Bucket: "bucket", Endpoint: srv.URL, AccessKeyID: "AK", SecretAccessKey: "SK"}, nil),
		} {
			sent.Store(0)
			var before, after runtime.MemStats
			runtime.ReadMemStats(&before)
			got, err := st.Get(ctx, "object", storage.RangeOf(8*mib, 8*mib))
			runtime.ReadMemStats(&after)
			if c.err != "" {
				if err == nil || !strings.Contains(err.Error(), "httpstore: ") || !strings.Contains(err.Error(), c.err) || got != nil {
					t.Errorf("%s, %s: %d bytes, %v, want an error with %q", kind, c.name, len(got), err, c.err)
				}
			} else if err != nil || !bytes.Equal(got, want) {
				t.Errorf("%s, %s: %d bytes, %v, want the range", kind, c.name, len(got), err)
			}
			if n := float64(after.TotalAlloc-before.TotalAlloc) / mib; n > c.allocate {
				t.Errorf("%s, %s: a read of 8 MiB allocated %.1f MiB", kind, c.name, n)
			}
			// The connection holds a few MiB that nobody has read.
			if n := sent.Load() / mib; n > 48 {
				t.Errorf("%s, %s: the server got rid of %d MiB of 64", kind, c.name, n)
			}
		}
		srv.Close()
	}
}

// A read of a whole object stops at the limit of its context, and allocates in
// proportion to it, whatever the server sends.
func TestWholeReadIsBounded(t *testing.T) {
	const mib = 1 << 20
	ctx := storage.WithMaxSize(context.Background(), 8*mib)
	piece := make([]byte, mib)
	for _, c := range []struct {
		name     string
		size     int // of the object, in MiB
		stated   bool
		err      error
		allocate float64 // the most that a read allocates, in MiB
	}{
		{"at the limit", 8, true, nil, 1.1 * 8},
		{"at the limit, size not stated", 8, false, nil, 6 * 8},
		{"over the limit", 64, true, storage.ErrTooLarge, 1},
		{"over the limit, size not stated", 256, false, storage.ErrTooLarge, 6 * 8},
	} {
		var sent atomic.Int64
		srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			w.Header().Set("ETag", `"1"`)
			if c.stated {
				w.Header().Set("Content-Length", strconv.Itoa(c.size*mib))
			}
			for range c.size {
				if _, err := w.Write(piece); err != nil {
					return // the client has gone
				}
				sent.Add(mib)
			}
		}))
		s3 := httpstore.NewS3(storage.S3Config{Bucket: "bucket", Endpoint: srv.URL, AccessKeyID: "AK", SecretAccessKey: "SK"}, nil)
		for kind, read := range map[string]func() ([]byte, error){
			"HTTP": func() ([]byte, error) { return httpstore.New(srv.URL, nil).Get(ctx, "object", nil) },
			"S3":   func() ([]byte, error) { return s3.Get(ctx, "object", nil) },
			"S3, GetVersion": func() ([]byte, error) {
				data, _, err := s3.GetVersion(ctx, "object")
				return data, err
			},
		} {
			sent.Store(0)
			var before, after runtime.MemStats
			runtime.ReadMemStats(&before)
			got, err := read()
			runtime.ReadMemStats(&after)
			if !errors.Is(err, c.err) || c.err == nil && len(got) != c.size*mib || c.err != nil && got != nil {
				t.Errorf("%s, %s: %d bytes, %v, want %v", kind, c.name, len(got), err, c.err)
			}
			if n := float64(after.TotalAlloc-before.TotalAlloc) / mib; n > c.allocate {
				t.Errorf("%s, %s: allocated %.1f MiB with a limit of 8", kind, c.name, n)
			}
			if n := sent.Load() / mib; n > 48 {
				t.Errorf("%s, %s: the server got rid of %d MiB", kind, c.name, n)
			}
		}
		srv.Close()
	}
}

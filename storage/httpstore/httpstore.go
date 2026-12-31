// Package httpstore implements storage.Storage over net/http: plain HTTP(S)
// servers (public buckets, CDNs, R2 public buckets) and S3-compatible APIs
// with SigV4 request signing.
//
// It is not meant for Cloudflare Workers: linking net/http roughly triples
// the size of a WebAssembly build. Use the cfworker package there.
package httpstore

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"io"
	"net/http"
	"strings"
	"sync"
	"time"

	"github.com/solomonsealed/icechunk-go/internal/s3req"
	"github.com/solomonsealed/icechunk-go/storage"
)

// Options configures HTTP access.
type Options struct {
	// Client defaults to http.DefaultClient, which keeps 100 idle
	// connections to a host here and not 2, since arrays read 16 chunks at a
	// time. If the program has replaced its transport or
	// http.DefaultTransport, the default client is used as it is.
	Client *http.Client
	// Header is added to every request (e.g. an Authorization token).
	Header http.Header
	// NotFoundStatus lists extra status codes meaning "object not found".
	// S3 answers 403 for missing keys when the caller may not list the
	// bucket, so anonymous S3 access usually wants []int{403}.
	NotFoundStatus []int
}

func (o *Options) client() *http.Client {
	if o != nil && o.Client != nil {
		return o.Client
	}
	if http.DefaultClient.Transport == nil && http.DefaultTransport == http.RoundTripper(netTransport) && netTransport.MaxIdleConnsPerHost == 0 {
		c := *http.DefaultClient
		c.Transport = pooledTransport()
		return &c
	}
	return http.DefaultClient
}

// netTransport is net/http's own default transport.
var netTransport, _ = http.DefaultTransport.(*http.Transport)

// pooledTransport is netTransport with room for the connections of
// concurrent reads. Its IdleConnTimeout closes those that are not used.
var pooledTransport = sync.OnceValue(func() *http.Transport {
	t := netTransport.Clone()
	t.MaxIdleConns, t.MaxIdleConnsPerHost = 0, 100
	return t
})

type response struct {
	status             int
	body               []byte
	etag, lastModified string
	header             http.Header
	throttled          bool // the store asked to try again later
}

// do sends the request build returns, with body unless it is nil. A request
// the store throttles is built, and so signed, and sent again, as ctx's
// retries say (see storage.Retry); the last response is returned.
func do(ctx context.Context, o *Options, build func() (s3req.Request, error), body []byte) (response, error) {
	return storage.Retry(ctx, func() (response, error) {
		r, err := build()
		if err != nil {
			return response{}, err
		}
		resp, err := send(ctx, o, r, body)
		resp.throttled = err == nil && s3req.ThrottledResponse(r, resp.status, resp.body)
		return resp, err
	}, func(resp response, _ error) bool { return resp.throttled })
}

// request returns a build function for do that returns r as it is.
func request(r s3req.Request) func() (s3req.Request, error) {
	return func() (s3req.Request, error) { return r, nil }
}

func send(ctx context.Context, o *Options, r s3req.Request, body []byte) (response, error) {
	var rd io.Reader
	if body != nil {
		rd = bytes.NewReader(body)
	}
	req, err := http.NewRequestWithContext(ctx, r.Method, r.URL, rd)
	if err != nil {
		return response{}, err
	}
	if body != nil {
		req.ContentLength = int64(len(body))
	}
	for k, v := range r.Header {
		req.Header.Set(k, v)
	}
	if o != nil {
		for k, vs := range o.Header {
			for _, v := range vs {
				req.Header.Add(k, v)
			}
		}
	}
	if ua := storage.UserAgent(ctx); ua != "" {
		if own := req.Header.Get("User-Agent"); own != "" {
			ua = own + " " + ua
		}
		req.Header.Set("User-Agent", ua)
	}
	resp, err := o.client().Do(req)
	if err != nil {
		return response{}, err
	}
	defer resp.Body.Close()
	respBody, err := s3req.ReadBody(r, resp.StatusCode, resp.ContentLength, resp.Body)
	if err != nil {
		err = fmt.Errorf("httpstore: %w", err)
	}
	return response{status: resp.StatusCode, body: respBody, etag: resp.Header.Get("ETag"), lastModified: resp.Header.Get("Last-Modified"), header: resp.Header}, err
}

func checkStatus(o *Options, key string, resp response, opts *storage.GetOptions) ([]byte, error) {
	var notFound []int
	if o != nil {
		notFound = o.NotFoundStatus
	}
	data, err := s3req.CheckStatus(key, resp.status, resp.body, notFound)
	if err == nil {
		err = s3req.CheckConditions(key, opts, resp.etag, resp.lastModified)
	}
	if err != nil && !errors.Is(err, storage.ErrNotFound) && !errors.Is(err, storage.ErrPreconditionFailed) {
		return nil, fmt.Errorf("httpstore: %w", err)
	}
	return data, err
}

// HTTP reads objects at baseURL/key with plain GET requests. A server that
// ignores Range sends the object from its start, which makes the read of a
// range slower, but it takes no more memory. An object that is read again (see
// storage.LastRead) is sent again unless the server gave it a strong ETag, two
// seconds or more after it was written: some servers make their ETags of the
// size and the second of the last write, which the next write can share.
type HTTP struct {
	base string
	opts *Options
}

// New returns a storage reading baseURL/<key>.
func New(baseURL string, opts *Options) *HTTP {
	return &HTTP{base: strings.TrimRight(baseURL, "/"), opts: opts}
}

// Get implements storage.Storage.
func (h *HTTP) Get(ctx context.Context, key string, opts *storage.GetOptions) ([]byte, error) {
	obj, err := storage.ReadIfChanged(ctx, h, key, opts, h.get)
	return obj.Data, err
}

func (h *HTTP) get(ctx context.Context, key string, opts *storage.GetOptions, last storage.Object) (storage.Object, error) {
	r, err := s3req.GetURL(h.base+"/"+s3req.EscapePath(key), opts)
	if err != nil {
		return storage.Object{}, fmt.Errorf("httpstore: GET %s: %w", key, err)
	}
	r.MaxSize = storage.MaxSize(ctx)
	resp, err := do(ctx, h.opts, request(r.IfNoneMatch(last.Version)), nil)
	if err != nil {
		return storage.Object{}, err
	}
	data, err := checkStatus(h.opts, key, resp, opts)
	return storage.Object{Data: data, Version: s3req.Version(resp.etag, resp.lastModified, resp.header.Get("Date"))}, err
}

// S3 reads from an S3-compatible bucket, signing requests with SigV4.
type S3 struct {
	cfg  storage.S3Config
	opts *Options
}

// NewS3 returns a storage for an S3-compatible bucket prefix.
func NewS3(cfg storage.S3Config, opts *Options) *S3 { return &S3{cfg: cfg, opts: opts} }

// Get implements storage.Storage.
func (s *S3) Get(ctx context.Context, key string, opts *storage.GetOptions) ([]byte, error) {
	obj, err := storage.ReadIfChanged(ctx, s, key, opts, s.get)
	return obj.Data, err
}

func (s *S3) get(ctx context.Context, key string, opts *storage.GetOptions, last storage.Object) (storage.Object, error) {
	resp, err := do(ctx, s.opts, func() (s3req.Request, error) {
		r, err := s3req.Get(&s.cfg, key, opts, time.Now())
		r.MaxSize = storage.MaxSize(ctx)
		return r.IfNoneMatch(last.Version), err
	}, nil)
	if err != nil {
		return storage.Object{}, err
	}
	data, err := checkStatus(s.opts, key, resp, opts)
	return storage.Object{Data: data, Version: resp.etag}, err
}

// List implements storage.Lister using ListObjectsV2.
func (s *S3) List(ctx context.Context, prefix string) ([]string, error) {
	var out []string
	token := ""
	for {
		resp, err := do(ctx, s.opts, func() (s3req.Request, error) { return s3req.List(&s.cfg, prefix, token, time.Now()) }, nil)
		if err != nil {
			return nil, err
		}
		if resp.status != http.StatusOK {
			return nil, s3req.MarkThrottled(fmt.Errorf("httpstore: listing %q: status %d: %s", prefix, resp.status, strings.TrimSpace(string(resp.body))), resp.status)
		}
		keys, next, truncated, err := s3req.ParseList(resp.body)
		if err != nil {
			return nil, err
		}
		for _, k := range keys {
			out = append(out, s3req.StripPrefix(&s.cfg, k))
		}
		if !truncated || next == "" {
			return out, nil
		}
		token = next
	}
}

// GetVersion implements storage.Writer: the version is the object's ETag.
func (s *S3) GetVersion(ctx context.Context, key string) ([]byte, string, error) {
	obj, err := storage.ReadIfChanged(ctx, s, key, nil, s.get)
	if err != nil {
		return nil, "", err
	}
	if obj.Version == "" {
		return nil, "", fmt.Errorf("httpstore: %s: response has no ETag; conditional writes are impossible", key)
	}
	return obj.Data, strings.Trim(strings.TrimPrefix(obj.Version, "W/"), `"`), nil
}

// Put implements storage.Writer with PutObject, using If-Match and
// If-None-Match for conditional writes, x-amz-storage-class for the storage
// class and x-amz-meta-* headers for user metadata. A conditional write
// stamped with a write id (storage.WriteIDMetadataKey) that fails with a
// failed condition, a transport error or a throttled answer reads the object
// back: if it holds that write id, the write landed and its response was
// lost. That covers a write retried after the store throttled it (see
// storage.Retry) that had landed: the retry fails its condition, or is
// throttled until the tries run out, and the read-back finds the write.
func (s *S3) Put(ctx context.Context, key string, data []byte, opts *storage.PutOptions) (string, error) {
	writeID := s3req.ConditionalWriteID(opts)
	resp, err := do(ctx, s.opts, func() (s3req.Request, error) { return s3req.Put(&s.cfg, key, data, opts, time.Now()) }, data)
	if err != nil {
		if writeID != "" {
			if v, ours, rerr := s.readBack(ctx, key, writeID); rerr != nil || ours {
				return v, rerr
			}
		}
		return "", err
	}
	v, err := s3req.CheckPut(key, resp.status, resp.body, resp.etag)
	if writeID != "" && (errors.Is(err, storage.ErrPreconditionFailed) || errors.Is(err, storage.ErrThrottled)) {
		if v, ours, rerr := s.readBack(ctx, key, writeID); rerr != nil || ours {
			return v, rerr
		}
	}
	if err != nil && !errors.Is(err, storage.ErrPreconditionFailed) {
		return "", fmt.Errorf("httpstore: %w", err)
	}
	return v, err
}

// readBack reads key's write id after an ambiguous conditional write (see
// s3req.ReadBack).
func (s *S3) readBack(ctx context.Context, key, writeID string) (string, bool, error) {
	resp, err := do(ctx, s.opts, func() (s3req.Request, error) { return s3req.Head(&s.cfg, key, time.Now()) }, nil)
	if err != nil {
		return "", false, fmt.Errorf("httpstore: reading back %s: %w", key, err)
	}
	v, ours, err := s3req.ReadBack(key, writeID, resp.status, resp.header.Get(s3req.WriteIDHeader), resp.etag)
	if err != nil {
		return "", false, fmt.Errorf("httpstore: %w", err)
	}
	return v, ours, nil
}

// Copy implements storage.Copier with CopyObject.
func (s *S3) Copy(ctx context.Context, src, dst string, opts *storage.PutOptions) (string, error) {
	resp, err := do(ctx, s.opts, func() (s3req.Request, error) { return s3req.Copy(&s.cfg, src, dst, opts, time.Now()) }, nil)
	if err != nil {
		return "", err
	}
	v, err := s3req.CheckCopy(src, dst, resp.status, resp.body)
	if err != nil && !errors.Is(err, storage.ErrPreconditionFailed) && !errors.Is(err, storage.ErrNotFound) {
		return "", fmt.Errorf("httpstore: %w", err)
	}
	return v, err
}

// Delete implements storage.Writer.
func (s *S3) Delete(ctx context.Context, key string) error {
	resp, err := do(ctx, s.opts, func() (s3req.Request, error) { return s3req.Delete(&s.cfg, key, time.Now()) }, nil)
	if err != nil {
		return err
	}
	if resp.status != 200 && resp.status != 204 && resp.status != 404 {
		return s3req.MarkThrottled(fmt.Errorf("httpstore: DELETE %s: status %d", key, resp.status), resp.status)
	}
	return nil
}

// LastModified implements storage.ModTimer with HeadObject.
func (s *S3) LastModified(ctx context.Context, key string) (time.Time, error) {
	resp, err := do(ctx, s.opts, func() (s3req.Request, error) { return s3req.Head(&s.cfg, key, time.Now()) }, nil)
	if err != nil {
		return time.Time{}, err
	}
	return s3req.ParseLastModified(key, resp.status, resp.lastModified)
}

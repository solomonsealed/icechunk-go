//go:build js && wasm

package cfworker

import (
	"cmp"
	"context"
	"fmt"
	"io"
	"math"
	"strconv"
	"strings"
	"syscall/js"
	"time"

	"github.com/solomonsealed/icechunk-go/internal/s3req"
	"github.com/solomonsealed/icechunk-go/storage"
)

// R2 reads objects from an R2 bucket binding (env.MY_BUCKET).
type R2 struct {
	bucket js.Value
	prefix string
}

// NewR2 returns a storage for the repository stored under prefix in the R2
// bucket bound as binding. As in storage.S3Config, the prefix "/" reads
// legacy bucket-root repositories whose keys start with a slash.
func NewR2(binding js.Value, prefix string) *R2 {
	if prefix != "/" {
		prefix = strings.Trim(prefix, "/")
		if prefix != "" {
			prefix += "/"
		}
	}
	return &R2{bucket: binding, prefix: prefix}
}

func (r *R2) check() error {
	if r.bucket.Type() != js.TypeObject || r.bucket.Get("get").Type() != js.TypeFunction {
		return fmt.Errorf("r2: the bucket binding is missing or is not an R2 bucket (check wrangler.toml)")
	}
	return nil
}

// call calls method of the bucket binding with args and awaits it. A call R2
// throttles (see r2Throttled) is made again, as ctx's retries say (see
// storage.Retry), and once they run out its error wraps storage.ErrThrottled.
func (r *R2) call(ctx context.Context, method string, args ...any) (js.Value, error) {
	throttled := func(_ js.Value, err error) bool { return err != nil && r2Throttled(err.Error()) }
	v, err := storage.Retry(ctx, func() (js.Value, error) {
		return Await(ctx, r.bucket.Call(method, args...))
	}, throttled)
	if throttled(v, err) {
		err = fmt.Errorf("%w (%w)", err, storage.ErrThrottled)
	}
	return v, err
}

// Get implements storage.Storage using R2Bucket.get with range and onlyIf.
func (r *R2) Get(ctx context.Context, key string, opts *storage.GetOptions) ([]byte, error) {
	obj, err := storage.ReadIfChanged(ctx, r, key, opts, r.get)
	return obj.Data, err
}

func (r *R2) get(ctx context.Context, key string, opts *storage.GetOptions, last storage.Object) (storage.Object, error) {
	if err := r.check(); err != nil {
		return storage.Object{}, err
	}
	o := jsObject.New()
	var unmet error // what it means that onlyIf failed
	if last.Version != "" {
		unmet = storage.ErrNotModified
		o.Set("onlyIf", map[string]any{"etagDoesNotMatch": last.Version})
	}
	if opts != nil {
		if rg := opts.Range; rg != nil {
			jr := jsObject.New()
			jr.Set("offset", rg.Offset)
			jr.Set("length", rg.Length)
			o.Set("range", jr)
		}
		if opts.IfMatch != "" || !opts.IfUnmodifiedSince.IsZero() {
			unmet = storage.ErrPreconditionFailed
			c := jsObject.New()
			if opts.IfMatch != "" {
				c.Set("etagMatches", strings.Trim(opts.IfMatch, `"`))
			}
			if t := opts.IfUnmodifiedSince; !t.IsZero() {
				// Second-resolution "not modified after t", as R2 compares
				// millisecond upload times strictly.
				c.Set("uploadedBefore", jsDate.New(float64(t.Truncate(time.Second).Add(time.Second).UnixMilli())))
			}
			o.Set("onlyIf", c)
		}
	}
	obj, err := r.call(ctx, "get", r.prefix+key, o)
	if err != nil {
		return storage.Object{}, fmt.Errorf("r2: get %s: %w", key, err)
	}
	if obj.IsNull() || obj.IsUndefined() {
		return storage.Object{}, fmt.Errorf("%w: %s", storage.ErrNotFound, key)
	}
	// A failed onlyIf returns the object's metadata without a body.
	if obj.Get("arrayBuffer").IsUndefined() {
		if unmet != nil {
			return storage.Object{}, fmt.Errorf("%w: %s", unmet, key)
		}
		return storage.Object{}, fmt.Errorf("r2: get %s: response has no body", key)
	}
	whole := opts == nil || opts.Range == nil
	if size, most := obj.Get("size"), storage.MaxSize(ctx); whole && size.Type() == js.TypeNumber && size.Float() > float64(most) {
		Await(ctx, obj.Get("body").Call("cancel"))
		return storage.Object{}, fmt.Errorf("r2: get %s: %w: it has %.0f bytes, the limit is %d", key, storage.ErrTooLarge, size.Float(), most)
	}
	buf, err := Await(ctx, obj.Call("arrayBuffer"))
	if err != nil {
		return storage.Object{}, fmt.Errorf("r2: reading %s: %w", key, err)
	}
	data := bytesOf(buf)
	if !whole && int64(len(data)) != opts.Range.Length {
		return storage.Object{}, fmt.Errorf("r2: %s: asked for %d bytes, got %d", key, opts.Range.Length, len(data))
	}
	return storage.Object{Data: data, Version: obj.Get("etag").String()}, nil
}

// List implements storage.Lister using R2Bucket.list.
func (r *R2) List(ctx context.Context, prefix string) ([]string, error) {
	if err := r.check(); err != nil {
		return nil, err
	}
	var out []string
	cursor := ""
	for {
		o := jsObject.New()
		o.Set("prefix", r.prefix+prefix)
		if cursor != "" {
			o.Set("cursor", cursor)
		}
		res, err := r.call(ctx, "list", o)
		if err != nil {
			return nil, fmt.Errorf("r2: list %s: %w", prefix, err)
		}
		objs := res.Get("objects")
		for i := 0; i < objs.Length(); i++ {
			out = append(out, strings.TrimPrefix(objs.Index(i).Get("key").String(), r.prefix))
		}
		if !res.Get("truncated").Truthy() {
			return out, nil
		}
		cursor = res.Get("cursor").String()
	}
}

type response struct {
	status             int
	body               []byte
	etag, lastModified string
	header             func(name string) string
	throttled          bool // the store asked to try again later
}

// fetch performs the request build returns with the Workers fetch API (see
// send). A request the store throttles is built, and so signed, and sent
// again, as ctx's retries say (see storage.Retry); the last response is
// returned.
func fetch(ctx context.Context, build func() (s3req.Request, error), extra map[string]string, body []byte) (response, error) {
	return storage.Retry(ctx, func() (response, error) {
		r, err := build()
		if err != nil {
			return response{}, err
		}
		resp, err := send(ctx, r, extra, body)
		resp.throttled = err == nil && s3req.ThrottledResponse(r, resp.status, resp.body)
		return resp, err
	}, func(resp response, _ error) bool { return resp.throttled })
}

// request returns a build function for fetch that returns r as it is.
func request(r s3req.Request) func() (s3req.Request, error) {
	return func() (s3req.Request, error) { return r, nil }
}

// send performs a request with the Workers fetch API, sending extra
// (configured) headers, the request's own, the User-Agent set on ctx (see
// storage.WithUserAgent; a configured one goes first) and body, if any.
func send(ctx context.Context, r s3req.Request, extra map[string]string, body []byte) (response, error) {
	init := jsObject.New()
	init.Set("method", r.Method)
	h := jsObject.New()
	ua := storage.UserAgent(ctx)
	for k, v := range extra {
		if ua != "" && strings.EqualFold(k, "User-Agent") {
			ua = v + " " + ua
			continue
		}
		h.Set(k, v)
	}
	for k, v := range r.Header {
		h.Set(k, v)
	}
	if ua != "" {
		h.Set("User-Agent", ua)
	}
	init.Set("headers", h)
	if body != nil {
		init.Set("body", toUint8Array(body))
	}
	resp, err := Await(ctx, js.Global().Call("fetch", r.URL, init))
	if err != nil {
		return response{}, err
	}
	headers := resp.Get("headers")
	header := func(name string) string {
		v := headers.Call("get", name)
		if v.Type() != js.TypeString {
			return ""
		}
		return v.String()
	}
	status := resp.Get("status").Int()
	data, err := readBody(ctx, r, resp, status, header)
	if err != nil {
		return response{}, err
	}
	return response{
		status: status, body: data,
		etag: header("etag"), lastModified: header("last-modified"), header: header,
	}, nil
}

// readBody reads the body of the answer to r, and no more than r asks for
// (see s3req.ReadBody): an isolate may not have the memory for the whole
// object, which a server that ignores Range sends.
func readBody(ctx context.Context, r s3req.Request, resp js.Value, status int, header func(string) string) ([]byte, error) {
	length, err := strconv.ParseInt(header("content-length"), 10, 64)
	if err != nil || header("content-encoding") != "" {
		length = -1 // not stated, or not that of the decoded body
	}
	fits := false // nothing has to be left out
	switch status {
	case 200:
		if most := cmp.Or(r.MaxSize, math.MaxInt64); r.Range == nil {
			fits = most == math.MaxInt64 || 0 <= length && length <= most
		} else {
			fits = r.Range.Offset == 0 && r.Range.Length == length
		}
	case 206:
		fits = r.Range != nil && 0 <= length && length <= r.Range.Length
	}
	if fits { // in one piece, which takes less CPU time than a stream
		buf, err := Await(ctx, resp.Call("arrayBuffer"))
		if err != nil {
			return nil, err
		}
		return bytesOf(buf), nil
	}
	body := resp.Get("body")
	if body.IsNull() {
		return nil, nil
	}
	reader := body.Call("getReader", map[string]any{"mode": "byob"})
	defer func() { Await(ctx, reader.Call("cancel")) }() // the server may still be sending
	return s3req.ReadBody(r, status, length, &stream{ctx: ctx, reader: reader})
}

// stream reads the body of a fetch.
type stream struct {
	ctx    context.Context
	reader js.Value // a ReadableStreamBYOBReader
	piece  []byte   // what is left of the last piece
}

func (s *stream) Read(p []byte) (int, error) {
	for len(s.piece) == 0 {
		// What has come, up to the size of the array. Workers read no more
		// than 4 KiB at a time without one, which costs much CPU time.
		res, err := Await(s.ctx, s.reader.Call("read", jsUint8Array.New(256<<10)))
		if err != nil {
			return 0, err
		}
		if res.Get("done").Bool() {
			return 0, io.EOF
		}
		s.piece = bytesOf(res.Get("value"))
	}
	n := copy(p, s.piece)
	s.piece = s.piece[n:]
	return n, nil
}

func checkResponse(key string, resp response, opts *storage.GetOptions, notFound []int) ([]byte, error) {
	data, err := s3req.CheckStatus(key, resp.status, resp.body, notFound)
	if err == nil {
		err = s3req.CheckConditions(key, opts, resp.etag, resp.lastModified)
	}
	return data, err
}

// HTTP reads objects at baseURL/<key> with fetch (public buckets, R2
// public/custom domains, any static file server supporting Range).
type HTTP struct {
	base     string
	header   map[string]string
	notFound []int
}

// NewHTTP returns a fetch-based storage. header is sent with every request
// (e.g. {"authorization": "Bearer ..."}); it may be nil.
func NewHTTP(baseURL string, header map[string]string) *HTTP {
	return &HTTP{base: strings.TrimRight(baseURL, "/"), header: header}
}

// Get implements storage.Storage.
func (h *HTTP) Get(ctx context.Context, key string, opts *storage.GetOptions) ([]byte, error) {
	obj, err := storage.ReadIfChanged(ctx, h, key, opts, h.get)
	return obj.Data, err
}

func (h *HTTP) get(ctx context.Context, key string, opts *storage.GetOptions, last storage.Object) (storage.Object, error) {
	r, err := s3req.GetURL(h.base+"/"+s3req.EscapePath(key), opts)
	if err != nil {
		return storage.Object{}, fmt.Errorf("fetch %s: %w", key, err)
	}
	r.MaxSize = storage.MaxSize(ctx)
	resp, err := fetch(ctx, request(r.IfNoneMatch(last.Version)), h.header, nil)
	if err != nil {
		return storage.Object{}, fmt.Errorf("fetch %s: %w", key, err)
	}
	data, err := checkResponse(key, resp, opts, h.notFound)
	return storage.Object{Data: data, Version: s3req.Version(resp.etag, resp.lastModified, resp.header("date"))}, err
}

// S3 reads from an S3-compatible bucket with SigV4-signed fetch requests.
type S3 struct {
	cfg      storage.S3Config
	notFound []int
}

// NewS3 returns a fetch-based storage for an S3-compatible bucket prefix.
// Anonymous S3 access answers 403 for missing keys, so it is treated as
// "not found" when cfg.Anonymous is set.
func NewS3(cfg storage.S3Config) *S3 {
	s := &S3{cfg: cfg}
	if cfg.Anonymous {
		s.notFound = []int{403}
	}
	return s
}

// Get implements storage.Storage.
func (s *S3) Get(ctx context.Context, key string, opts *storage.GetOptions) ([]byte, error) {
	obj, err := storage.ReadIfChanged(ctx, s, key, opts, s.get)
	return obj.Data, err
}

func (s *S3) get(ctx context.Context, key string, opts *storage.GetOptions, last storage.Object) (storage.Object, error) {
	resp, err := fetch(ctx, func() (s3req.Request, error) {
		r, err := s3req.Get(&s.cfg, key, opts, time.Now())
		r.MaxSize = storage.MaxSize(ctx)
		return r.IfNoneMatch(last.Version), err
	}, nil, nil)
	if err != nil {
		return storage.Object{}, fmt.Errorf("fetch %s: %w", key, err)
	}
	data, err := checkResponse(key, resp, opts, s.notFound)
	return storage.Object{Data: data, Version: resp.etag}, err
}

// List implements storage.Lister with ListObjectsV2.
func (s *S3) List(ctx context.Context, prefix string) ([]string, error) {
	var out []string
	token := ""
	for {
		resp, err := fetch(ctx, func() (s3req.Request, error) { return s3req.List(&s.cfg, prefix, token, time.Now()) }, nil, nil)
		if err != nil {
			return nil, err
		}
		if resp.status != 200 {
			return nil, s3req.MarkThrottled(fmt.Errorf("s3: listing %q: status %d: %s", prefix, resp.status, resp.body), resp.status)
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

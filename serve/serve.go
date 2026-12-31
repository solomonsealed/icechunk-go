// Package serve exposes an Icechunk repository over a small HTTP API:
//
//	GET /                          repository summary (spec version, branches, tags)
//	GET /log?ref=main&limit=50     commit history
//	GET /nodes?ref=main            arrays and groups with shape, dtype, chunking
//	GET /array/<path>?ref=main&slice=0:10,5
//	                               array values as JSON, with bytes in base64
//	                               (or raw bytes with format=binary);
//	                               slices may have steps ("::2") and integer or boolean
//	                               lists ("[3, 0, 7]"), as in NumPy
//	GET /chunks/<path>?ref=main&limit=1000&offset=0
//	                               chunk references (inline / native / virtual),
//	                               at most Service.MaxChunkRefs in one answer;
//	                               offset skips the first ones, and a snapshot id
//	                               as ref keeps them the same from page to page
//	GET /zarr/<ref>/<key>          read-only Zarr v3 store (with Range support),
//	                               so any Zarr client can read the repository;
//	                               HEAD answers from sizes, without the value
//
// With Service.WriteToken set, requests carrying "Authorization: Bearer
// <WriteToken>" can also write, each request in one commit (rebased onto
// concurrent commits that do not conflict):
//
//	POST /arrays/<path>?branch=main&message=...   create an array (JSON spec)
//	PUT  /array/<path>?branch=main&message=...    write a region (JSON values)
//
// PUT takes the elements of a variable_length_bytes array in base64, as GET
// returns them, and POST its fill_value, as in zarr.json.
//
// <ref> is a branch, a tag or a snapshot id (tried in that order); in
// /zarr/ paths, escape "/" inside ref names as %2F. The
// package does not depend on net/http: Service.Handle takes and returns
// plain structs, so it runs unchanged inside a Cloudflare Worker (see
// cfworker) or behind net/http (see package serve/nethttp).
package serve

import (
	"cmp"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"math/bits"
	"net/url"
	"slices"
	"strconv"
	"strings"

	icechunk "github.com/solomonsealed/icechunk-go"
	"github.com/solomonsealed/icechunk-go/icezarr"
	"github.com/solomonsealed/icechunk-go/storage"
	zarr "github.com/solomonsealed/zarr-go"
)

// Request is the part of an HTTP request the service looks at.
type Request struct {
	Method string
	URL    *url.URL
	// Header holds request headers with lower-case names ("range", and
	// "authorization" for writes).
	Header map[string]string
	// Body is the request body (write endpoints only).
	Body []byte
	// ReadBody, if set, is called for the body in place of Body, and only
	// once the service has found the token of a write right: anyone can send
	// a large body. An error that wraps ErrBodyTooLarge is answered with 413,
	// any other with 400.
	ReadBody func(ctx context.Context) ([]byte, error)
}

// ErrBodyTooLarge is what Request.ReadBody returns for a body larger than
// the server takes.
var ErrBodyTooLarge = errors.New("the request body is too large")

// Response is an HTTP response.
type Response struct {
	Status int
	Header map[string]string
	Body   []byte
}

// Service serves one repository.
type Service struct {
	Repo *icechunk.Repository
	// DefaultRef is used when a request names no ref ("main" when empty).
	DefaultRef string
	// MaxElements bounds the size of /array responses (default 4 Mi elements).
	MaxElements uint64
	// MaxChunkRefs bounds the size of /chunks responses (default 100,000
	// chunk refs).
	MaxChunkRefs int
	// WriteToken enables the write endpoints (see the package doc) for requests
	// carrying "Authorization: Bearer <WriteToken>". Empty disables writes.
	WriteToken string
}

type httpError struct {
	status int
	msg    string
}

func (e *httpError) Error() string { return e.msg }

func badRequest(format string, args ...any) error {
	return &httpError{400, fmt.Sprintf(format, args...)}
}

// Handle serves one request.
func (s *Service) Handle(ctx context.Context, r *Request) *Response {
	resp, err := s.route(ctx, r)
	if err != nil {
		resp = errorResponse(err)
	}
	if resp.Header == nil {
		resp.Header = map[string]string{}
	}
	resp.Header["access-control-allow-origin"] = "*"
	resp.Header["access-control-expose-headers"] = "content-range, content-length, x-shape, x-dtype, x-snapshot-id"
	if r.Method == "HEAD" {
		// Zarr keys answer HEAD without reading their value, setting the
		// length they would have sent.
		if _, ok := resp.Header["content-length"]; !ok {
			resp.Header["content-length"] = strconv.Itoa(len(resp.Body))
		}
		resp.Body = nil
	}
	return resp
}

func errorResponse(err error) *Response {
	status := 500
	var he *httpError
	switch {
	case errors.As(err, &he):
		status = he.status
	case errors.Is(err, icechunk.ErrRefNotFound), errors.Is(err, icechunk.ErrNodeNotFound),
		errors.Is(err, icechunk.ErrKeyNotFound), errors.Is(err, icechunk.ErrSnapshotNotFound):
		status = 404
	case errors.Is(err, icechunk.ErrNotAnArray), errors.Is(err, zarr.ErrUnsupported):
		status = 400
	case errors.Is(err, icechunk.ErrChunkModified), errors.Is(err, icechunk.ErrConflict):
		// The object behind a virtual chunk changed since it was referenced,
		// or another commit changed what a write changes.
		status = 409
	case errors.Is(err, icechunk.ErrNoChanges):
		status = 400 // a write of no elements
	case errors.Is(err, icechunk.ErrRepositoryNotOnline), errors.Is(err, icechunk.ErrFeatureDisabled),
		errors.Is(err, icechunk.ErrReadOnlyStorage):
		status = 403
	case errors.Is(err, storage.ErrThrottled), errors.Is(err, icechunk.ErrTooManyRetries):
		status = 503 // try again later
	}
	body, _ := json.Marshal(map[string]string{"error": err.Error()})
	return &Response{Status: status, Header: map[string]string{"content-type": "application/json"}, Body: body}
}

func jsonResponse(v any) (*Response, error) {
	body, err := json.Marshal(v)
	if err != nil {
		return nil, err
	}
	return &Response{Status: 200, Header: map[string]string{"content-type": "application/json"}, Body: body}, nil
}

func (s *Service) route(ctx context.Context, r *Request) (*Response, error) {
	switch r.Method {
	case "OPTIONS":
		return &Response{Status: 204, Header: map[string]string{
			"access-control-allow-methods": "GET, HEAD, OPTIONS, POST, PUT",
			"access-control-allow-headers": "range, authorization, content-type",
		}}, nil
	case "POST", "PUT":
		return s.write(ctx, r)
	case "GET", "HEAD":
	default:
		return nil, &httpError{405, "method not allowed"}
	}
	path := r.URL.Path
	q := r.URL.Query()
	if raw := r.URL.EscapedPath(); strings.HasPrefix(raw, "/zarr/") {
		// The ref is one escaped segment ("feature%2Fx" for "feature/x").
		rawRef, rawKey, _ := strings.Cut(strings.TrimPrefix(raw, "/zarr/"), "/")
		ref, err1 := url.PathUnescape(rawRef)
		key, err2 := url.PathUnescape(rawKey)
		if err1 != nil || err2 != nil {
			return nil, badRequest("invalid path %q", raw)
		}
		return s.zarr(ctx, r.Method == "HEAD", ref, key, r.Header["range"])
	}
	switch {
	case path == "/" || path == "":
		return s.summary(ctx)
	case path == "/log":
		return s.log(ctx, q)
	case path == "/nodes":
		return s.nodes(ctx, q)
	case strings.HasPrefix(path, "/array/"):
		return s.array(ctx, strings.TrimPrefix(path, "/array/"), q)
	case strings.HasPrefix(path, "/chunks/"):
		return s.chunks(ctx, strings.TrimPrefix(path, "/chunks/"), q)
	}
	return nil, &httpError{404, "not found: " + path}
}

// resolve turns a ref string into a session: branch, then tag, then id.
func (s *Service) resolve(ctx context.Context, ref string) (*icechunk.Session, error) {
	if ref == "" {
		ref = s.DefaultRef
	}
	if ref == "" {
		ref = "main"
	}
	sess, err := s.Repo.ReadonlySession(ctx, icechunk.AtBranch(ref))
	if !errors.Is(err, icechunk.ErrRefNotFound) {
		return sess, err
	}
	sess, err = s.Repo.ReadonlySession(ctx, icechunk.AtTag(ref))
	if !errors.Is(err, icechunk.ErrRefNotFound) {
		return sess, err
	}
	if id, perr := icechunk.ParseSnapshotID(ref); perr == nil {
		return s.Repo.ReadonlySession(ctx, icechunk.AtSnapshot(id))
	}
	return nil, err
}

func (s *Service) summary(ctx context.Context) (*Response, error) {
	out := map[string]any{"spec_version": s.Repo.SpecVersion()}
	if s.Repo.SpecVersion() >= 2 {
		// The repo info file holds every ref: read it once, so that the
		// branches and tags are from the same moment.
		info, err := s.Repo.RepoInfo(ctx)
		if err != nil {
			e := map[string]string{"error": err.Error()}
			out["branches"], out["tags"] = e, e
		} else {
			out["branches"], out["tags"] = refIDs(info.Branches), refIDs(info.Tags)
		}
		return jsonResponse(out)
	}
	refs := func(list func(context.Context) ([]string, error), lookup func(context.Context, string) (icechunk.SnapshotID, error)) any {
		names, err := list(ctx)
		if err != nil {
			return map[string]string{"error": err.Error()}
		}
		m := map[string]string{}
		for _, n := range names {
			if id, err := lookup(ctx, n); err == nil {
				m[n] = id.String()
			}
		}
		return m
	}
	out["branches"] = refs(s.Repo.ListBranches, s.Repo.LookupBranch)
	out["tags"] = refs(s.Repo.ListTags, s.Repo.LookupTag)
	return jsonResponse(out)
}

func refIDs(refs map[string]icechunk.SnapshotID) map[string]string {
	m := make(map[string]string, len(refs))
	for name, id := range refs {
		m[name] = id.String()
	}
	return m
}

type commitJSON struct {
	ID        string         `json:"id"`
	Parent    string         `json:"parent,omitempty"`
	FlushedAt string         `json:"flushed_at"`
	Message   string         `json:"message"`
	Metadata  map[string]any `json:"metadata,omitempty"`
}

func (s *Service) log(ctx context.Context, q url.Values) (*Response, error) {
	limit := 100
	if l := q.Get("limit"); l != "" {
		n, err := strconv.Atoi(l)
		if err != nil || n <= 0 {
			return nil, badRequest("invalid limit %q", l)
		}
		limit = n
	}
	sess, err := s.resolve(ctx, q.Get("ref"))
	if err != nil {
		return nil, err
	}
	out := []commitJSON{}
	for si, err := range s.Repo.Ancestry(ctx, icechunk.AtSnapshot(sess.SnapshotID())) {
		if err != nil {
			return nil, err
		}
		c := commitJSON{ID: si.ID.String(), FlushedAt: si.FlushedAt.Format("2006-01-02T15:04:05.000000Z07:00"), Message: si.Message, Metadata: si.Metadata}
		if si.ParentID != nil {
			c.Parent = si.ParentID.String()
		}
		out = append(out, c)
		if len(out) >= limit {
			break
		}
	}
	return jsonResponse(out)
}

type nodeJSON struct {
	Path           string         `json:"path"`
	Type           string         `json:"type"`
	Shape          []uint64       `json:"shape,omitempty"`
	ChunkShape     []uint64       `json:"chunk_shape,omitempty"`
	DType          string         `json:"dtype,omitempty"`
	DimensionNames []string       `json:"dimension_names,omitempty"`
	Attributes     map[string]any `json:"attributes,omitempty"`
}

func (s *Service) nodes(ctx context.Context, q url.Values) (*Response, error) {
	sess, err := s.resolve(ctx, q.Get("ref"))
	if err != nil {
		return nil, err
	}
	nodes, err := sess.Nodes()
	if err != nil {
		return nil, err
	}
	out := make([]nodeJSON, 0, len(nodes))
	for _, n := range nodes {
		nj := nodeJSON{Path: n.Path, Type: n.Type.String()}
		if n.Type == icechunk.ArrayNode {
			if md, err := zarr.ParseMetadata(n.ZarrMetadata); err == nil {
				nj.Shape, nj.ChunkShape, nj.DType, nj.Attributes = md.Shape, md.ChunkShape, md.DataType.Name, md.Attributes
			}
			nj.DimensionNames = n.Array.DimensionNames
		} else if attrs, err := zarr.Attributes(n.ZarrMetadata); err == nil && len(attrs) > 0 {
			nj.Attributes = attrs
		}
		out = append(out, nj)
	}
	resp, err := jsonResponse(out)
	if resp != nil {
		resp.Header["x-snapshot-id"] = sess.SnapshotID().String()
	}
	return resp, err
}

func (s *Service) array(ctx context.Context, path string, q url.Values) (*Response, error) {
	sess, err := s.resolve(ctx, q.Get("ref"))
	if err != nil {
		return nil, err
	}
	arr, err := icezarr.OpenArray(ctx, sess, path, nil)
	if err != nil {
		return nil, err
	}
	sel, err := zarr.ParseSelector(q.Get("slice"))
	if err != nil {
		return nil, badRequest("%v", err)
	}
	shape, err := arr.SelectionShape(sel...)
	if err != nil {
		return nil, badRequest("%v", err)
	}
	limit := s.MaxElements
	if limit == 0 {
		limit = 4 << 20
	}
	n := uint64(0)
	if !slices.Contains(shape, 0) {
		n = 1
		for _, c := range shape {
			hi, lo := bits.Mul64(n, c)
			if hi != 0 {
				return nil, badRequest("selection has more than the limit of %d elements; narrow it with ?slice=", limit)
			}
			n = lo
		}
	}
	if n > limit {
		return nil, badRequest("selection has %d elements, more than the limit of %d; narrow it with ?slice=", n, limit)
	}
	nd, err := arr.Get(ctx, sel...)
	if err != nil {
		return nil, err
	}
	shapeStr := strings.Trim(strings.Join(strings.Fields(fmt.Sprint(shape)), ","), "[]")
	if q.Get("format") == "binary" {
		if nd.DataType.Variable() {
			return nil, badRequest("format=binary is not available for %s data", nd.DataType.Name)
		}
		return &Response{Status: 200, Body: nd.Data, Header: map[string]string{
			"content-type":  "application/octet-stream",
			"x-shape":       shapeStr,
			"x-dtype":       nd.DataType.Name,
			"x-snapshot-id": sess.SnapshotID().String(),
		}}, nil
	}
	resp, err := jsonResponse(nd)
	if resp != nil {
		resp.Header["x-snapshot-id"] = sess.SnapshotID().String()
	}
	return resp, err
}

func (s *Service) chunks(ctx context.Context, path string, q url.Values) (*Response, error) {
	sess, err := s.resolve(ctx, q.Get("ref"))
	if err != nil {
		return nil, err
	}
	most := cmp.Or(s.MaxChunkRefs, 100_000)
	limit, offset := min(1000, most), 0
	if l := q.Get("limit"); l != "" {
		if limit, err = strconv.Atoi(l); err != nil || limit <= 0 {
			return nil, badRequest("invalid limit %q", l)
		}
	}
	if o := q.Get("offset"); o != "" {
		if offset, err = strconv.Atoi(o); err != nil || offset < 0 {
			return nil, badRequest("invalid offset %q", o)
		}
	}
	type chunkJSON struct {
		Coords   []uint32 `json:"coords"`
		Kind     string   `json:"kind"`
		Size     uint64   `json:"size"`
		ChunkID  string   `json:"chunk_id,omitempty"`
		Location string   `json:"location,omitempty"`
		Offset   uint64   `json:"offset,omitempty"`
	}
	out := []chunkJSON{}
	for e, err := range sess.ChunkRefs(ctx, path) {
		if err != nil {
			return nil, err
		}
		if offset > 0 {
			offset--
			continue
		}
		// Only now, and not for the limit itself: clients that want all the
		// refs of an array pass one that is larger than any.
		if len(out) == most {
			return nil, badRequest("more than the limit of %d chunk refs; read them in parts with ?limit= and &offset=", most)
		}
		c := chunkJSON{Coords: e.Coords, Kind: e.Ref.Kind.String(), Size: e.Ref.Size(), Location: e.Ref.Location}
		if e.Ref.Kind != icechunk.InlineChunk {
			c.Offset = e.Ref.Offset
		}
		if e.Ref.Kind == icechunk.NativeChunk {
			c.ChunkID = e.Ref.ID.String()
		}
		out = append(out, c)
		if len(out) >= limit {
			break
		}
	}
	return jsonResponse(out)
}

// zarr serves a key of the Zarr store. A HEAD request gets the headers a
// GET would without reading the value: sizes come from the snapshot and
// manifests. A virtual chunk's source object is still checked with a
// one-byte read, so that HEAD fails as GET would once the object has
// changed since it was referenced.
func (s *Service) zarr(ctx context.Context, head bool, ref, key, rangeHeader string) (*Response, error) {
	sess, err := s.resolve(ctx, ref)
	if err != nil {
		return nil, err
	}
	store := sess.Store()
	header := map[string]string{"content-type": "application/octet-stream", "accept-ranges": "bytes"}
	if key == "zarr.json" || strings.HasSuffix(key, "/zarr.json") {
		header["content-type"] = "application/json"
	}
	if id, err := icechunk.ParseSnapshotID(ref); err == nil && id == sess.SnapshotID() {
		header["cache-control"] = "public, max-age=31536000, immutable"
	}
	if rangeHeader == "" && !head {
		body, err := store.Get(ctx, key)
		if err != nil {
			return nil, err
		}
		return &Response{Status: 200, Header: header, Body: body}, nil
	}
	size, err := store.Size(ctx, key)
	if err != nil {
		return nil, err
	}
	status, off, n := 200, int64(0), size
	if rangeHeader != "" {
		if off, n, err = parseRange(rangeHeader, size); err != nil {
			return &Response{Status: 416, Header: map[string]string{"content-range": fmt.Sprintf("bytes */%d", size)}}, nil
		}
		status = 206
		header["content-range"] = fmt.Sprintf("bytes %d-%d/%d", off, off+n-1, size)
	}
	if head {
		if err := checkSource(ctx, sess, key, off, n); err != nil {
			return nil, err
		}
		header["content-length"] = strconv.FormatInt(n, 10)
		return &Response{Status: status, Header: header}, nil
	}
	body, err := store.GetRange(ctx, key, off, n)
	if err != nil {
		return nil, err
	}
	return &Response{Status: status, Header: header, Body: body}, nil
}

// checkSource reads one byte at off of key's value when it is a virtual
// chunk and GET would read some of it, failing as that GET would if the
// chunk's source object has changed or gone.
func checkSource(ctx context.Context, sess *icechunk.Session, key string, off, n int64) error {
	path, coords, ok := chunkKey(key)
	if !ok || n == 0 {
		return nil
	}
	ref, err := sess.ChunkRef(ctx, path, coords)
	if err != nil || ref == nil || ref.Kind != icechunk.VirtualChunk {
		return err
	}
	_, err = sess.Store().GetRange(ctx, key, off, 1)
	return err
}

// chunkKey splits a chunk key, "<path>/c/<i>/<j>…", into the array's path
// and the chunk's coordinates. As in the store, the chunk marker is the
// last "c" segment followed only by integers.
func chunkKey(key string) (path string, coords []uint32, ok bool) {
	segs := strings.Split(key, "/")
	for i := len(segs) - 1; i >= 0; i-- {
		if segs[i] == "c" {
			for _, s := range segs[i+1:] {
				v, err := strconv.ParseUint(s, 10, 32)
				if err != nil {
					return "", nil, false
				}
				coords = append(coords, uint32(v))
			}
			return "/" + strings.Join(segs[:i], "/"), coords, true
		}
		if _, err := strconv.ParseUint(segs[i], 10, 32); err != nil {
			return "", nil, false
		}
	}
	return "", nil, false
}

// parseRange parses a single-range "bytes=a-b", "bytes=a-" or "bytes=-n".
func parseRange(h string, size int64) (off, n int64, err error) {
	spec, ok := strings.CutPrefix(strings.TrimSpace(h), "bytes=")
	if !ok || strings.Contains(spec, ",") {
		return 0, 0, fmt.Errorf("unsupported range %q", h)
	}
	a, b, ok := strings.Cut(spec, "-")
	if !ok {
		return 0, 0, fmt.Errorf("invalid range %q", h)
	}
	switch {
	case a == "":
		suffix, err := strconv.ParseInt(b, 10, 64)
		if err != nil || suffix <= 0 || size == 0 {
			return 0, 0, fmt.Errorf("invalid range %q", h)
		}
		suffix = min(suffix, size)
		return size - suffix, suffix, nil
	default:
		start, err := strconv.ParseInt(a, 10, 64)
		if err != nil || start < 0 || start >= size {
			return 0, 0, fmt.Errorf("invalid range %q", h)
		}
		end := size - 1
		if b != "" {
			if end, err = strconv.ParseInt(b, 10, 64); err != nil || end < start {
				return 0, 0, fmt.Errorf("invalid range %q", h)
			}
			end = min(end, size-1)
		}
		return start, end - start + 1, nil
	}
}

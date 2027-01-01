//go:build js && wasm

// Run with Node:
//
//	GOOS=js GOARCH=wasm go test -exec="$(go env GOROOT)/lib/wasm/go_js_wasm_exec" ./cfworker

package cfworker

import (
	"context"
	"errors"
	"math"
	"slices"
	"strconv"
	"strings"
	"syscall/js"
	"testing"

	"github.com/solomonsealed/icechunk-go/storage"
	"github.com/solomonsealed/icechunk-go/storage/storagetest"
)

type fakeObject struct {
	metadata js.Value
	data     []byte
}

// fakeR2 implements the R2 binding methods used by R2. Its conditions,
// range results and pagination follow the Workers R2 API reference.
// Put records its options, and fault makes the next put fail:
// "null" answers null without storing (a failed condition), "store-null"
// stores and answers null (a retried write tripping its own condition),
// "store-throw" stores and rejects (a lost response), "throw" rejects.
type fakeR2 struct {
	objects map[string]fakeObject
	lastPut js.Value // the options of the last put
	fault   string
	n       int
	binding js.Value
}

func newFakeR2(t *testing.T) *fakeR2 {
	f := &fakeR2{objects: map[string]fakeObject{}}
	resolve := func(v any) js.Value { return jsPromise.Call("resolve", v) }
	reject := func(message string) js.Value {
		return jsPromise.Call("reject", js.Global().Get("Error").New(message))
	}
	f.binding = jsObject.New()
	bind := func(method string, handler func(js.Value, []js.Value) any) {
		fn := js.FuncOf(handler)
		f.binding.Set(method, fn)
		t.Cleanup(fn.Release)
	}
	bind("get", func(_ js.Value, args []js.Value) any {
		obj, exists := f.objects[args[0].String()]
		if !exists {
			return resolve(js.Null())
		}
		data := obj.data
		if len(args) > 1 {
			opts := args[1]
			if c := opts.Get("onlyIf"); !c.IsUndefined() {
				if tag := c.Get("etagMatches"); !tag.IsUndefined() && tag.String() != obj.metadata.Get("etag").String() {
					return resolve(obj.metadata)
				}
				if tag := c.Get("etagDoesNotMatch"); !tag.IsUndefined() && tag.String() == obj.metadata.Get("etag").String() {
					return resolve(obj.metadata)
				}
				if before := c.Get("uploadedBefore"); !before.IsUndefined() &&
					obj.metadata.Get("uploaded").Call("getTime").Float() >= before.Call("getTime").Float() {
					return resolve(obj.metadata)
				}
			}
			if r := opts.Get("range"); !r.IsUndefined() {
				offset, length := r.Get("offset").Int(), r.Get("length").Int()
				if offset < 0 || offset >= len(data) || length <= 0 {
					return reject("The requested range is not satisfiable (10039)")
				}
				data = data[offset : offset+min(length, len(data)-offset)]
			}
		}
		// Response supplies a new ArrayBuffer on arrayBuffer(), just as
		// a successful R2 get does. The stored metadata has no body.
		body := js.Global().Get("Response").New(toUint8Array(data))
		return resolve(jsObject.Call("assign", body, obj.metadata))
	})
	bind("head", func(_ js.Value, args []js.Value) any {
		if o, ok := f.objects[args[0].String()]; ok {
			return resolve(o.metadata)
		}
		return resolve(js.Null())
	})
	bind("put", func(_ js.Value, args []js.Value) any {
		key, opts := args[0].String(), args[2]
		f.lastPut = opts
		fault := f.fault
		f.fault = ""
		if h := opts.Get("onlyIf"); !h.IsUndefined() {
			obj, exists := f.objects[key]
			if h.Call("get", "if-none-match").String() == "*" && exists {
				return resolve(js.Null())
			}
			if tag := h.Call("get", "if-match"); !tag.IsNull() &&
				(!exists || tag.String() != `"`+obj.metadata.Get("etag").String()+`"`) {
				return resolve(js.Null())
			}
		}
		store := func() js.Value {
			f.n++
			o := jsObject.New()
			o.Set("key", key)
			o.Set("etag", "e"+strconv.Itoa(f.n))
			o.Set("size", args[1].Length())
			o.Set("uploaded", jsDate.New())
			meta := jsObject.New()
			if m := opts.Get("customMetadata"); m.Type() == js.TypeObject {
				meta = jsObject.Call("assign", meta, m)
			}
			o.Set("customMetadata", meta)
			data := make([]byte, args[1].Length())
			js.CopyBytesToGo(data, args[1])
			f.objects[key] = fakeObject{metadata: o, data: data}
			return o
		}
		switch fault {
		case "null":
			return resolve(js.Null())
		case "store-null":
			store()
			return resolve(js.Null())
		case "store-throw":
			store()
			return reject("network connection lost")
		case "throw":
			return reject("network connection lost")
		}
		return resolve(store())
	})
	bind("delete", func(_ js.Value, args []js.Value) any {
		delete(f.objects, args[0].String())
		return resolve(js.Undefined())
	})
	bind("list", func(_ js.Value, args []js.Value) any {
		opts := args[0]
		prefix := opts.Get("prefix").String()
		cursor := opts.Get("cursor")
		var keys []string
		for key := range f.objects {
			if strings.HasPrefix(key, prefix) && (cursor.IsUndefined() || key > cursor.String()) {
				keys = append(keys, key)
			}
		}
		slices.Sort(keys)
		// One object per page forces the contract's two-object listing
		// to exercise the cursor and truncated flag.
		page := jsObject.New()
		objects := js.Global().Get("Array").New()
		if len(keys) > 0 {
			objects.Call("push", f.objects[keys[0]].metadata)
		}
		page.Set("objects", objects)
		page.Set("truncated", len(keys) > 1)
		if len(keys) > 1 {
			page.Set("cursor", keys[0])
		}
		return resolve(page)
	})
	return f
}

func TestR2FakeContract(t *testing.T) {
	f := newFakeR2(t)
	storagetest.Run(t, NewR2(f.binding, ""), storagetest.Options{})
}

func TestR2PutStorageClassMetadataAndReadBack(t *testing.T) {
	ctx := context.Background()
	f := newFakeR2(t)
	r := NewR2(f.binding, "repo")
	opts := func(id string, o storage.PutOptions) *storage.PutOptions {
		o.StorageClass = "InfrequentAccess"
		o.Metadata = map[string]string{"icfiletype": "repo-info", storage.WriteIDMetadataKey: id}
		return &o
	}

	v, err := r.Put(ctx, "repo", []byte("one"), opts("w1", storage.PutOptions{IfNotExists: true}))
	if err != nil || v != "e1" {
		t.Fatalf("put: %q, %v", v, err)
	}
	if c := f.lastPut.Get("storageClass"); c.Type() != js.TypeString || c.String() != "InfrequentAccess" {
		t.Errorf("storageClass = %v", c)
	}
	if m := f.lastPut.Get("customMetadata"); m.Get("icfiletype").String() != "repo-info" || m.Get(storage.WriteIDMetadataKey).String() != "w1" {
		t.Errorf("customMetadata = %v", js.Global().Get("JSON").Call("stringify", m))
	}
	if h := f.lastPut.Get("onlyIf"); h.Call("get", "if-none-match").String() != "*" {
		t.Errorf("onlyIf = %v", h)
	}

	f.fault = "store-throw"
	if v, err := r.Put(ctx, "repo", []byte("two"), opts("w2", storage.PutOptions{IfMatch: "e1"})); err != nil || v != "e2" {
		t.Errorf("lost response: %q, %v", v, err)
	}
	f.fault = "store-null"
	if v, err := r.Put(ctx, "repo", []byte("three"), opts("w3", storage.PutOptions{IfMatch: "e2"})); err != nil || v != "e3" {
		t.Errorf("replayed write: %q, %v", v, err)
	}
	f.fault = "null"
	if _, err := r.Put(ctx, "repo", []byte("four"), opts("w4", storage.PutOptions{IfMatch: "e1"})); !errors.Is(err, storage.ErrPreconditionFailed) {
		t.Errorf("conflict: %v", err)
	}
	f.fault = "throw"
	if _, err := r.Put(ctx, "repo", []byte("five"), opts("w5", storage.PutOptions{IfMatch: "e3"})); err == nil || errors.Is(err, storage.ErrPreconditionFailed) {
		t.Errorf("lost write: %v", err)
	}
	// Plain writes set no options they do not need.
	if _, err := r.Put(ctx, "chunks/x", []byte("c"), nil); err != nil {
		t.Fatal(err)
	}
	if f.lastPut.Get("storageClass").Type() != js.TypeUndefined || f.lastPut.Get("customMetadata").Type() != js.TypeUndefined {
		t.Errorf("plain put options: %v", js.Global().Get("JSON").Call("stringify", f.lastPut))
	}
}

// fakeFetch replaces the global fetch: it records each request's method
// and headers, and answers with respond(method).
func fakeFetch(t *testing.T, respond func(method string) (status int, headers map[string]any)) *[]map[string]string {
	var seen []map[string]string
	old := js.Global().Get("fetch")
	fn := js.FuncOf(func(_ js.Value, args []js.Value) any {
		init := args[1]
		h := map[string]string{"method": init.Get("method").String()}
		hs := init.Get("headers")
		keys := jsObject.Call("keys", hs)
		for i := 0; i < keys.Length(); i++ {
			k := keys.Index(i).String()
			h[strings.ToLower(k)] = hs.Get(k).String()
		}
		seen = append(seen, h)
		status, headers := respond(h["method"])
		ri := jsObject.New()
		ri.Set("status", status)
		ri.Set("headers", js.ValueOf(headers))
		body := js.Null()
		if status != 204 && h["method"] != "HEAD" && status != 412 {
			body = js.ValueOf("")
		}
		return jsPromise.Call("resolve", js.Global().Get("Response").New(body, ri))
	})
	js.Global().Set("fetch", fn)
	t.Cleanup(func() { js.Global().Set("fetch", old); fn.Release() })
	return &seen
}

// A range that ends beyond 2^63-1 is an error before any fetch (#105).
func TestInvalidRangeIsNotFetched(t *testing.T) {
	ctx := context.Background()
	seen := fakeFetch(t, func(string) (int, map[string]any) { return 200, map[string]any{} })
	for name, st := range map[string]storage.Storage{
		"HTTP": NewHTTP("https://objects.example", nil),
		"S3":   NewS3(storage.S3Config{Bucket: "b", Endpoint: "https://s3.example", AccessKeyID: "AK", SecretAccessKey: "SK"}),
	} {
		*seen = nil
		if data, err := st.Get(ctx, "object", storage.RangeOf(math.MaxInt64-9, 11)); err == nil || !strings.Contains(err.Error(), "invalid range") || data != nil || len(*seen) != 0 {
			t.Errorf("%s: 11 bytes at 2^63-10: %q, %v after %v", name, data, err, *seen)
		}
		// The fake answers with no bytes: only the request matters here.
		st.Get(ctx, "object", storage.RangeOf(2, 3))
		if len(*seen) != 1 || (*seen)[0]["range"] != "bytes=2-4" {
			t.Errorf("%s: 3 bytes at 2: fetched %v", name, *seen)
		}
	}
}

func TestS3PutHeadersAndReadBack(t *testing.T) {
	ctx := storage.WithUserAgent(context.Background(), "icechunk/2.4.2")
	s := NewS3(storage.S3Config{Bucket: "b", Endpoint: "https://s3.example", AccessKeyID: "AK", SecretAccessKey: "SK"})
	var stored string // the write id the fake store holds
	seen := fakeFetch(t, func(method string) (int, map[string]any) {
		switch method {
		case "PUT":
			return 412, map[string]any{}
		case "HEAD":
			return 200, map[string]any{"etag": `"e9"`, "x-amz-meta-icechunkwriteid": stored}
		}
		return 500, map[string]any{}
	})
	opts := &storage.PutOptions{IfMatch: "e1", StorageClass: "STANDARD_IA",
		Metadata: map[string]string{"icfiletype": "repo-info", storage.WriteIDMetadataKey: "w1"}}

	// The PUT trips a condition, but the stored object holds our write id.
	stored = "w1"
	v, err := s.Put(ctx, "repo", []byte("x"), opts)
	if err != nil || v != "e9" {
		t.Fatalf("replayed write: %q, %v", v, err)
	}
	if len(*seen) != 2 || (*seen)[1]["method"] != "HEAD" {
		t.Fatalf("requests: %v", *seen)
	}
	put := (*seen)[0]
	if put["user-agent"] != "icechunk/2.4.2" || put["x-amz-storage-class"] != "STANDARD_IA" || put["x-amz-meta-icfiletype"] != "repo-info" ||
		put["x-amz-meta-icechunkwriteid"] != "w1" || !strings.Contains(put["authorization"], "x-amz-meta-icfiletype;") {
		t.Errorf("PUT headers: %v", put)
	}
	if (*seen)[1]["user-agent"] != "icechunk/2.4.2" {
		t.Errorf("HEAD headers: %v", (*seen)[1])
	}
	// Another write holds the object: a genuine conflict.
	stored = "other"
	if _, err := s.Put(ctx, "repo", []byte("x"), opts); !errors.Is(err, storage.ErrPreconditionFailed) {
		t.Errorf("conflict: %v", err)
	}
}

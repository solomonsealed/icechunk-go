//go:build js && wasm

package cfworker

import (
	"context"
	"slices"
	"syscall/js"
	"testing"

	"github.com/solomonsealed/icechunk-go/storage"
)

// A read with a storage.LastRead has R2 send the object only if it has changed.
func TestR2UnchangedObjectIsNotSent(t *testing.T) {
	for name, bucket := range map[string]func(t *testing.T) *R2{
		"fake":    func(t *testing.T) *R2 { return NewR2(newFakeR2(t).binding, "") },
		"binding": bucketR2,
	} {
		t.Run(name, func(t *testing.T) {
			r := bucket(t)
			var sent []bool // whether each answer has a body
			get := js.FuncOf(func(_ js.Value, args []js.Value) any {
				var answered js.Func
				answered = js.FuncOf(func(_ js.Value, obj []js.Value) any {
					answered.Release()
					sent = append(sent, !obj[0].Get("arrayBuffer").IsUndefined())
					return obj[0]
				})
				return r.bucket.Call("get", args[0], args[1]).Call("then", answered)
			})
			defer get.Release()
			watched := &R2{bucket: js.ValueOf(map[string]any{"get": get}), prefix: r.prefix}
			ctx := storage.WithLastRead(context.Background(), &storage.LastRead{})
			for _, content := range []string{"one", "two"} {
				version, err := r.Put(ctx, "repo", []byte(content), nil)
				if err != nil {
					t.Fatal(err)
				}
				sent = nil
				for range 2 {
					if data, err := watched.Get(ctx, "repo", nil); err != nil || string(data) != content {
						t.Errorf("Get = %q, %v, want %q", data, err, content)
					}
				}
				if data, v, err := watched.GetVersion(ctx, "repo"); err != nil || string(data) != content || v != version {
					t.Errorf("GetVersion = %q, %q, %v, want %q, %q", data, v, err, content, version)
				}
				if !slices.Equal(sent, []bool{true, false, false}) {
					t.Errorf("%s: answers with a body: %v, want the first one only", content, sent)
				}
			}
		})
	}
}

// So do the storages that use fetch.
func TestFetchUnchangedObjectIsNotSent(t *testing.T) {
	content, etag := "", ""
	var asked []string // If-None-Match of each request
	fetch := js.FuncOf(func(_ js.Value, args []js.Value) any {
		known := ""
		if h := args[1].Get("headers").Get("if-none-match"); h.Type() == js.TypeString {
			known = h.String()
		}
		asked = append(asked, known)
		body, status := js.ValueOf(content), 200
		if known == etag {
			body, status = js.Null(), 304
		}
		return jsPromise.Call("resolve", js.Global().Get("Response").New(body, map[string]any{"status": status, "headers": map[string]any{"etag": etag}}))
	})
	defer fetch.Release()
	old := js.Global().Get("fetch")
	js.Global().Set("fetch", fetch)
	defer js.Global().Set("fetch", old)
	for name, st := range map[string]storage.Storage{
		"HTTP": NewHTTP("https://objects.example", nil),
		"S3":   NewS3(storage.S3Config{Bucket: "b", Endpoint: "https://s3.example", AccessKeyID: "AK", SecretAccessKey: "SK"}),
	} {
		ctx := storage.WithLastRead(context.Background(), &storage.LastRead{})
		known := ""
		for _, content = range []string{"one", "two"} {
			etag, asked = `"`+content+`"`, nil
			for range 2 {
				if data, err := st.Get(ctx, "repo", nil); err != nil || string(data) != content {
					t.Errorf("%s: Get = %q, %v, want %q", name, data, err, content)
				}
			}
			if want := []string{known, etag}; !slices.Equal(asked, want) {
				t.Errorf("%s: If-None-Match %q, want %q", name, asked, want)
			}
			known = etag
		}
	}
}

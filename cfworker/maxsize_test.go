//go:build js && wasm

package cfworker

import (
	"context"
	"errors"
	"syscall/js"
	"testing"

	"github.com/solomonsealed/icechunk-go/storage"
)

// An object in R2 that is larger than the limit is not read: R2 says how large
// it is before its body is read, and the body is given up.
func TestR2ObjectOverTheLimitIsNotRead(t *testing.T) {
	var used []string
	use := func(what string) js.Func {
		return js.FuncOf(func(js.Value, []js.Value) any {
			used = append(used, what)
			return jsPromise.Call("resolve", js.Global().Get("ArrayBuffer").New(10))
		})
	}
	read, cancel := use("arrayBuffer"), use("cancel")
	get := js.FuncOf(func(js.Value, []js.Value) any {
		return jsPromise.Call("resolve", map[string]any{
			"etag": "e1", "size": 5 << 30, "arrayBuffer": read, "body": map[string]any{"cancel": cancel},
		})
	})
	for _, f := range []js.Func{read, cancel, get} {
		defer f.Release()
	}
	r := NewR2(js.ValueOf(map[string]any{"get": get}), "")
	ctx := storage.WithMaxSize(context.Background(), 64<<20)
	if data, err := r.Get(ctx, "repo", nil); !errors.Is(err, storage.ErrTooLarge) || data != nil {
		t.Errorf("Get: %d bytes, %v, want ErrTooLarge", len(data), err)
	}
	if _, _, err := r.GetVersion(ctx, "repo"); !errors.Is(err, storage.ErrTooLarge) {
		t.Errorf("GetVersion: %v, want ErrTooLarge", err)
	}
	if len(used) != 2 || used[0] != "cancel" || used[1] != "cancel" {
		t.Errorf("the bodies: %v, want both given up", used)
	}
	// A range is not bound by it.
	if data, err := r.Get(ctx, "repo", storage.RangeOf(0, 10)); err != nil || len(data) != 10 {
		t.Errorf("a range: %d bytes, %v", len(data), err)
	}
}

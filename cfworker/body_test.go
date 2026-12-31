//go:build js && wasm

package cfworker

import (
	"bytes"
	"context"
	"strings"
	"syscall/js"
	"testing"

	"github.com/solomonsealed/icechunk-go/storage"
)

// A read takes no more of an answer than it asked for, and gives up the
// rest: a server that ignores Range sends the whole object.
func TestFetchBodyIsBounded(t *testing.T) {
	const kib, piece, pieces = 1 << 10, 64 << 10, 100
	object := make([]byte, pieces*piece)
	for i := range pieces {
		object[i*piece] = byte(i)
	}
	for _, c := range []struct {
		name    string
		opts    *storage.GetOptions
		status  int
		headers map[string]any
		body    []byte
		err     string
		pulled  int // the most pieces that the read takes
	}{
		{"range", storage.RangeOf(640*kib, 640*kib), 206, map[string]any{"content-length": "655360"}, object[640*kib : 1280*kib], "", 10},
		{"range, size not stated", storage.RangeOf(640*kib, 640*kib), 206, nil, object[640*kib : 1280*kib], "", 10},
		{"object instead of the range", storage.RangeOf(640*kib, 640*kib), 200, nil, object, "", 22},
		{"object instead of the range, size stated", storage.RangeOf(640*kib, 640*kib), 200, map[string]any{"content-length": "6553600"}, object, "", 22},
		{"object that is the range", storage.RangeOf(0, 6400*kib), 200, map[string]any{"content-length": "6553600"}, object, "", 100},
		{"longer range", storage.RangeOf(640*kib, 640*kib), 206, map[string]any{"content-length": "6553600"}, object, "sent more than the 655360 bytes asked for", 1},
		{"compressed range", storage.RangeOf(640*kib, 640*kib), 206, map[string]any{"content-length": "1000", "content-encoding": "gzip"}, object, "sent more than the 655360 bytes asked for", 13},
		{"error", storage.RangeOf(640*kib, 640*kib), 403, nil, object, "status 403", 3},
		{"whole object", nil, 200, nil, object, "", 100},
		{"whole object within the limit", nil, 200, map[string]any{"content-length": "655360"}, object[:640*kib], "", 10},
		{"whole object within the limit, size not stated", nil, 200, nil, object[:640*kib], "", 10},
		{"whole object over the limit", nil, 200, map[string]any{"content-length": "6553600"}, object, "sent more than the 655360 bytes asked for", 1},
		{"whole object over the limit, size not stated", nil, 200, nil, object, "sent more than the 655360 bytes asked for", 13},
	} {
		pulled, left := 0, false
		pull := js.FuncOf(func(_ js.Value, args []js.Value) any {
			if pulled*piece == len(c.body) {
				args[0].Call("close")
				if waiting := args[0].Get("byobRequest"); waiting.Truthy() {
					waiting.Call("respond", 0)
				}
				return nil
			}
			args[0].Call("enqueue", toUint8Array(c.body[pulled*piece:][:piece]))
			pulled++
			return nil
		})
		cancel := js.FuncOf(func(js.Value, []js.Value) any { left = true; return nil })
		fetch := js.FuncOf(func(js.Value, []js.Value) any {
			body := js.Global().Get("ReadableStream").New(map[string]any{"type": "bytes", "pull": pull, "cancel": cancel})
			return jsPromise.Call("resolve", js.Global().Get("Response").New(body, map[string]any{"status": c.status, "headers": c.headers}))
		})
		old := js.Global().Get("fetch")
		js.Global().Set("fetch", fetch)
		ctx := context.Background()
		if strings.Contains(c.name, "the limit") {
			ctx = storage.WithMaxSize(ctx, 640*kib)
		}
		got, err := NewHTTP("https://objects.example", nil).Get(ctx, "object", c.opts)
		js.Global().Set("fetch", old)
		want := c.body
		if c.opts != nil {
			want = object[c.opts.Range.Offset:][:c.opts.Range.Length]
		}
		if c.err != "" {
			if err == nil || !strings.Contains(err.Error(), c.err) || got != nil {
				t.Errorf("%s: %d bytes, %v, want an error with %q", c.name, len(got), err, c.err)
			}
		} else if err != nil || !bytes.Equal(got, want) {
			t.Errorf("%s: %d bytes, %v, want the %d asked for", c.name, len(got), err, len(want))
		}
		if pulled > c.pulled || left != (pulled*piece < len(c.body)) {
			t.Errorf("%s: read %d pieces of %d, gave up the rest: %v, want at most %d", c.name, pulled, len(c.body)/piece, left, c.pulled)
		}
		for _, f := range []js.Func{pull, cancel, fetch} {
			f.Release()
		}
	}
}

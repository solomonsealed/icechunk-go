//go:build js && wasm

package cfworker

import (
	"context"
	"errors"
	"syscall/js"
	"testing"
	"time"

	"github.com/solomonsealed/icechunk-go/storage"
)

// throttlePuts makes the next n puts of f throw msg, as an R2 binding does.
// With land, the first of them is stored before it throws, and the put
// after it fails its condition, as a write that landed and is retried.
func throttlePuts(f *fakeR2, n int, msg string, land bool) *int {
	put := f.binding.Get("put")
	calls := 0
	fn := js.FuncOf(func(this js.Value, args []js.Value) any {
		calls++
		if calls > n {
			return put.Call("call", this, args[0], args[1], args[2])
		}
		if land && calls == 1 {
			put.Call("call", this, args[0], args[1], args[2])
			f.fault = "null"
		}
		return jsPromise.Call("reject", js.Global().Get("Error").New(msg))
	})
	f.binding.Set("put", fn)
	return &calls
}

func TestR2RetriesThrottledCalls(t *testing.T) {
	ctx := storage.WithRetries(context.Background(), storage.Retries{MaxTries: 4, InitialBackoff: time.Millisecond})
	const tooMany = "put: Reduce your concurrent request rate for the same object. (10058)"

	f := newFakeR2(t)
	calls := throttlePuts(f, 2, tooMany, false)
	if v, err := NewR2(f.binding, "repo").Put(ctx, "repo", []byte("one"), nil); err != nil || v != "e1" || *calls != 3 {
		t.Errorf("put throttled twice: %q, %v after %d calls", v, err, *calls)
	}

	f = newFakeR2(t)
	calls = throttlePuts(f, 100, tooMany, false)
	if _, err := NewR2(f.binding, "repo").Put(ctx, "repo", []byte("one"), nil); !errors.Is(err, storage.ErrThrottled) || *calls != 4 {
		t.Errorf("put throttled throughout: %v after %d calls, want ErrThrottled after 4", err, *calls)
	}

	// Errors without a code to retry are not retried.
	f = newFakeR2(t)
	calls = throttlePuts(f, 1, "put: Your metadata headers exceed the maximum allowed metadata size. (10012)", false)
	if _, err := NewR2(f.binding, "repo").Put(ctx, "repo", []byte("one"), nil); err == nil || errors.Is(err, storage.ErrThrottled) || *calls != 1 {
		t.Errorf("put refused: %v after %d calls, want an error at once", err, *calls)
	}

	// A conditional write that landed before R2 threw is recognised by its
	// write id once its retry fails its condition.
	f = newFakeR2(t)
	calls = throttlePuts(f, 1, "put: We encountered an internal error. Please try again. (10001)", true)
	opts := &storage.PutOptions{IfNotExists: true, Metadata: map[string]string{storage.WriteIDMetadataKey: "w1"}}
	if v, err := NewR2(f.binding, "repo").Put(ctx, "repo", []byte("one"), opts); err != nil || v != "e1" || *calls != 2 {
		t.Errorf("write that landed: %q, %v after %d calls", v, err, *calls)
	}
}

func TestS3RetriesThrottledFetches(t *testing.T) {
	ctx := storage.WithRetries(storage.WithUserAgent(context.Background(), "icechunk/test"), storage.Retries{InitialBackoff: time.Millisecond})
	s := NewS3(storage.S3Config{Bucket: "b", Endpoint: "https://s3.example", AccessKeyID: "AK", SecretAccessKey: "SK"})
	turnAway := 2
	seen := fakeFetch(t, func(method string) (int, map[string]any) {
		if turnAway > 0 {
			turnAway--
			return 429, map[string]any{}
		}
		return 200, map[string]any{"etag": `"e1"`}
	})
	v, err := s.Put(ctx, "repo", []byte("x"), nil)
	if err != nil || v != "e1" || len(*seen) != 3 {
		t.Fatalf("PUT throttled twice: %q, %v after %d requests", v, err, len(*seen))
	}
	for i, r := range *seen {
		if r["method"] != "PUT" || r["user-agent"] != "icechunk/test" || r["authorization"] == "" {
			t.Errorf("try %d: %v", i+1, r)
		}
	}
}

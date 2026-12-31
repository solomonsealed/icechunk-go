//go:build js && wasm

package cfworker

import (
	"context"
	"runtime"
	"syscall/js"
	"testing"

	"github.com/solomonsealed/icechunk-go/storage"
)

// When its context ends, Await leaves a promise to the request that it is for,
// which keeps it until it has settled. A Worker drops it otherwise, and what
// waited for it stayed as long as the isolate.
func TestAwaitLeavesPromise(t *testing.T) {
	var settle, kept js.Value
	executor := js.FuncOf(func(_ js.Value, args []js.Value) any { settle = args[0]; return nil })
	defer executor.Release()
	waitUntil := js.FuncOf(func(_ js.Value, args []js.Value) any { kept = args[0]; return nil })
	defer waitUntil.Release()
	execCtx := jsObject.New()
	execCtx.Set("waitUntil", waitUntil)

	ctx, cancel := context.WithCancel(storage.WithScope(t.Context(), &Request{execCtx: execCtx}))
	cancel()
	before := runtime.NumGoroutine()
	if _, err := Await(ctx, jsPromise.New(executor)); err != context.Canceled {
		t.Errorf("Await returns %v once its context has ended", err)
	}
	if n := runtime.NumGoroutine() - before; n != 0 {
		t.Errorf("Await leaves %d goroutines", n)
	}
	if kept.IsUndefined() {
		t.Fatal("Await leaves the promise to nobody")
	}
	settle.Invoke("late")
	if _, err := Await(t.Context(), kept); err != nil {
		t.Error(err)
	}
}

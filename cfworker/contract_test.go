//go:build js && wasm

package cfworker

import (
	"context"
	"crypto/rand"
	"errors"
	"syscall/js"
	"testing"

	"github.com/solomonsealed/icechunk-go/storage"
	"github.com/solomonsealed/icechunk-go/storage/storagetest"
)

// bucketR2 returns a storage under a new prefix of the R2 bucket binding the
// tests run with: workerd's, on the bucket Miniflare simulates, when
// testdata/workerd/exec.mjs runs them. Under Node there is none, and t is
// skipped.
func bucketR2(t *testing.T) *R2 {
	t.Helper()
	bucket := js.Global().Get("ICECHUNK_TEST_R2")
	if bucket.IsUndefined() {
		t.Skip("no R2 binding: run the tests in workerd, with -exec testdata/workerd/exec.mjs")
	}
	return NewR2(bucket, rand.Text())
}

// TestR2Contract checks R2, with a real binding, against the contract every
// storage meets (storage/storagetest).
func TestR2Contract(t *testing.T) {
	storagetest.Run(t, bucketR2(t), storagetest.Options{})
}

// TestR2ReadBackWithBinding: a conditional write that fails because an
// earlier try of it landed is recognized by its write id, which head reads
// back from the object's custom metadata as fakeR2 assumes.
func TestR2ReadBackWithBinding(t *testing.T) {
	ctx := context.Background()
	r := bucketR2(t)
	opts := func(id string) *storage.PutOptions {
		return &storage.PutOptions{IfNotExists: true, Metadata: map[string]string{storage.WriteIDMetadataKey: id}}
	}
	v, err := r.Put(ctx, "repo", []byte("one"), opts("w1"))
	if err != nil {
		t.Fatal(err)
	}
	if again, err := r.Put(ctx, "repo", []byte("one"), opts("w1")); err != nil || again != v {
		t.Errorf("the same write again: %q, %v; want %q", again, err, v)
	}
	if _, err := r.Put(ctx, "repo", []byte("two"), opts("w2")); !errors.Is(err, storage.ErrPreconditionFailed) {
		t.Errorf("another write: %v, want %v", err, storage.ErrPreconditionFailed)
	}
}

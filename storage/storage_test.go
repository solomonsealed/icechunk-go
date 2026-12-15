package storage_test

import (
	"context"
	"errors"
	"testing"
	"time"

	"github.com/solomonsealed/icechunk-go/internal/storagetest"
	"github.com/solomonsealed/icechunk-go/storage"
)

func TestMemoryContract(t *testing.T) {
	storagetest.Run(t, storage.NewMemory(nil), storagetest.Options{})
}

func TestLocalContract(t *testing.T) {
	storagetest.Run(t, storage.NewLocal(t.TempDir()), storagetest.Options{NoETags: true})
}

// TestNewMemoryObjects: objects given to NewMemory are written when it is
// called, with a version and a modification time like any other.
func TestNewMemoryObjects(t *testing.T) {
	ctx := context.Background()
	before := time.Now().Add(-time.Hour)
	m := storage.NewMemory(map[string][]byte{"k": []byte("data")})
	_, v, err := m.GetVersion(ctx, "k")
	if err != nil {
		t.Fatal(err)
	}
	if data, err := m.Get(ctx, "k", &storage.GetOptions{IfMatch: v, IfUnmodifiedSince: time.Now()}); err != nil || string(data) != "data" {
		t.Errorf("conditional read = %q, %v", data, err)
	}
	if _, err := m.Get(ctx, "k", &storage.GetOptions{IfUnmodifiedSince: before}); !errors.Is(err, storage.ErrPreconditionFailed) {
		t.Errorf("read unmodified since before NewMemory: %v", err)
	}
	if mt, err := m.LastModified(ctx, "k"); err != nil || mt.Before(before) {
		t.Errorf("LastModified = %v, %v", mt, err)
	}
}

// Parts that make up storages with each combination of capabilities.
type (
	getter   struct{}
	writer   struct{}
	copier   struct{}
	modTimer struct{}
)

func (getter) Get(context.Context, string, *storage.GetOptions) ([]byte, error) { return nil, nil }
func (writer) GetVersion(context.Context, string) ([]byte, string, error)       { return nil, "", nil }
func (writer) Put(context.Context, string, []byte, *storage.PutOptions) (string, error) {
	return "", nil
}
func (writer) Delete(context.Context, string) error { return nil }
func (copier) Copy(context.Context, string, string, *storage.PutOptions) (string, error) {
	return "", nil
}
func (modTimer) LastModified(context.Context, string) (time.Time, error) { return time.Time{}, nil }

// TestWithPrefixCapabilities: a prefixed storage implements Writer, Copier
// and ModTimer exactly when the storage it wraps does.
func TestWithPrefixCapabilities(t *testing.T) {
	for _, inner := range []storage.Storage{
		struct{ getter }{},
		struct {
			getter
			writer
		}{},
		struct {
			getter
			copier
		}{},
		struct {
			getter
			modTimer
		}{},
		struct {
			getter
			writer
			copier
		}{},
		struct {
			getter
			writer
			modTimer
		}{},
		struct {
			getter
			copier
			modTimer
		}{},
		struct {
			getter
			writer
			copier
			modTimer
		}{},
	} {
		p := storage.WithPrefix(inner, "p")
		for _, c := range []struct {
			name string
			has  func(storage.Storage) bool
		}{
			{"Writer", func(s storage.Storage) bool { _, ok := s.(storage.Writer); return ok }},
			{"Copier", func(s storage.Storage) bool { _, ok := s.(storage.Copier); return ok }},
			{"ModTimer", func(s storage.Storage) bool { _, ok := s.(storage.ModTimer); return ok }},
		} {
			if got, want := c.has(p), c.has(inner); got != want {
				t.Errorf("%T: prefixed implements %s: %v, inner: %v", inner, c.name, got, want)
			}
		}
	}
}

package storage_test

import (
	"context"
	"errors"
	"math"
	"strings"
	"testing"
	"time"

	"github.com/solomonsealed/icechunk-go/storage"
	"github.com/solomonsealed/icechunk-go/storage/storagetest"
)

func TestMemoryContract(t *testing.T) {
	storagetest.Run(t, storage.NewMemory(nil), storagetest.Options{})
}

func TestLocalContract(t *testing.T) {
	storagetest.Run(t, storage.NewLocal(t.TempDir()), storagetest.Options{NoETags: true})
	storagetest.Run(t, storage.NewLocalDurable(t.TempDir()), storagetest.Options{NoETags: true})
}

// TestRangeBeyondObject: a range that the object does not hold is an error
// in the memory and local stores, also when its offset and length add up to
// more than an int64 holds. Such a sum wrapped to less than the object's
// size: the memory store sliced the object with it and panicked, and the
// local store read at the offset, or panicked making room for the length
// (#94, from the 23 December 2026 review).
func TestRangeBeyondObject(t *testing.T) {
	ctx := context.Background()
	for name, st := range map[string]storage.Writer{"memory": storage.NewMemory(nil), "local": storage.NewLocal(t.TempDir())} {
		if _, err := st.Put(ctx, "k", []byte("0123456789"), nil); err != nil {
			t.Fatal(err)
		}
		for _, c := range []struct {
			offset, length int64
			want           string
		}{{0, 10, "0123456789"}, {2, 3, "234"}, {9, 1, "9"}, {0, 0, ""}, {10, 0, ""}} {
			got, err := st.Get(ctx, "k", storage.RangeOf(c.offset, c.length))
			if err != nil || string(got) != c.want {
				t.Errorf("%s: %d bytes at %d: %q, %v: want %q", name, c.length, c.offset, got, err, c.want)
			}
		}
		for _, c := range []struct{ offset, length int64 }{
			{0, 11}, {5, 6}, {10, 1}, {11, 0}, {-1, 2}, {5, -1}, {0, math.MinInt64},
			{math.MaxInt64 - 9, 10}, // the review's: it ends at 2^63
			{10, math.MaxInt64 - 9}, {1, math.MaxInt64}, {math.MaxInt64, 1}, {math.MaxInt64, math.MaxInt64},
		} {
			got, err := st.Get(ctx, "k", storage.RangeOf(c.offset, c.length))
			if err == nil || !strings.Contains(err.Error(), "out of bounds for k (size 10)") || got != nil {
				t.Errorf("%s: %d bytes at %d: %q, %v: want an error for a range out of bounds", name, c.length, c.offset, got, err)
			}
		}
	}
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

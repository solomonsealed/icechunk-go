package storage_test

import (
	"context"
	"testing"

	"github.com/solomonsealed/icechunk-go/storage"
	"github.com/solomonsealed/icechunk-go/storage/storagetest"
)

// counted is memory storage that sends an object only if it has changed. Its
// versions count the writes of each object, so that different objects have the
// same.
type counted struct {
	*storage.Memory
	sent int
}

func (c *counted) get(ctx context.Context, key string, opts *storage.GetOptions, last storage.Object) (storage.Object, error) {
	if opts != nil {
		data, err := c.Memory.Get(ctx, key, opts)
		return storage.Object{Data: data}, err
	}
	data, version, err := c.Memory.GetVersion(ctx, key)
	if err == nil && version == last.Version {
		return storage.Object{}, storage.ErrNotModified
	}
	c.sent++
	return storage.Object{Data: data, Version: version}, err
}

func (c *counted) Get(ctx context.Context, key string, opts *storage.GetOptions) ([]byte, error) {
	obj, err := storage.ReadIfChanged(ctx, c, key, opts, c.get)
	return obj.Data, err
}

func (c *counted) GetVersion(ctx context.Context, key string) ([]byte, string, error) {
	obj, err := storage.ReadIfChanged(ctx, c, key, nil, c.get)
	return obj.Data, obj.Version, err
}

func TestReadIfChanged(t *testing.T) {
	ctx := storage.WithLastRead(context.Background(), &storage.LastRead{})
	a, b := &counted{Memory: storage.NewMemory(nil)}, &counted{Memory: storage.NewMemory(nil)}
	for name, st := range map[string]*counted{"a": a, "b": b} {
		for _, key := range []string{"x", "y"} {
			if v, err := st.Put(ctx, key, []byte(name+key), nil); err != nil || v != "1" {
				t.Fatalf("version %q, %v", v, err)
			}
		}
	}
	for i, c := range []struct {
		st   *counted
		key  string
		want string
		sent int // so many times by now
	}{
		{a, "x", "ax", 1},
		{a, "x", "ax", 1},
		{a, "y", "ay", 2}, // another object of the same version
		{a, "y", "ay", 2},
		{b, "y", "by", 1}, // and that of another storage
		{b, "y", "by", 1},
		{a, "y", "ay", 3},
	} {
		if data, err := c.st.Get(ctx, c.key, nil); err != nil || string(data) != c.want || c.st.sent != c.sent {
			t.Errorf("read %d: %q, %v, sent %d times, want %q, %d", i, data, err, c.st.sent, c.want, c.sent)
		}
	}
	// Without a LastRead, nothing is kept.
	for range 2 {
		if data, err := a.Get(context.Background(), "y", nil); err != nil || string(data) != "ay" {
			t.Errorf("read %q, %v", data, err)
		}
	}
	if a.sent != 5 {
		t.Errorf("two reads without a LastRead sent the object %d times", a.sent-3)
	}
	storagetest.Run(t, a, storagetest.Options{})
}

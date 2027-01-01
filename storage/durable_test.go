package storage_test

import (
	"context"
	"errors"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"sync"
	"syscall"
	"testing"

	icechunk "github.com/solomonsealed/icechunk-go"
	"github.com/solomonsealed/icechunk-go/storage"
)

// disk knows what a power cut leaves: the files that were flushed, by their
// bytes, and the names that each directory had when it was last flushed.
type disk struct {
	*storage.Local
	t     *testing.T
	root  string
	mu    sync.Mutex
	files map[string]bool
	names map[string][]string
	puts  int
}

func (d *disk) sync(f *os.File) error {
	d.mu.Lock()
	defer d.mu.Unlock()
	st, err := f.Stat()
	if err != nil {
		return err
	}
	if !st.IsDir() {
		if !strings.HasPrefix(filepath.Base(f.Name()), ".tmp-") {
			d.t.Errorf("%s had its name before it was on the disk", f.Name())
		}
		data, err := os.ReadFile(f.Name())
		d.files[string(data)] = true
		return err
	}
	entries, err := os.ReadDir(f.Name())
	d.names[f.Name()] = nil
	for _, e := range entries {
		d.names[f.Name()] = append(d.names[f.Name()], e.Name())
	}
	return err
}

// Put checks that the disk has the object, and every name that leads to it from
// the directory above the root.
func (d *disk) Put(ctx context.Context, key string, data []byte, opts *storage.PutOptions) (string, error) {
	version, err := d.Local.Put(ctx, key, data, opts)
	if err != nil {
		return "", err
	}
	d.mu.Lock()
	defer d.mu.Unlock()
	d.puts++
	if !d.files[string(data)] {
		d.t.Errorf("%s was put, and is not on the disk", key)
	}
	for p := filepath.Join(d.root, key); p != filepath.Dir(d.root); p = filepath.Dir(p) {
		if !slices.Contains(d.names[filepath.Dir(p)], filepath.Base(p)) {
			d.t.Errorf("%s was put, and the disk has no name %s", key, p)
		}
	}
	return version, nil
}

// A durable Put returns once the disk has the object, and only then: a commit
// writes the repo info file last, so that a power cut leaves nothing out that
// the file names (#181).
func TestLocalDurable(t *testing.T) {
	ctx, root := t.Context(), filepath.Join(t.TempDir(), "new", "repo")
	d := &disk{Local: storage.NewLocalDurable(root), t: t, root: root, files: map[string]bool{}, names: map[string][]string{}}
	defer storage.SetSyncFile(d.sync)()
	repo, err := icechunk.Create(ctx, d, nil)
	if err != nil {
		t.Fatal(err)
	}
	for _, path := range []string{"/a", "/b"} {
		_, err := repo.Transaction(ctx, "main", "chunks", func(s *icechunk.Session) error {
			err := s.CreateNode(ctx, path, []byte(`{"zarr_format":3,"node_type":"array","shape":[8],"data_type":"uint8",
				"chunk_grid":{"name":"regular","configuration":{"chunk_shape":[1]}},
				"chunk_key_encoding":{"name":"default","configuration":{"separator":"/"}},
				"fill_value":0,"codecs":[{"name":"bytes"}],"attributes":{}}`))
			errs := make([]error, 8)
			var chunks sync.WaitGroup
			for i := range errs {
				chunks.Go(func() {
					errs[i] = s.SetChunk(ctx, path, []uint32{uint32(i)}, []byte(strings.Repeat(path+string(rune('0'+i)), 200)))
				})
			}
			chunks.Wait()
			return errors.Join(append(errs, err)...)
		}, nil)
		if err != nil {
			t.Fatal(err)
		}
	}
	if d.puts != 3+2*(8+5) { // a commit writes a manifest, a log, a snapshot, a backup and repo
		t.Errorf("%d objects were put", d.puts)
	}
}

// If the disk refuses an object, Put fails and leaves nothing under its name.
// If it refuses a directory, the next Put flushes the name of that one again.
func TestLocalDurableFailure(t *testing.T) {
	ctx, root := t.Context(), t.TempDir()
	st := storage.NewLocalDurable(root)
	refuse := ""
	var flushed []string
	defer storage.SetSyncFile(func(f *os.File) error {
		name, _ := filepath.Rel(root, f.Name())
		if strings.HasPrefix(name, refuse) {
			return syscall.EIO
		}
		flushed = append(flushed, name)
		return nil
	})()
	refuse = ".tmp-"
	if _, err := st.Put(ctx, "a", []byte("a"), nil); !errors.Is(err, syscall.EIO) {
		t.Errorf("a file that the disk refuses: %v", err)
	}
	if keys, err := st.List(ctx, ""); err != nil || len(keys) != 0 {
		t.Errorf("a refused file leaves %q, %v", keys, err)
	}
	refuse = "."
	if _, err := st.Put(ctx, "dir/b", []byte("b"), nil); !errors.Is(err, syscall.EIO) {
		t.Errorf("a directory that the disk refuses: %v", err)
	}
	refuse, flushed = "none", nil
	if _, err := st.Put(ctx, "dir/b", []byte("b"), nil); err != nil {
		t.Fatal(err)
	}
	if len(flushed) != 3 || flushed[0] != "." || !strings.HasPrefix(flushed[1], filepath.Join("dir", ".tmp-")) || flushed[2] != "dir" {
		t.Errorf("the next Put flushes %q", flushed)
	}
}

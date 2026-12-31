//go:build unix

package storage_test

import (
	"context"
	"fmt"
	"io/fs"
	"os"
	"os/exec"
	"path/filepath"
	"strconv"
	"strings"
	"syscall"
	"testing"

	"github.com/solomonsealed/icechunk-go/storage"
)

// Use a child process so changing the process-wide umask cannot affect other tests.
func TestLocalUmask(t *testing.T) {
	const key = "ICECHUNK_TEST_UMASK"
	raw := os.Getenv(key)
	if raw == "" {
		for _, mask := range []string{"022", "002", "077"} {
			t.Run(mask, func(t *testing.T) {
				cmd := exec.Command(os.Args[0], "-test.run=^TestLocalUmask$")
				cmd.Env = append(os.Environ(), key+"="+mask)
				if out, err := cmd.CombinedOutput(); err != nil {
					t.Fatalf("%v\n%s", err, out)
				}
			})
		}
		return
	}
	mask, err := strconv.ParseUint(raw, 8, 9)
	if err != nil {
		t.Fatal(err)
	}
	root := filepath.Join(t.TempDir(), "store")
	syscall.Umask(int(mask))
	ctx := context.Background()
	store := storage.NewLocal(root)
	version, err := store.Put(ctx, "repo", []byte("first"), &storage.PutOptions{IfNotExists: true})
	if err != nil {
		t.Fatal(err)
	}
	if _, err := storage.NewLocal(root).Put(ctx, "repo", []byte("second"), &storage.PutOptions{IfMatch: version}); err != nil {
		t.Fatal(err)
	}
	if _, err := store.Put(ctx, "chunks/one", []byte("data"), nil); err != nil {
		t.Fatal(err)
	}
	err = filepath.WalkDir(root, func(path string, d fs.DirEntry, err error) error {
		if err != nil {
			return err
		}
		if strings.HasPrefix(d.Name(), ".tmp-") {
			return fmt.Errorf("temporary file left behind: %s", path)
		}
		info, err := d.Info()
		if err != nil {
			return err
		}
		want := fs.FileMode(0o666)
		if d.IsDir() {
			want = 0o777
		}
		want &^= fs.FileMode(mask)
		if got := info.Mode().Perm(); got != want {
			t.Errorf("%s: got %04o, want %04o", d.Name(), got, want)
		}
		return nil
	})
	if err != nil {
		t.Fatal(err)
	}
}

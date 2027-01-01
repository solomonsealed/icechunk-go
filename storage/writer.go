package storage

import (
	"context"
	"crypto/rand"
	"crypto/sha256"
	"encoding/hex"
	"errors"
	"fmt"
	"io/fs"
	"os"
	"path/filepath"
	"runtime"
	"strconv"
	"sync"
	"syscall"
	"time"
)

// PutOptions makes a write conditional, and sets the stored object's
// storage class and user metadata.
type PutOptions struct {
	// IfMatch, when non-empty, only writes if the object exists and its
	// current version equals IfMatch (an optimistic-concurrency update).
	IfMatch string
	// IfNotExists only writes if no object exists under the key.
	IfNotExists bool
	// StorageClass, when non-empty, is the storage class of the object,
	// passed to the store as is (S3's x-amz-storage-class, R2's
	// storageClass). Storages without storage classes ignore it.
	StorageClass string
	// Metadata is user metadata stored with the object (S3's x-amz-meta-*
	// headers, R2's custom metadata). Storages that keep no metadata
	// ignore it. When a conditional write's metadata holds a
	// WriteIDMetadataKey, storages that keep metadata recover from a lost
	// response as upstream does: if the write fails with a failed condition
	// or a transport error, they read the object back, and the write
	// succeeded if the object holds that write id.
	Metadata map[string]string
}

// WriteIDMetadataKey is the user metadata key of the unique id a
// conditional write stamps on the object, to recognise its own write when
// its response is lost (upstream's icechunkwriteid).
const WriteIDMetadataKey = "icechunkwriteid"

// Writer is implemented by storages that Icechunk can write to. Commits
// rely on GetVersion and conditional Put to update the repository's single
// mutable object (the repo info file) atomically.
type Writer interface {
	Storage
	// GetVersion reads a whole object together with an opaque version
	// token (an ETag or equivalent) usable as PutOptions.IfMatch.
	GetVersion(ctx context.Context, key string) (data []byte, version string, err error)
	// Put stores an object and returns its new version. A failed condition
	// returns an error wrapping ErrPreconditionFailed.
	Put(ctx context.Context, key string, data []byte, opts *PutOptions) (version string, err error)
	// Delete removes an object; deleting a missing object is not an error.
	Delete(ctx context.Context, key string) error
}

// Copier is implemented by storages that copy objects server side.
// Repositories back up their repo info file with it, as upstream does,
// and write the backup with Put otherwise.
type Copier interface {
	// Copy copies the object at src to dst, keeping its user metadata, and
	// returns the copy's version. opts may set the copy's StorageClass and,
	// with IfMatch, require src's version to be IfMatch (failing with an
	// error wrapping ErrPreconditionFailed otherwise); its other fields are
	// ignored.
	Copy(ctx context.Context, src, dst string, opts *PutOptions) (version string, err error)
}

// ModTimer is implemented by storages that can report when an object was
// last written, according to the store's own clock. Writers use it to
// refuse to commit when the local clock is far off (timestamps in the
// future would make other clients reject later updates).
type ModTimer interface {
	LastModified(ctx context.Context, key string) (time.Time, error)
}

// ---------------------------------------------------------------------------
// Memory

func (m *Memory) version(key string) string {
	return strconv.FormatUint(m.versions[key], 10)
}

// GetVersion implements Writer. Versions are per-key write counters.
func (m *Memory) GetVersion(ctx context.Context, key string) ([]byte, string, error) {
	m.mu.RLock()
	defer m.mu.RUnlock()
	data, ok := m.objects[key]
	if !ok {
		return nil, "", fmt.Errorf("%w: %s", ErrNotFound, key)
	}
	if err := checkSize(ctx, key, int64(len(data))); err != nil {
		return nil, "", err
	}
	return append([]byte(nil), data...), m.version(key), nil
}

// Put implements Writer.
func (m *Memory) Put(ctx context.Context, key string, data []byte, opts *PutOptions) (string, error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	_, exists := m.objects[key]
	if opts != nil {
		if opts.IfNotExists && exists {
			return "", fmt.Errorf("%w: %s already exists", ErrPreconditionFailed, key)
		}
		if opts.IfMatch != "" && (!exists || m.version(key) != opts.IfMatch) {
			return "", fmt.Errorf("%w: %s changed", ErrPreconditionFailed, key)
		}
	}
	if m.versions == nil {
		m.versions = map[string]uint64{}
	}
	m.versions[key]++
	m.objects[key] = append([]byte(nil), data...)
	if m.modTimes == nil {
		m.modTimes = map[string]time.Time{}
	}
	m.modTimes[key] = time.Now()
	return m.version(key), nil
}

// LastModified implements ModTimer.
func (m *Memory) LastModified(ctx context.Context, key string) (time.Time, error) {
	m.mu.RLock()
	defer m.mu.RUnlock()
	t, ok := m.modTimes[key]
	if !ok {
		return time.Time{}, fmt.Errorf("%w: %s", ErrNotFound, key)
	}
	return t, nil
}

// LastModified implements ModTimer with the file's modification time.
func (l *Local) LastModified(ctx context.Context, key string) (time.Time, error) {
	path, err := l.path(key)
	if err != nil {
		return time.Time{}, err
	}
	st, err := os.Stat(path)
	if err != nil {
		if errors.Is(err, fs.ErrNotExist) {
			return time.Time{}, fmt.Errorf("%w: %s", ErrNotFound, key)
		}
		return time.Time{}, err
	}
	return st.ModTime(), nil
}

// Delete implements Writer. The key's version counter is kept, so that an
// object written there again gets a new version.
func (m *Memory) Delete(ctx context.Context, key string) error {
	m.mu.Lock()
	defer m.mu.Unlock()
	delete(m.objects, key)
	delete(m.modTimes, key)
	return nil
}

// ---------------------------------------------------------------------------
// Local

// localLocks serializes conditional writes within this process; across
// processes, conditional writes take an exclusive lock file (see lockFile).
var localLocks sync.Map // root -> *sync.Mutex

func contentVersion(data []byte) string {
	sum := sha256.Sum256(data)
	return hex.EncodeToString(sum[:16])
}

// GetVersion implements Writer. The version is a hash of the content.
func (l *Local) GetVersion(ctx context.Context, key string) ([]byte, string, error) {
	data, err := l.Get(ctx, key, nil)
	if err != nil {
		return nil, "", err
	}
	return data, contentVersion(data), nil
}

// Put implements Writer. Objects are written to a temporary file and
// renamed into place, so readers never see partial objects. New files and
// directories get the modes that the umask leaves of 0666 and 0777, as
// icechunk-python's do: with umask 022 every user can read them, with 002
// the group can write to them too, and with 077 they are private. Conditional
// writes are atomic with respect to other writers using this package,
// including other processes on the same machine; as with upstream
// Icechunk's local storage, network filesystems are not supported for
// concurrent writers.
func (l *Local) Put(ctx context.Context, key string, data []byte, opts *PutOptions) (string, error) {
	path, err := l.path(key)
	if err != nil {
		return "", err
	}
	if err := l.mkdir(filepath.Dir(path)); err != nil {
		return "", err
	}
	conditional := opts != nil && (opts.IfMatch != "" || opts.IfNotExists)
	if conditional {
		mu, _ := localLocks.LoadOrStore(l.root, &sync.Mutex{})
		mu.(*sync.Mutex).Lock()
		defer mu.(*sync.Mutex).Unlock()
		unlock, err := lockFile(filepath.Join(l.root, ".icechunk-go.lock"))
		if err != nil {
			return "", err
		}
		defer unlock()
		current, err := os.ReadFile(path)
		exists := err == nil
		if err != nil && !errors.Is(err, fs.ErrNotExist) {
			return "", err
		}
		if opts.IfNotExists && exists {
			return "", fmt.Errorf("%w: %s already exists", ErrPreconditionFailed, key)
		}
		if opts.IfMatch != "" && (!exists || contentVersion(current) != opts.IfMatch) {
			return "", fmt.Errorf("%w: %s changed", ErrPreconditionFailed, key)
		}
	}
	tmp, err := createLocalTemp(filepath.Dir(path))
	if err != nil {
		return "", err
	}
	_, err = tmp.Write(data)
	if err == nil && l.durable {
		err = syncFile(tmp) // before the rename, or a power cut can leave the name without the data
	}
	if err != nil {
		tmp.Close()
		os.Remove(tmp.Name())
		return "", err
	}
	if err := tmp.Close(); err != nil {
		os.Remove(tmp.Name())
		return "", err
	}
	if err := os.Rename(tmp.Name(), path); err != nil {
		os.Remove(tmp.Name())
		return "", err
	}
	if l.durable {
		if err := syncDir(filepath.Dir(path)); err != nil {
			return "", err
		}
	}
	return contentVersion(data), nil
}

// mkdir makes dir and the directories above it. If l is durable, their names are
// on the disk when it returns, whichever call made them.
func (l *Local) mkdir(dir string) error {
	if !l.durable {
		return os.MkdirAll(dir, 0o777)
	}
	l.mu.Lock()
	defer l.mu.Unlock()
	for d := dir; d != filepath.Dir(d); d = filepath.Dir(d) {
		if _, err := os.Stat(d); !errors.Is(err, fs.ErrNotExist) {
			break
		}
		l.newDirs = append(l.newDirs, d)
	}
	if err := os.MkdirAll(dir, 0o777); err != nil {
		return err
	}
	for ; len(l.newDirs) > 0; l.newDirs = l.newDirs[1:] {
		if err := syncDir(filepath.Dir(l.newDirs[0])); err != nil {
			return err
		}
	}
	return nil
}

// syncDir writes the names in a directory to the disk, where the system can.
func syncDir(dir string) error {
	if runtime.GOOS == "windows" {
		return nil
	}
	f, err := os.Open(dir)
	if err != nil {
		return err
	}
	err = syncFile(f)
	if errors.Is(err, syscall.EINVAL) || errors.Is(err, errors.ErrUnsupported) {
		err = nil // as some network and FUSE file systems answer
	}
	return errors.Join(err, f.Close())
}

// syncFile writes an open file, or the names in an open directory, to the disk.
// Tests replace it.
var syncFile = (*os.File).Sync

// Delete implements Writer.
func (l *Local) Delete(ctx context.Context, key string) error {
	path, err := l.path(key)
	if err != nil {
		return err
	}
	if err := os.Remove(path); err != nil && !errors.Is(err, fs.ErrNotExist) {
		return err
	}
	return nil
}

// createLocalTemp uses the process umask at creation, unlike os.CreateTemp
// which fixes the mode at 0600. Keep the file beside its atomic rename target.
func createLocalTemp(dir string) (*os.File, error) {
	for range 100 {
		name := filepath.Join(dir, ".tmp-"+rand.Text())
		f, err := os.OpenFile(name, os.O_WRONLY|os.O_CREATE|os.O_EXCL, 0o666)
		if !errors.Is(err, fs.ErrExist) {
			return f, err
		}
	}
	return nil, fmt.Errorf("creating temporary object in %s: %w", dir, fs.ErrExist)
}

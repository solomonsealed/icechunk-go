package icechunk

import (
	"bytes"
	"context"
	"crypto/rand"
	"encoding/binary"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"runtime"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/klauspost/compress/zstd"

	"github.com/solomonsealed/icechunk-go/internal/fbs"
	"github.com/solomonsealed/icechunk-go/internal/format"
	"github.com/solomonsealed/icechunk-go/storage"
)

// readAll reads the repo info file, every snapshot in the history of main,
// and the manifest that holds the first chunk of /x.
func readAll(ctx context.Context, st storage.Storage, opts *Options) error {
	r, err := Open(ctx, st, opts)
	if err != nil {
		return err
	}
	for info, err := range r.Ancestry(ctx, AtBranch("main")) {
		if err != nil {
			return err
		}
		if _, err := r.ReadonlySession(ctx, AtSnapshot(info.ID)); err != nil {
			return err
		}
	}
	s, err := r.ReadonlySession(ctx, AtBranch("main"))
	if err != nil {
		return err
	}
	_, _, err = s.GetChunk(ctx, "/x", []uint32{0})
	return err
}

// With Options.MaxMetadataSize, a metadata file is read if it decompresses
// to no more than the limit and refused with ErrMetadataTooLarge otherwise.
// Without it, nothing is refused.
func TestMaxMetadataSize(t *testing.T) {
	ctx := context.Background()
	kinds := []struct {
		what   string
		prefix string
		kind   format.FileType
	}{
		{"repo info", repoInfoPath, format.FileTypeRepoInfo},
		{"snapshot", "snapshots/", format.FileTypeSnapshot},
		{"manifest", "manifests/", format.FileTypeManifest},
	}
	r, st, _ := flagRepo(t)
	s := flagSession(t, r)
	if err := s.SetChunk(ctx, "/x", []uint32{1}, make([]byte, 8)); err != nil {
		t.Fatal(err)
	}
	if _, err := s.Commit(ctx, "c2", nil); err != nil {
		t.Fatal(err)
	}
	// What the largest file of each kind decompresses to.
	size, largest := map[string]int64{}, int64(0)
	for _, k := range kinds {
		for _, key := range listFiles(t, st) {
			if !strings.HasPrefix(key, k.prefix) {
				continue
			}
			raw, err := st.Get(ctx, key, nil)
			if err != nil {
				t.Fatal(err)
			}
			_, buf, err := format.Decode(raw, k.kind, 0)
			if err != nil {
				t.Fatal(err)
			}
			size[k.what] = max(size[k.what], int64(len(buf)))
		}
		if size[k.what] == 0 {
			t.Fatalf("no %s among %v", k.what, listFiles(t, st))
		}
		largest = max(largest, size[k.what])
	}
	for _, limit := range []int64{0, -1, largest, largest + 1, 1 << 30} {
		if err := readAll(ctx, st, &Options{MaxMetadataSize: limit}); err != nil {
			t.Errorf("limit %d: %v", limit, err)
		}
	}
	// One byte under the size of a kind refuses a file of that kind, or a
	// larger one that is read before it.
	for _, k := range kinds {
		limit := size[k.what] - 1
		err := readAll(ctx, st, &Options{MaxMetadataSize: limit})
		if !errors.Is(err, ErrMetadataTooLarge) || errors.Is(err, ErrFormat) {
			t.Errorf("limit %d, under the %s: %v, want ErrMetadataTooLarge", limit, k.what, err)
			continue
		}
		refused := ""
		for _, other := range kinds {
			if strings.Contains(err.Error(), fmt.Sprintf("%s decompresses to more than %d bytes", other.what, limit)) {
				refused = other.what
			}
		}
		if refused == "" || size[refused] <= limit {
			t.Errorf("limit %d, under the %s: %v, which names no kind that large (sizes %v)", limit, k.what, err, size)
		}
	}
}

// A rebase reads the transaction logs of the commits it goes over, within
// the same limit.
func TestMaxMetadataSizeTransactionLog(t *testing.T) {
	ctx := context.Background()
	const limit = 64 << 10
	_, st, _ := flagRepo(t)
	r, err := Open(ctx, st, &Options{MaxMetadataSize: limit})
	if err != nil {
		t.Fatal(err)
	}
	commit := func(based *Session, path string) error {
		if err := based.CreateGroup(ctx, path, nil); err != nil {
			t.Fatal(err)
		}
		_, err := based.Commit(ctx, path, &CommitOptions{Rebase: true})
		return err
	}
	first, second := flagSession(t, r), flagSession(t, r)
	if err := commit(flagSession(t, r), "/a"); err != nil {
		t.Fatal(err)
	}
	if err := commit(first, "/first"); err != nil {
		t.Fatalf("rebase over a transaction log within the limit: %v", err)
	}
	// Every transaction log now decompresses to 1 MiB.
	frame := zeroFrames(t, 1<<20)["streamed"]
	replaced := 0
	for _, key := range listFiles(t, st) {
		if !strings.HasPrefix(key, "transactions/") {
			continue
		}
		raw, err := st.Get(ctx, key, nil)
		if err != nil {
			t.Fatal(err)
		}
		if _, err := st.Put(ctx, key, append(slices.Clone(raw[:format.HeaderLen]), frame...), nil); err != nil {
			t.Fatal(err)
		}
		replaced++
	}
	if replaced == 0 {
		t.Fatalf("no transaction log among %v", listFiles(t, st))
	}
	err = commit(second, "/second")
	if !errors.Is(err, ErrMetadataTooLarge) || !strings.Contains(err.Error(), fmt.Sprintf("transaction log decompresses to more than %d bytes", limit)) {
		t.Errorf("rebase over a transaction log of 1 MiB: %v, want ErrMetadataTooLarge", err)
	}
}

// zeroFrames returns two zstd frames of n zero bytes, one that declares its
// content size and one, written as a stream, that does not.
func zeroFrames(t *testing.T, n int) map[string][]byte {
	t.Helper()
	zeros := make([]byte, n)
	enc, err := zstd.NewWriter(nil)
	if err != nil {
		t.Fatal(err)
	}
	var stream bytes.Buffer
	w, err := zstd.NewWriter(&stream)
	if err != nil {
		t.Fatal(err)
	}
	w.Write(zeros[:n/2])
	w.Flush()
	w.Write(zeros[n/2:])
	if err := w.Close(); err != nil {
		t.Fatal(err)
	}
	frames := map[string][]byte{"declared": enc.EncodeAll(zeros, nil), "streamed": stream.Bytes()}
	for name, frame := range frames {
		var h zstd.Header
		if err := h.Decode(frame); err != nil || h.HasFCS != (name == "declared") || len(frame) > n/1000 {
			t.Fatalf("%s frame of %d bytes: header %+v, %v", name, len(frame), h, err)
		}
	}
	return frames
}

// A metadata file of a few kilobytes that decompresses to 64 MiB is refused
// under a limit of 1 MiB, and refusing it allocates a few times the limit
// at most, not what the file decompresses to.
func TestMaxMetadataSizeBoundsAllocation(t *testing.T) {
	ctx := context.Background()
	const limit = 1 << 20
	for name, frame := range zeroFrames(t, 64<<20) {
		for _, file := range []struct{ what, prefix string }{
			{"repo info", repoInfoPath},
			{"snapshot", "snapshots/"},
			{"manifest", "manifests/"},
		} {
			t.Run(name+"/"+file.what, func(t *testing.T) {
				_, st, _ := flagRepo(t)
				for _, key := range listFiles(t, st) {
					if !strings.HasPrefix(key, file.prefix) {
						continue
					}
					raw, err := st.Get(ctx, key, nil)
					if err != nil {
						t.Fatal(err)
					}
					crafted := append(slices.Clone(raw[:format.HeaderLen]), frame...)
					crafted[format.HeaderLen-1] = format.CompressionZstd
					if _, err := st.Put(ctx, key, crafted, nil); err != nil {
						t.Fatal(err)
					}
				}
				read := func() error {
					r, err := Open(ctx, st, &Options{MaxMetadataSize: limit})
					if err != nil {
						return err
					}
					s, err := r.ReadonlySession(ctx, AtBranch("main"))
					if err != nil {
						return err
					}
					_, _, err = s.GetChunk(ctx, "/x", []uint32{0})
					return err
				}
				read() // builds the shared decoder outside the measurement
				var before, after runtime.MemStats
				runtime.ReadMemStats(&before)
				err := read()
				runtime.ReadMemStats(&after)
				want := fmt.Sprintf("%s decompresses to more than %d bytes", file.what, limit)
				if !errors.Is(err, ErrMetadataTooLarge) || !strings.Contains(err.Error(), want) {
					t.Errorf("got %v, want ErrMetadataTooLarge: %s", err, want)
				}
				if allocated := after.TotalAlloc - before.TotalAlloc; allocated > 6*limit {
					t.Errorf("refusing a file of %d bytes allocated %d KiB with a limit of %d KiB", len(frame), allocated>>10, limit>>10)
				}
			})
		}
	}
}

// Every fixture repository reads the same with a limit that its files fit
// in as with none. Upstream's are from writers that declared no content
// size in their frames; the generated ones declare it.
func TestMaxMetadataSizeReadsFixtures(t *testing.T) {
	ctx := context.Background()
	var dirs []string
	for _, pattern := range []string{"testdata/upstream/*", "testdata/generated/*"} {
		matches, err := filepath.Glob(pattern)
		if err != nil {
			t.Fatal(err)
		}
		for _, dir := range matches {
			if _, err := os.Stat(filepath.Join(dir, "refs")); err == nil {
				dirs = append(dirs, dir) // spec v1
			} else if _, err := os.Stat(filepath.Join(dir, "repo")); err == nil {
				dirs = append(dirs, dir)
			}
		}
	}
	if len(dirs) < 10 {
		t.Fatalf("found only %v", dirs)
	}
	// digest lists everything read from the metadata files of a repository.
	digest := func(dir string, opts *Options) string {
		var b strings.Builder
		r, err := Open(ctx, storage.NewLocal(dir), opts)
		if err != nil {
			return "open: " + err.Error()
		}
		branches, err := r.ListBranches(ctx)
		fmt.Fprintln(&b, "branches", branches, err)
		tags, err := r.ListTags(ctx)
		fmt.Fprintln(&b, "tags", tags, err)
		var versions []Version
		for _, name := range branches {
			versions = append(versions, AtBranch(name))
		}
		for _, name := range tags {
			versions = append(versions, AtTag(name))
		}
		for _, v := range versions {
			for info, err := range r.Ancestry(ctx, v) {
				fmt.Fprintln(&b, "ancestor", info.ID, err)
				if err != nil {
					break
				}
				s, err := r.ReadonlySession(ctx, AtSnapshot(info.ID))
				if err != nil {
					fmt.Fprintln(&b, "session", err)
					continue
				}
				nodes, err := s.Nodes()
				fmt.Fprintln(&b, "nodes", len(nodes), err)
				for _, n := range nodes {
					refs := 0
					for entry, err := range s.ChunkRefs(ctx, n.Path) {
						if err != nil {
							fmt.Fprintln(&b, "refs", n.Path, err)
							break
						}
						refs++
						fmt.Fprintln(&b, entry.Coords, entry.Ref.Location, entry.Ref.Offset, entry.Ref.Length, len(entry.Ref.Inline))
					}
					fmt.Fprintln(&b, "node", n.Path, refs)
				}
			}
		}
		for update, err := range r.OpsLog(ctx) {
			fmt.Fprintln(&b, "update", update.Kind, err)
			if err != nil {
				break
			}
		}
		return b.String()
	}
	for _, dir := range dirs {
		without := digest(dir, nil)
		with := digest(dir, &Options{MaxMetadataSize: 1 << 30})
		if with != without {
			t.Errorf("%s: reads differ with a limit of 1 GiB", dir)
		}
		if strings.Contains(with, ErrMetadataTooLarge.Error()) || len(with) < 200 {
			t.Errorf("%s: read %d bytes of digest: %.300s", dir, len(with), with)
		}
	}
}

// As upstream, whose buffer for a decompressed virtual chunk location is
// 1024 bytes: a manifest's compressed location of that length is read and
// a longer one is refused.
func TestCompressedLocationLength(t *testing.T) {
	dict := []byte("s3://bucket/prefix/of/the/virtual/files/part-000.nc")
	enc, err := zstd.NewWriter(nil, zstd.WithEncoderDictRaw(0, dict))
	if err != nil {
		t.Fatal(err)
	}
	m := &Manifest{}
	m.dictOnce.Do(func() { m.dict, m.dictErr = format.NewDictDecoder(dict) })
	for _, n := range []int{64, 1024, 1025, 4096} {
		location := "s3://bucket/prefix/" + strings.Repeat("x", n-len("s3://bucket/prefix/"))
		got, err := m.decompressLocation(enc.EncodeAll([]byte(location), nil))
		if n <= 1024 && (err != nil || got != location) {
			t.Errorf("%d bytes: %d bytes, %v", n, len(got), err)
		}
		if n > 1024 && (!errors.Is(err, ErrFormat) || !strings.Contains(err.Error(), "decompressing virtual chunk location: it is longer than 1024 bytes")) {
			t.Errorf("%d bytes: %d bytes, %v: want a format error", n, len(got), err)
		}
	}
}

// swapStore serves other bytes in place of the repo info file: plain to Get
// and versioned to GetVersion, each when set.
type swapStore struct {
	*storage.Memory
	plain, versioned []byte
	beforeGetVersion func() // once
	afterGetVersion  func()
}

func (s *swapStore) Get(ctx context.Context, key string, opts *storage.GetOptions) ([]byte, error) {
	if key == repoInfoPath && s.plain != nil {
		return s.plain, nil
	}
	return s.Memory.Get(ctx, key, opts)
}

func (s *swapStore) GetVersion(ctx context.Context, key string) ([]byte, string, error) {
	if before := s.beforeGetVersion; before != nil {
		s.beforeGetVersion = nil
		before()
	}
	data, version, err := s.Memory.GetVersion(ctx, key)
	if key == repoInfoPath && s.versioned != nil {
		data = s.versioned
	}
	if s.afterGetVersion != nil {
		s.afterGetVersion()
	}
	return data, version, err
}

// The repo info file is read in several places besides Open: when it is
// updated, when a commit rebases, and for the ops log, which reads the
// older ones. The limit holds in each.
func TestMaxMetadataSizeRepoInfo(t *testing.T) {
	ctx := context.Background()
	const limit = 64 << 10
	want := fmt.Sprintf("repo info decompresses to more than %d bytes", limit)
	tooLarge := func(t *testing.T, what string, err error) {
		t.Helper()
		if !errors.Is(err, ErrMetadataTooLarge) || !strings.Contains(err.Error(), want) {
			t.Errorf("%s: %v, want ErrMetadataTooLarge: %s", what, err, want)
		}
	}
	// A repository opened with the limit, and a repo info file of 1 MiB.
	open := func(t *testing.T) (*Repository, *swapStore, []byte, SnapshotID) {
		t.Helper()
		_, mem, c1 := flagRepo(t)
		st := &swapStore{Memory: mem}
		r, err := Open(ctx, st, &Options{MaxMetadataSize: limit})
		if err != nil {
			t.Fatal(err)
		}
		raw, err := mem.Get(ctx, repoInfoPath, nil)
		if err != nil {
			t.Fatal(err)
		}
		large := append(slices.Clone(raw[:format.HeaderLen]), zeroFrames(t, 1<<20)["streamed"]...)
		large[format.HeaderLen-1] = format.CompressionZstd
		return r, st, large, c1
	}

	t.Run("update", func(t *testing.T) {
		r, st, large, c1 := open(t)
		if err := r.CreateBranch(ctx, "within", c1); err != nil {
			t.Fatal(err)
		}
		s := flagSession(t, r)
		if err := s.CreateGroup(ctx, "/new", nil); err != nil {
			t.Fatal(err)
		}
		st.versioned = large
		tooLarge(t, "creating a branch", r.CreateBranch(ctx, "refused", c1))
		_, err := s.Commit(ctx, "refused", nil)
		tooLarge(t, "committing", err)
		st.versioned = nil
		if tip, err := r.LookupBranch(ctx, "main"); err != nil || tip != c1 {
			t.Errorf("main is at %v after the refusal (%v)", tip, err)
		}
		if _, err := r.LookupBranch(ctx, "refused"); !errors.Is(err, ErrRefNotFound) {
			t.Errorf("the refused branch: %v", err)
		}
	})

	// The handle knows the file that it has written, and reads it as any other.
	t.Run("own write", func(t *testing.T) {
		r, _, _, c1 := open(t)
		if err := r.CreateBranch(ctx, strings.Repeat("x", limit), c1); err != nil {
			t.Fatal(err)
		}
		_, err := r.LookupBranch(ctx, "main")
		tooLarge(t, "a lookup after writing a larger file", err)
	})

	t.Run("rebase", func(t *testing.T) {
		r, st, large, _ := open(t)
		behind := flagSession(t, r)
		ahead := flagSession(t, r)
		for path, s := range map[string]*Session{"/ahead": ahead, "/behind": behind} {
			if err := s.CreateGroup(ctx, path, nil); err != nil {
				t.Fatal(err)
			}
		}
		// The other commit lands while this one uploads. The file is large from
		// when the update finds main moved: the rebase reads it next.
		st.beforeGetVersion = func() {
			if _, err := ahead.Commit(ctx, "ahead", nil); err != nil {
				t.Error(err)
			}
		}
		st.afterGetVersion = func() { st.plain = large }
		_, err := behind.Commit(ctx, "behind", &CommitOptions{Rebase: true})
		tooLarge(t, "rebasing", err)
		if st.plain == nil {
			t.Error("the commit did not reach the repo info update")
		}
	})

	t.Run("ops log", func(t *testing.T) {
		// A repository whose ops log continues in older repo info files.
		fixture := storage.NewLocal("testdata/generated/features-v2")
		keys, err := fixture.List(ctx, "")
		if err != nil {
			t.Fatal(err)
		}
		mem := storage.NewMemory(nil)
		for _, key := range keys {
			data, err := fixture.Get(ctx, key, nil)
			if err != nil {
				t.Fatal(err)
			}
			if _, err := mem.Put(ctx, key, data, nil); err != nil {
				t.Fatal(err)
			}
		}
		r, err := Open(ctx, mem, &Options{MaxMetadataSize: limit})
		if err != nil {
			t.Fatal(err)
		}
		updates := 0
		for _, err := range r.OpsLog(ctx) {
			if err != nil {
				t.Fatal(err)
			}
			updates++
		}
		raw, err := mem.Get(ctx, repoInfoPath, nil)
		if err != nil {
			t.Fatal(err)
		}
		large := append(slices.Clone(raw[:format.HeaderLen]), zeroFrames(t, 1<<20)["streamed"]...)
		large[format.HeaderLen-1] = format.CompressionZstd
		older := 0
		for _, key := range keys {
			if strings.HasPrefix(key, overwrittenPrefix) {
				if _, err := mem.Put(ctx, key, large, nil); err != nil {
					t.Fatal(err)
				}
				older++
			}
		}
		if older == 0 {
			t.Fatalf("no older repo info file among %v", keys)
		}
		var last error
		read := 0
		for _, err := range r.OpsLog(ctx) {
			if last = err; err != nil {
				break
			}
			read++
		}
		tooLarge(t, "reading the ops log", last)
		if last != nil && !strings.Contains(last.Error(), "parsing older repo info") {
			t.Errorf("reading the ops log: %v", last)
		}
		if read == 0 || read >= updates {
			t.Errorf("%d of %d updates read before the older file", read, updates)
		}
	})
}

// A file whose content is as large as the limit is read, also if zstd has made
// it larger.
func TestMaxMetadataSizeLeavesRoom(t *testing.T) {
	ctx := context.Background()
	st := storage.NewMemory(nil)
	for _, n := range []int{1, 1000, 100_000, 3 << 20} {
		content := make([]byte, n)
		rand.Read(content)
		file, err := format.Encode(format.FileTypeSnapshot, 2, content)
		if err != nil || len(file) <= n {
			t.Fatalf("%d bytes in a file of %d, %v", n, len(file), err)
		}
		if _, err := st.Put(ctx, "file", file, nil); err != nil {
			t.Fatal(err)
		}
		r := &Repository{storage: st, opts: Options{MaxMetadataSize: int64(n)}}
		if got, err := r.getMetadata(ctx, "file"); err != nil || !bytes.Equal(got, file) {
			t.Errorf("a file of %d bytes with a limit of %d: %v", len(file), n, err)
		}
	}
}

// A file that is larger than one within the limit can be is not even read, for
// any use of any kind of file (#123).
func TestMaxMetadataSizeOfStoredFiles(t *testing.T) {
	ctx := context.Background()
	opts := &Options{MaxMetadataSize: 64 << 10}
	// enlarge replaces a file with one of 1 MiB.
	enlarge := func(t *testing.T, st storage.Writer, key string) {
		t.Helper()
		if _, err := st.Put(ctx, key, make([]byte, 1<<20), nil); err != nil {
			t.Fatal(err)
		}
	}
	open := func(t *testing.T, st storage.Storage) *Repository {
		t.Helper()
		r, err := Open(ctx, st, opts)
		if err != nil {
			t.Fatal(err)
		}
		return r
	}
	fixture := func(t *testing.T, name string) *storage.Local {
		t.Helper()
		dir := t.TempDir()
		if err := os.CopyFS(dir, os.DirFS("testdata/"+name)); err != nil {
			t.Fatal(err)
		}
		return storage.NewLocal(dir)
	}
	for name, read := range map[string]func(t *testing.T) error{
		"repo info file, opening": func(t *testing.T) error {
			_, st, _ := flagRepo(t)
			enlarge(t, st, repoInfoPath)
			_, err := Open(ctx, st, opts)
			return err
		},
		"repo info file, looking up a branch": func(t *testing.T) error {
			_, st, _ := flagRepo(t)
			r := open(t, st)
			enlarge(t, st, repoInfoPath)
			_, err := r.LookupBranch(ctx, "main")
			return err
		},
		"repo info file, creating a branch": func(t *testing.T) error {
			_, st, c1 := flagRepo(t)
			r := open(t, st)
			enlarge(t, st, repoInfoPath)
			return r.CreateBranch(ctx, "b", c1)
		},
		"repo info file, diff": func(t *testing.T) error {
			_, st, c1 := flagRepo(t)
			r := open(t, st)
			enlarge(t, st, repoInfoPath)
			_, err := r.Diff(ctx, AtSnapshot(InitialSnapshotID), AtSnapshot(c1))
			return err
		},
		"repo info file, rebase": func(t *testing.T) error {
			_, st, c1 := flagRepo(t)
			s := flagSession(t, open(t, st))
			enlarge(t, st, repoInfoPath)
			return s.checkRebase(ctx, InitialSnapshotID, c1)
		},
		"older repo info file": func(t *testing.T) error {
			st := fixture(t, "generated/features-v2")
			r := open(t, st)
			keys, err := st.List(ctx, overwrittenPrefix)
			if err != nil || len(keys) == 0 {
				t.Fatalf("older files: %q, %v", keys, err)
			}
			for _, key := range keys {
				enlarge(t, st, key)
			}
			for _, err := range r.OpsLog(ctx) {
				if err != nil {
					return err
				}
			}
			return nil
		},
		"snapshot": func(t *testing.T) error {
			_, st, c1 := flagRepo(t)
			r := open(t, st)
			enlarge(t, st, snapshotsPrefix+c1.String())
			_, err := r.ReadonlySession(ctx, AtBranch("main"))
			return err
		},
		"manifest": func(t *testing.T) error {
			_, st, _ := flagRepo(t)
			s := flagSession(t, open(t, st))
			keys, err := st.List(ctx, manifestsPrefix)
			if err != nil || len(keys) != 1 {
				t.Fatalf("manifests: %q, %v", keys, err)
			}
			enlarge(t, st, keys[0])
			_, _, err = s.GetChunk(ctx, "/x", []uint32{0})
			return err
		},
		"transaction log, diff": func(t *testing.T) error {
			_, st, c1 := flagRepo(t)
			enlarge(t, st, "transactions/"+c1.String())
			_, err := open(t, st).Diff(ctx, AtSnapshot(InitialSnapshotID), AtSnapshot(c1))
			return err
		},
		"transaction log, rebase": func(t *testing.T) error {
			_, st, c1 := flagRepo(t)
			s := flagSession(t, open(t, st))
			enlarge(t, st, "transactions/"+c1.String())
			return s.checkRebase(ctx, InitialSnapshotID, c1)
		},
		"spec v1 branch, opening": func(t *testing.T) error {
			st := fixture(t, "upstream/test-repo-v1")
			enlarge(t, st, v1BranchKey("main"))
			_, err := Open(ctx, st, opts)
			return err
		},
		"spec v1 tag": func(t *testing.T) error {
			st := fixture(t, "upstream/test-repo-v1")
			enlarge(t, st, v1TagKey("it works!"))
			_, err := open(t, st).LookupTag(ctx, "it works!")
			return err
		},
		"spec v1 deleted tag": func(t *testing.T) error {
			st := fixture(t, "upstream/test-repo-v1")
			enlarge(t, st, v1TagKey("it works!")+".deleted")
			_, err := open(t, st).LookupTag(ctx, "it works!")
			return err
		},
	} {
		// The storage refuses the file: 1/128 and 1 KiB more than the limit
		// are left for what zstd cannot compress, and for the header.
		if err := read(t); !errors.Is(err, ErrMetadataTooLarge) || !strings.Contains(err.Error(), "has 1048576 bytes, the limit is 67072") {
			t.Errorf("%s: %v, want ErrMetadataTooLarge", name, err)
		}
	}
}

// sharedFlexVectors is internal/format's sharedVectors: a FlexBuffer of
// `levels` vectors of n elements, each element an offset to the one vector
// below it, so that it decodes to n^levels values.
func sharedFlexVectors(n, levels int) []byte {
	var buf []byte
	u32 := func(v int) { buf = binary.LittleEndian.AppendUint32(buf, uint32(v)) }
	const typeVector = 10
	child := -1
	for range levels {
		u32(n)
		data := len(buf)
		for range n {
			if child < 0 {
				u32(0) // a null
			} else {
				u32(len(buf) - child)
			}
		}
		typ := byte(typeVector<<2 | 2)
		if child < 0 {
			typ = 0 // null
		}
		for range n {
			buf = append(buf, typ)
		}
		for len(buf)%4 != 0 {
			buf = append(buf, 0)
		}
		child = data
	}
	u32(len(buf) - child)
	return append(buf, typeVector<<2|2, 4)
}

// A repo info file of a few hundred bytes whose config, or one of whose
// metadata values, is a FlexBuffer of 20-element vectors five or seven
// levels deep, each element pointing at the vector below, is refused when
// the repository is opened. Decoded, five levels would hold 3,200,000
// values and seven 1,280,000,000, whatever Options.MaxMetadataSize allows
// (#83, from the 17 December 2026 audit).
func TestOpenRefusesSharedFlexBufferVectors(t *testing.T) {
	ctx := context.Background()
	now := uint64(time.Now().UnixMicro())
	for _, where := range []string{"config", "metadata"} {
		for _, levels := range []int{5, 7} {
			doc := &repoDoc{
				specVersion: writeSpecVersion,
				tags:        map[string]SnapshotID{},
				branches:    map[string]SnapshotID{"main": InitialSnapshotID},
				snapshots:   []docSnapshot{{id: InitialSnapshotID, flushedAt: now, message: "Repository initialized"}},
				status:      docStatus{availability: fbs.RepoAvailabilityOnline, setAt: now},
				updates:     []docUpdate{{typ: fbs.UpdateTypeRepoInitializedUpdate, updatedAt: now}},
			}
			if where == "config" {
				doc.config, doc.hasConfig = sharedFlexVectors(20, levels), true
			} else {
				doc.metadata = []rawMetadataItem{{name: "shared", value: sharedFlexVectors(20, levels)}}
			}
			repoFile, err := doc.encode()
			if err != nil {
				t.Fatal(err)
			}
			for _, limit := range []int64{0, 64 << 10} {
				st := storage.NewMemory(map[string][]byte{repoInfoPath: repoFile})
				var before, after runtime.MemStats
				runtime.ReadMemStats(&before)
				_, err := Open(ctx, st, &Options{MaxMetadataSize: limit})
				runtime.ReadMemStats(&after)
				allocated := after.TotalAlloc - before.TotalAlloc
				// Fatal: opening seven levels without the check would
				// allocate tens of gigabytes.
				if !errors.Is(err, ErrFormat) || !strings.Contains(err.Error(), "decodes to more than it holds") {
					t.Fatalf("%s of %d levels in a repo info file of %d bytes, limit %d: Open: %v, want ErrFormat",
						where, levels, len(repoFile), limit, err)
				}
				// Measured: under 100 KiB.
				if allocated > 1<<20 {
					t.Errorf("%s of %d levels in a repo info file of %d bytes, limit %d: Open allocated %d KiB",
						where, levels, len(repoFile), limit, allocated>>10)
				}
			}
		}
	}
}

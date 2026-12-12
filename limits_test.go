package icechunk

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"runtime"
	"slices"
	"strings"
	"testing"

	"github.com/klauspost/compress/zstd"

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
	afterGetVersion  func()
}

func (s *swapStore) Get(ctx context.Context, key string, opts *storage.GetOptions) ([]byte, error) {
	if key == repoInfoPath && s.plain != nil {
		return s.plain, nil
	}
	return s.Memory.Get(ctx, key, opts)
}

func (s *swapStore) GetVersion(ctx context.Context, key string) ([]byte, string, error) {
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

	t.Run("rebase", func(t *testing.T) {
		r, st, large, _ := open(t)
		behind := flagSession(t, r)
		ahead := flagSession(t, r)
		for path, s := range map[string]*Session{"/ahead": ahead, "/behind": behind} {
			if err := s.CreateGroup(ctx, path, nil); err != nil {
				t.Fatal(err)
			}
		}
		if _, err := ahead.Commit(ctx, "ahead", nil); err != nil {
			t.Fatal(err)
		}
		// Large from when the update finds main moved: the rebase reads it next.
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

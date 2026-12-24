package icechunk

import (
	"bytes"
	"context"
	"encoding/binary"
	"errors"
	"runtime"
	"slices"
	"strings"
	"testing"
	"time"

	flatbuffers "github.com/google/flatbuffers/go"

	"github.com/solomonsealed/icechunk-go/internal/fbs"
	"github.com/solomonsealed/icechunk-go/internal/format"
)

// As upstream since 2.4.0: an ancestry visits each snapshot at most once,
// so snapshot parents that form a cycle (in a malformed repo info file) end
// it with an error, and a rebase over them is a conflict; neither loops.
func TestSnapshotParentCycles(t *testing.T) {
	ctx := context.Background()
	r, st, c1 := flagRepo(t)
	based := flagSession(t, r) // on c1
	if err := based.CreateGroup(ctx, "/based", nil); err != nil {
		t.Fatal(err)
	}
	var tip SnapshotID
	for _, name := range []string{"/c2", "/c3"} {
		s := flagSession(t, r)
		if err := s.CreateGroup(ctx, name, nil); err != nil {
			t.Fatal(err)
		}
		id, err := s.Commit(ctx, name, nil)
		if err != nil {
			t.Fatal(err)
		}
		tip = id
	}
	// c3 → c2 → c3: the cycle leaves out c1 and the initial snapshot.
	rewriteRepo(t, st, func(doc *repoDoc) {
		i, _ := doc.snapshotIndex(tip)
		c2, _ := doc.snapshotIndex(*doc.snapshots[i].parent)
		doc.snapshots[c2].parent = &tip
	})
	r.Refresh()
	var seen []SnapshotID
	var last error
	for si, err := range r.Ancestry(ctx, AtBranch("main")) {
		if last = err; err != nil {
			break
		}
		if seen = append(seen, si.ID); len(seen) > 10 {
			t.Fatal("the ancestry of a parent cycle does not end")
		}
	}
	if !errors.Is(last, ErrFormat) || len(seen) != 4 {
		t.Errorf("ancestry over a cycle: %d snapshots, then %v; want 4 (one step per snapshot) and ErrFormat", len(seen), last)
	}
	// The history that is intact still reads.
	n := 0
	for _, err := range r.Ancestry(ctx, AtSnapshot(c1)) {
		if err != nil {
			t.Errorf("ancestry of c1: %v", err)
		}
		n++
	}
	if n != 2 {
		t.Errorf("ancestry of c1 has %d snapshots, want 2", n)
	}
	done := make(chan error, 1)
	go func() {
		_, err := based.Commit(ctx, "rebased over a cycle", &CommitOptions{Rebase: true})
		done <- err
	}()
	select {
	case err := <-done:
		if !errors.Is(err, ErrConflict) {
			t.Errorf("rebase over a cycle: %v, want ErrConflict", err)
		}
	case <-time.After(10 * time.Second):
		t.Fatal("the rebase over a parent cycle does not end")
	}
}

// As upstream since 2.4.0: an ops log entry for a status change that lacks
// the status (the schema does not require it) is malformed. The repository
// still opens and reads; nothing rewrites its repo info file.
func TestStatusChangeWithoutStatus(t *testing.T) {
	ctx := context.Background()
	r, st, c1 := flagRepo(t)
	if err := r.updateRepo(ctx, func(doc *repoDoc, backup string, now time.Time) error {
		doc.pushUpdate(docUpdate{typ: fbs.UpdateTypeRepoStatusChangedUpdate, status: doc.status,
			updatedAt: doc.nextUpdateTime(now)}, backup, doc.updatesLimit())
		return nil
	}); err != nil {
		t.Fatal(err)
	}
	raw, err := st.Get(ctx, repoInfoPath, nil)
	if err != nil {
		t.Fatal(err)
	}
	h, buf, err := format.Decode(raw, format.FileTypeRepoInfo, 0)
	if err != nil {
		t.Fatal(err)
	}
	// Give the newest entry's payload a vtable without fields, so that it
	// has no status. The vtable is a new one at the end of the buffer: the
	// payload's own may be shared with other tables of the same layout
	// (a ref to the snapshot at index 0 is one).
	var up fbs.Update
	var payload flatbuffers.Table
	root := fbs.GetRootAsRepo(buf, 0)
	if !root.LatestUpdates(&up, 0) || up.UpdateTypeType() != fbs.UpdateTypeRepoStatusChangedUpdate || !up.UpdateType(&payload) {
		t.Fatal("the newest ops log entry is not the status change")
	}
	buf = slices.Clone(buf)
	for len(buf)%4 != 0 {
		buf = append(buf, 0)
	}
	vtable := len(buf)
	buf = binary.LittleEndian.AppendUint16(buf, 4) // the vtable's size: no field slots
	buf = binary.LittleEndian.AppendUint16(buf, 8) // the table's size
	binary.LittleEndian.PutUint32(buf[payload.Pos:], uint32(int32(payload.Pos)-int32(vtable)))
	malformed, err := format.Encode(format.FileTypeRepoInfo, h.SpecVersion, buf)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := parseRepoDoc(malformed, 0); !errors.Is(err, ErrFormat) || !strings.Contains(err.Error(), "status change without a status") {
		t.Fatalf("strict parse of the malformed file: %v", err)
	}
	if _, err := st.Put(ctx, repoInfoPath, malformed, nil); err != nil {
		t.Fatal(err)
	}
	before := listFiles(t, st)

	opened, err := Open(ctx, st, nil)
	if err != nil {
		t.Fatalf("open: %v", err)
	}
	if tip, err := opened.LookupBranch(ctx, "main"); err != nil || tip != c1 {
		t.Errorf("main is at %v (%v), want %v", tip, err, c1)
	}
	if err := opened.CreateBranch(ctx, "b", c1); !errors.Is(err, ErrFormat) {
		t.Errorf("create branch: %v, want ErrFormat", err)
	}
	s, err := opened.WritableSession(ctx, "main")
	if err != nil {
		t.Fatalf("session: %v", err)
	}
	if err := s.CreateGroup(ctx, "/new", nil); err != nil {
		t.Fatal(err)
	}
	if _, err := s.Commit(ctx, "refused", nil); !errors.Is(err, ErrFormat) {
		t.Errorf("commit: %v, want ErrFormat", err)
	}
	after := listFiles(t, st)
	if tip, err := opened.LookupBranch(ctx, "main"); err != nil || tip != c1 {
		t.Errorf("main is at %v after the refusals (%v)", tip, err)
	}
	// The commit's own files are uploaded before the repo info update refuses.
	if slices.ContainsFunc(after, func(f string) bool {
		return !slices.Contains(before, f) && (f == repoInfoPath || strings.HasPrefix(f, overwrittenPrefix))
	}) {
		t.Errorf("the repo info file was rewritten or backed up: %v, then %v", before, after)
	}
}

// A repository that is open while its stored config is replaced by a
// FlexBuffer whose string claims 2^63-1 bytes decodes that config on its
// next ref update, for the ops log's limit, and on its next config change.
// The decoder panicked on it there, where nothing recovers a panic. It
// refuses the config instead: the limit is then the default, as for any
// config that does not decode, and the config change fails (#92, from the
// 23 December 2026 review).
func TestConfigWithOversizedStringAfterOpen(t *testing.T) {
	ctx := context.Background()
	r, st, c1 := flagRepo(t)
	// internal/format's longText: a vector of two offsets to one blob, which
	// use up the decoder's budget, and a string.
	config := []byte{
		0xFF, 0xFF, 0xFF, 0xFF, 0xFF, 0xFF, 0xFF, 0x7F, // 0-7: the string's length; its bytes start at 8
		5, 'a', 'a', 'a', 'a', 'a', // 8: the blob's length; 9-13: the blob
		3, 6, 7, 9, // 14: the vector's length; 15-17: offsets back to the blob, the blob and the string
		25 << 2, 25 << 2, 5<<2 | 3, // 18-20: the elements' types: two blobs and a string whose length has width 8
		6, 10 << 2, 1, // 21-23: the root: an offset back to the vector, its type and its width
	}
	rewriteRepo(t, st, func(doc *repoDoc) { doc.config, doc.hasConfig = config, true })

	if err := r.SetManifestSplitting(ctx, nil); !errors.Is(err, ErrFormat) || !strings.Contains(err.Error(), "decoding repo config") {
		t.Errorf("set manifest splitting: %v, want ErrFormat from decoding the config", err)
	}
	if err := r.CreateTag(ctx, "tagged", c1); err != nil {
		t.Fatalf("create tag: %v", err)
	}
	raw, err := st.Get(ctx, repoInfoPath, nil)
	if err != nil {
		t.Fatal(err)
	}
	doc, err := parseRepoDoc(raw, 0)
	if err != nil {
		t.Fatal(err)
	}
	if doc.tags["tagged"] != c1 || !bytes.Equal(doc.config, config) {
		t.Errorf("after the tag: tags %v, config %x", doc.tags, doc.config)
	}
	// A new Open decodes the config, and fails on the string's length.
	if _, err := Open(ctx, st, nil); !errors.Is(err, ErrFormat) || !strings.Contains(err.Error(), "flexbuffer length out of bounds") {
		t.Errorf("open: %v, want ErrFormat for the string's length", err)
	}
}

// zstdPanicFrame is the proof of concept of GHSA-fpmh-frq8-7rj8: a frame of
// two blocks whose second Huffman weight table klauspost/compress read out
// of bounds, and so panicked, before v1.20.2.
func zstdPanicFrame() []byte {
	return slices.Concat(
		[]byte{0x28, 0xb5, 0x2f, 0xfd, 0x00, 0x38, 0x74, 0x06, 0x00, 0x42, 0xb8, 0x32, 0x0d, 0x1a, 0x00, 0x00, 0x00, 0x90, 0xaf, 0xfa, 0xff, 0x03, 0x00, 0x80, 0xff, 0x7f},
		bytes.Repeat([]byte{0xa5, 0x94, 0x52, 0x4a, 0x29}, 37),
		[]byte{0xa5, 0x94, 0x12, 0x00, 0xad, 0x56, 0x03, 0xee, 0xff, 0xdf, 0xb3, 0x1a, 0x1c, 0x1a, 0x00, 0xe0, 0xff, 0x1f, 0x0f, 0xb1, 0x9c, 0x5a, 0xcf, 0x4d, 0xe4, 0x1d, 0x7b, 0xab, 0x99, 0x5e, 0x01, 0x51, 0xa4, 0x73, 0xd8, 0xb1, 0xf3, 0x39, 0x4b, 0x67, 0xf6, 0xab, 0x1a, 0xab, 0x1a, 0xab, 0x1a},
		bytes.Repeat([]byte{0x8c, 0x31, 0xc6, 0x18, 0x63}, 1365),
		[]byte{0x8c, 0x31},
		bytes.Repeat([]byte{0x63, 0x8c, 0x31, 0xc6, 0x18}, 1365),
		[]byte{0x63, 0x2c},
		bytes.Repeat([]byte{0x31, 0xc6, 0x18, 0x63, 0x8c}, 1365),
		[]byte{0x31, 0x46},
		bytes.Repeat([]byte{0x31, 0xc6, 0x18, 0x63, 0x8c}, 1365),
		[]byte{0x31, 0x06, 0x00},
	)
}

// zstdOversizedFrame is a frame of 18 bytes that declares 1 GiB of content
// and holds one byte of it. klauspost/compress allocated the declared size
// before decoding a block until v1.20.4.
func zstdOversizedFrame() []byte {
	frame := []byte{0x28, 0xb5, 0x2f, 0xfd, 0xc0, 0x00} // magic, an 8 byte content size, a 1 KiB window
	frame = binary.LittleEndian.AppendUint64(frame, 1<<30)
	return append(frame, 0x09, 0x00, 0x00, 'x') // a last, raw block of one byte
}

// A metadata file or a virtual chunk location whose zstd frame is crafted is
// refused as one that does not decompress: reading it neither panics nor
// allocates the size that the frame declares.
func TestCraftedZstdFrames(t *testing.T) {
	ctx := context.Background()
	frames := []struct {
		name  string
		frame []byte
	}{
		{"panic", zstdPanicFrame()},
		{"oversized", zstdOversizedFrame()},
	}
	// Each reads through Open, a session on main and the first chunk of /x.
	files := []struct{ what, prefix string }{
		{"repo info", repoInfoPath},
		{"snapshot", "snapshots/"},
		{"manifest", "manifests/"},
	}
	// refused runs read and checks its error and what it allocated.
	refused := func(t *testing.T, what string, read func() error) {
		t.Helper()
		var before, after runtime.MemStats
		runtime.ReadMemStats(&before)
		err := read()
		runtime.ReadMemStats(&after)
		if !errors.Is(err, ErrFormat) || !strings.Contains(err.Error(), "decompressing "+what+": ") {
			t.Errorf("got %v, want a %s that does not decompress", err, what)
		}
		if allocated := after.TotalAlloc - before.TotalAlloc; allocated > 16<<20 {
			t.Errorf("reading allocated %d MiB", allocated>>20)
		}
	}
	for _, f := range frames {
		for _, file := range files {
			t.Run(f.name+"/"+file.what, func(t *testing.T) {
				_, st, _ := flagRepo(t)
				replaced := 0
				for _, key := range listFiles(t, st) {
					if !strings.HasPrefix(key, file.prefix) {
						continue
					}
					raw, err := st.Get(ctx, key, nil)
					if err != nil {
						t.Fatal(err)
					}
					crafted := append(slices.Clone(raw[:format.HeaderLen]), f.frame...)
					crafted[format.HeaderLen-1] = format.CompressionZstd
					if _, err := st.Put(ctx, key, crafted, nil); err != nil {
						t.Fatal(err)
					}
					replaced++
				}
				if replaced == 0 {
					t.Fatalf("no %s among %v", file.what, listFiles(t, st))
				}
				refused(t, file.what, func() error {
					r, err := Open(ctx, st, nil)
					if err != nil {
						return err
					}
					s, err := r.ReadonlySession(ctx, AtBranch("main"))
					if err != nil {
						return err
					}
					_, _, err = s.GetChunk(ctx, "/x", []uint32{0})
					return err
				})
			})
		}
		t.Run(f.name+"/virtual chunk location", func(t *testing.T) {
			m := &Manifest{}
			m.dictOnce.Do(func() { m.dict, m.dictErr = format.NewDictDecoder([]byte("s3://bucket/prefix/")) })
			refused(t, "virtual chunk location", func() error {
				_, err := m.decompressLocation(f.frame)
				return err
			})
		})
	}
}

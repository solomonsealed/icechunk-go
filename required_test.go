package icechunk

import (
	"context"
	"encoding/binary"
	"errors"
	"slices"
	"strings"
	"testing"
	"time"

	flatbuffers "github.com/google/flatbuffers/go"

	"github.com/solomonsealed/icechunk-go/internal/fbs"
	"github.com/solomonsealed/icechunk-go/internal/format"
	"github.com/solomonsealed/icechunk-go/storage"
)

// requiredRepo is a repository of two commits whose files hold, between
// them, every table that has required fields: the repo info file is given a
// tag, repository metadata and an ops log entry of every type that has any.
func requiredRepo(t *testing.T) (r *Repository, st *storage.Memory, c1, c2 SnapshotID) {
	t.Helper()
	ctx := context.Background()
	r, st, c1 = flagRepo(t)
	s := flagSession(t, r)
	if err := s.SetChunk(ctx, "/x", []uint32{1}, make([]byte, 8)); err != nil {
		t.Fatal(err)
	}
	c2, err := s.Commit(ctx, "c2", &CommitOptions{Metadata: map[string]any{"author": "test"}})
	if err != nil {
		t.Fatal(err)
	}
	value, err := format.EncodeFlexBuffer("v")
	if err != nil {
		t.Fatal(err)
	}
	if err := r.updateRepo(ctx, func(doc *repoDoc, backup string, now time.Time) error {
		doc.tags["t"] = c1
		doc.metadata = append(doc.metadata, rawMetadataItem{name: "k", value: value})
		for _, u := range []docUpdate{
			{typ: fbs.UpdateTypeTagCreatedUpdate, name: "t"},
			{typ: fbs.UpdateTypeTagDeletedUpdate, name: "gone", prevSnap: c1},
			{typ: fbs.UpdateTypeBranchCreatedUpdate, name: "b"},
			{typ: fbs.UpdateTypeBranchDeletedUpdate, name: "b", prevSnap: c1},
			{typ: fbs.UpdateTypeBranchResetUpdate, name: "main", prevSnap: c1},
			{typ: fbs.UpdateTypeNewCommitUpdate, name: "main", newSnap: c2},
			{typ: fbs.UpdateTypeCommitAmendedUpdate, name: "main", prevSnap: c1, newSnap: c2},
			{typ: fbs.UpdateTypeNewDetachedSnapshotUpdate, newSnap: c2},
		} {
			u.updatedAt = doc.nextUpdateTime(now)
			doc.pushUpdate(u, backup, doc.updatesLimit())
		}
		return nil
	}); err != nil {
		t.Fatal(err)
	}
	return r, st, c1, c2
}

// ownVtable returns a copy of the flatbuffer buf in which the table at pos
// has a vtable of its own, a copy at the end of the buffer of the one it
// had, and where that copy is. A vtable may be shared by tables of the same
// layout, of another type too; this one can change for one table alone.
func ownVtable(buf []byte, pos flatbuffers.UOffsetT) (out []byte, vtable int) {
	out = slices.Clone(buf)
	for len(out)%4 != 0 {
		out = append(out, 0)
	}
	old := int(pos) - int(int32(binary.LittleEndian.Uint32(out[pos:])))
	vtable = len(out)
	out = append(out, out[old:old+int(binary.LittleEndian.Uint16(out[old:]))]...)
	binary.LittleEndian.PutUint32(out[pos:], uint32(int32(pos)-int32(vtable)))
	return out, vtable
}

// withoutField returns a copy of the flatbuffer buf in which the table at
// pos lacks the field of a vtable slot.
func withoutField(t *testing.T, buf []byte, pos flatbuffers.UOffsetT, slot flatbuffers.VOffsetT) []byte {
	t.Helper()
	out, vtable := ownVtable(buf, pos)
	if int(slot) >= int(binary.LittleEndian.Uint16(out[vtable:])) || binary.LittleEndian.Uint16(out[vtable+int(slot):]) == 0 {
		t.Fatalf("the table at %d has no field in slot %d", pos, slot)
	}
	binary.LittleEndian.PutUint16(out[vtable+int(slot):], 0)
	return out
}

// A table that lacks a field its schema requires is refused, as upstream's
// flatbuffers verifier refuses it: every such table, for each of its
// required fields, wherever a file holds one and by every way of reading it.
// A file is refused whole: a snapshot or a manifest when it is parsed, for a
// table that nothing may go on to read.
func TestMissingRequiredFields(t *testing.T) {
	ctx := context.Background()
	r, st, _, c2 := requiredRepo(t)
	payload := func(key string, kind format.FileType) (format.Header, []byte) {
		t.Helper()
		raw, err := st.Get(ctx, key, nil)
		if err != nil {
			t.Fatal(err)
		}
		h, buf, err := format.Decode(raw, kind, 0)
		if err != nil {
			t.Fatal(err)
		}
		return h, buf
	}

	// A table of a file, and the readers that go through it.
	type instance struct {
		table, where string
		pos          flatbuffers.UOffsetT
		readers      []string
	}
	type file struct {
		kind      format.FileType
		header    format.Header
		buf       []byte
		instances []instance
		readers   map[string]func(raw []byte) error
	}
	var files []*file
	add := func(f *file, table, where string, tab flatbuffers.Table, readers ...string) {
		f.instances = append(f.instances, instance{table, where, tab.Pos, readers})
	}

	// The repo info file: read whole, to open a repository and to update one.
	{
		f := &file{kind: format.FileTypeRepoInfo, readers: map[string]func([]byte) error{
			"parseRepoInfo": func(raw []byte) error { _, err := parseRepoInfo(raw, 0); return err },
			"parseRepoDoc":  func(raw []byte) error { _, err := parseRepoDoc(raw, 0); return err },
			"Open": func(raw []byte) error {
				_, err := Open(ctx, storage.NewMemory(map[string][]byte{repoInfoPath: raw}), nil)
				return err
			},
		}}
		f.header, f.buf = payload(repoInfoPath, f.kind)
		all := []string{"parseRepoInfo", "parseRepoDoc", "Open"}
		root := fbs.GetRootAsRepo(f.buf, 0)
		add(f, "Repo", "the root", root.Table(), all...)
		// An accessor of a vector's element answers for an empty vector
		// too, with whatever follows it: the lengths are asked first.
		if root.TagsLength() == 0 || root.BranchesLength() == 0 || root.MetadataLength() == 0 || root.LatestUpdatesLength() == 0 {
			t.Fatal("the repo info file lacks a tag, a branch, metadata or an ops log")
		}
		var ref fbs.Ref
		root.Tags(&ref, 0)
		add(f, "Ref", "a tag", ref.Table(), all...)
		root.Branches(&ref, 0)
		add(f, "Ref", "a branch", ref.Table(), all...)
		var item fbs.MetadataItem
		root.Metadata(&item, 0)
		add(f, "MetadataItem", "the repository's metadata", item.Table(), all...)
		var si fbs.SnapshotInfo
		for i := 0; i < root.SnapshotsLength(); i++ {
			root.Snapshots(&si, i)
			if si.MetadataLength() > 0 {
				si.Metadata(&item, 0)
				add(f, "SnapshotInfo", "a snapshot", si.Table(), all...)
				add(f, "MetadataItem", "a snapshot's metadata", item.Table(), all...)
				break
			}
		}
		var up fbs.Update
		for i := 0; i < root.LatestUpdatesLength(); i++ {
			root.LatestUpdates(&up, i)
			var member flatbuffers.Table
			if !up.UpdateType(&member) {
				t.Fatalf("ops log entry %d has no payload", i)
			}
			name := fbs.EnumNamesUpdateType[up.UpdateTypeType()]
			if i == 0 {
				add(f, "Update", "the newest ops log entry", up.Table(), all...)
			}
			if fbs.Required[name] != nil {
				add(f, name, "an ops log entry", member, all...)
			}
		}
		files = append(files, f)
	}

	// The array /x, whose node the second snapshot holds and whose two
	// chunks one manifest.
	session, err := r.ReadonlySession(ctx, AtSnapshot(c2))
	if err != nil {
		t.Fatal(err)
	}
	x, err := session.Node("/x")
	if err != nil || len(x.Array.Manifests) != 1 {
		t.Fatalf("/x: %+v, %v", x, err)
	}

	// A snapshot: walked when it is parsed, whatever is read from it after.
	{
		open := func(raw []byte, then func(*Snapshot) error) error {
			s, err := parseSnapshot(raw, 0)
			if err != nil {
				return err
			}
			return then(s)
		}
		f := &file{kind: format.FileTypeSnapshot, readers: map[string]func([]byte) error{
			"parseSnapshot": func(raw []byte) error { return open(raw, func(*Snapshot) error { return nil }) },
			"Metadata": func(raw []byte) error {
				return open(raw, func(s *Snapshot) error { _, err := s.Metadata(); return err })
			},
			"info":  func(raw []byte) error { return open(raw, func(s *Snapshot) error { _, err := s.info(); return err }) },
			"Nodes": func(raw []byte) error { return open(raw, func(s *Snapshot) error { _, err := s.Nodes(); return err }) },
			"Node": func(raw []byte) error {
				return open(raw, func(s *Snapshot) error { _, err := s.Node("/x"); return err })
			},
		}}
		f.header, f.buf = payload(snapshotsPrefix+c2.String(), f.kind)
		all := []string{"parseSnapshot", "Metadata", "info", "Nodes", "Node"}
		root := fbs.GetRootAsSnapshot(f.buf, 0)
		add(f, "Snapshot", "the root", root.Table(), all...)
		var item fbs.MetadataItem
		if root.MetadataLength() == 0 {
			t.Fatal("no snapshot metadata")
		}
		root.Metadata(&item, 0)
		add(f, "MetadataItem", "the commit's metadata", item.Table(), all...)
		var ns fbs.NodeSnapshot
		for i := 0; i < root.NodesLength(); i++ {
			root.Nodes(&ns, i)
			var data flatbuffers.Table
			if string(ns.Path()) != "/x" || !ns.NodeData(&data) {
				continue
			}
			add(f, "NodeSnapshot", "an array", ns.Table(), all...)
			add(f, "ArrayNodeData", "an array", data, all...)
			var a fbs.ArrayNodeData
			a.Init(data.Bytes, data.Pos)
			var mr fbs.ManifestRef
			if a.ManifestsLength() == 0 {
				t.Fatal("/x has no manifest")
			}
			a.Manifests(&mr, 0)
			add(f, "ManifestRef", "an array's manifest", mr.Table(), all...)
		}
		files = append(files, f)
	}

	// A manifest: walked when it is parsed, too.
	{
		open := func(raw []byte, then func(*Manifest) error) error {
			m, err := parseManifest(raw, 0)
			if err != nil {
				return err
			}
			return then(m)
		}
		f := &file{kind: format.FileTypeManifest, readers: map[string]func([]byte) error{
			"parseManifest": func(raw []byte) error { return open(raw, func(*Manifest) error { return nil }) },
			"lookup": func(raw []byte) error {
				return open(raw, func(m *Manifest) error { _, _, err := m.lookup(x.ID, []uint32{0}); return err })
			},
			"forEach": func(raw []byte) error {
				return open(raw, func(m *Manifest) error {
					return m.forEach(x.ID, func([]uint32, *ChunkRef) error { return nil })
				})
			},
		}}
		f.header, f.buf = payload(manifestsPrefix+x.Array.Manifests[0].ID.String(), f.kind)
		all := []string{"parseManifest", "lookup", "forEach"}
		root := fbs.GetRootAsManifest(f.buf, 0)
		add(f, "Manifest", "the root", root.Table(), all...)
		var am fbs.ArrayManifest
		var cr fbs.ChunkRef
		if root.ArraysLength() != 1 || !root.Arrays(&am, 0) || am.RefsLength() != 2 || !am.Refs(&cr, 0) || cr.IndexLength() != 1 || cr.Index(0) != 0 {
			t.Fatal("the manifest is not that of the two chunks of /x")
		}
		add(f, "ArrayManifest", "an array", am.Table(), all...)
		add(f, "ChunkRef", "the chunk looked up", cr.Table(), all...)
		am.Refs(&cr, 1)
		add(f, "ChunkRef", "the chunk next to it", cr.Table(), all...)
		files = append(files, f)
	}

	// A transaction log: read whole.
	{
		f := &file{kind: format.FileTypeTransactionLog, readers: map[string]func([]byte) error{
			"parseTxLog": func(raw []byte) error { _, _, err := parseTxLog(raw, 0); return err },
		}}
		f.header, f.buf = payload("transactions/"+c2.String(), f.kind)
		root := fbs.GetRootAsTransactionLog(f.buf, 0)
		add(f, "TransactionLog", "the root", root.Table(), "parseTxLog")
		var uc fbs.ArrayUpdatedChunks
		var ci fbs.ChunkIndices
		if root.UpdatedChunksLength() == 0 || !root.UpdatedChunks(&uc, 0) || uc.ChunksLength() == 0 || !uc.Chunks(&ci, 0) {
			t.Fatal("the transaction log has no updated chunk")
		}
		add(f, "ArrayUpdatedChunks", "an array", uc.Table(), "parseTxLog")
		add(f, "ChunkIndices", "a chunk", ci.Table(), "parseTxLog")
		files = append(files, f)
	}

	tested, refusals := map[string]bool{}, 0
	for _, f := range files {
		encode := func(buf []byte) []byte {
			raw, err := format.Encode(f.kind, f.header.SpecVersion, buf)
			if err != nil {
				t.Fatal(err)
			}
			return raw
		}
		for _, in := range f.instances {
			tested[in.table] = true
			// The table reads with a vtable of its own that lacks nothing...
			moved, _ := ownVtable(f.buf, in.pos)
			for name, read := range f.readers {
				if err := read(encode(moved)); err != nil {
					t.Errorf("%s: %s (%s) with a vtable of its own: %v", name, in.table, in.where, err)
				}
			}
			// ... and is refused without any one of its required fields.
			for _, field := range fbs.Required[in.table] {
				raw := encode(withoutField(t, f.buf, in.pos, field.Slot))
				for _, name := range in.readers {
					err := f.readers[name](raw)
					if !errors.Is(err, ErrFormat) || !strings.Contains(err.Error(), "missing required field "+field.Name) {
						t.Errorf("%s: %s (%s) without %s: %v", name, in.table, in.where, field.Name, err)
					}
					refusals++
				}
			}
		}
	}
	for table := range fbs.Required {
		if !tested[table] {
			t.Errorf("no file holds a %s", table)
		}
	}
	t.Logf("%d refusals, of %d tables", refusals, len(tested))
}

// zeroPayload returns a metadata file whose payload is n zero bytes.
func zeroPayload(t *testing.T, kind format.FileType, n int, compressed bool) []byte {
	t.Helper()
	raw, err := format.Encode(kind, writeSpecVersion, make([]byte, n))
	if err != nil {
		t.Fatal(err)
	}
	if !compressed {
		raw = append(raw[:format.HeaderLen:format.HeaderLen], make([]byte, n)...)
		raw[format.HeaderLen-1] = format.CompressionNone
	}
	return raw
}

// A payload of zero bytes is a flatbuffer whose root table has no field: it
// read as an empty repository, snapshot, manifest or transaction log. It is
// refused for the first field it lacks, as by upstream ("Missing required
// field `tags`" for a repo info file, `id` for the others).
func TestZeroPayloads(t *testing.T) {
	for _, c := range []struct {
		kind  format.FileType
		field string
		parse func([]byte) error
	}{
		{format.FileTypeRepoInfo, "Repo.tags", func(raw []byte) error { _, err := parseRepoInfo(raw, 0); return err }},
		{format.FileTypeRepoInfo, "Repo.tags", func(raw []byte) error { _, err := parseRepoDoc(raw, 0); return err }},
		{format.FileTypeSnapshot, "Snapshot.id", func(raw []byte) error { _, err := parseSnapshot(raw, 0); return err }},
		{format.FileTypeManifest, "Manifest.id", func(raw []byte) error { _, err := parseManifest(raw, 0); return err }},
		{format.FileTypeTransactionLog, "TransactionLog.id", func(raw []byte) error { _, _, err := parseTxLog(raw, 0); return err }},
	} {
		for _, n := range []int{0, 1, 3, 4, 5, 8, 64, 4096, 2 << 20} {
			for _, compressed := range []bool{false, true} {
				err := c.parse(zeroPayload(t, c.kind, n, compressed))
				// Under 4 bytes there is no root table to read.
				if !errors.Is(err, ErrFormat) || n >= 4 && !strings.Contains(err.Error(), "missing required field "+c.field) {
					t.Errorf("%s of %d zero bytes (compressed: %v): %v, want ErrFormat for %s", c.kind, n, compressed, err, c.field)
				}
			}
		}
	}
}

// The same through a repository: opening it, reading a snapshot, reading a
// chunk, which read as absent, and rebasing over a commit, which had no
// conflict to find in an empty transaction log.
func TestZeroPayloadsInARepository(t *testing.T) {
	ctx := context.Background()
	zero := func(t *testing.T, st *storage.Memory, prefix string, kind format.FileType) {
		t.Helper()
		replaced := 0
		for _, key := range listFiles(t, st) {
			if strings.HasPrefix(key, prefix) {
				if _, err := st.Put(ctx, key, zeroPayload(t, kind, 4096, true), nil); err != nil {
					t.Fatal(err)
				}
				replaced++
			}
		}
		if replaced == 0 {
			t.Fatalf("no %s among %v", kind, listFiles(t, st))
		}
	}
	refused := func(t *testing.T, what, field string, err error) {
		t.Helper()
		if !errors.Is(err, ErrFormat) || !strings.Contains(err.Error(), "missing required field "+field) {
			t.Errorf("%s: %v, want ErrFormat for %s", what, err, field)
		}
	}

	t.Run("repo info", func(t *testing.T) {
		r, st, c1, _ := requiredRepo(t)
		s := flagSession(t, r)
		if err := s.CreateGroup(ctx, "/new", nil); err != nil {
			t.Fatal(err)
		}
		zero(t, st, repoInfoPath, format.FileTypeRepoInfo)
		before := listFiles(t, st)
		_, err := Open(ctx, st, nil)
		refused(t, "opening", "Repo.tags", err)
		// The repository opened before reads the file again: for a session,
		// and to update it.
		_, err = r.WritableSession(ctx, "main")
		refused(t, "a writable session", "Repo.tags", err)
		refused(t, "creating a branch", "Repo.tags", r.CreateBranch(ctx, "b", c1))
		refused(t, "creating a tag", "Repo.tags", r.CreateTag(ctx, "new", c1))
		_, err = s.Commit(ctx, "refused", nil)
		refused(t, "committing", "Repo.tags", err)
		for _, key := range listFiles(t, st) {
			if !slices.Contains(before, key) && (key == repoInfoPath || strings.HasPrefix(key, overwrittenPrefix)) {
				t.Errorf("%s was written", key)
			}
		}
	})

	t.Run("snapshot", func(t *testing.T) {
		_, st, c1, _ := requiredRepo(t)
		zero(t, st, snapshotsPrefix, format.FileTypeSnapshot)
		r, err := Open(ctx, st, nil)
		if err != nil {
			t.Fatal(err)
		}
		_, err = r.ReadonlySession(ctx, AtBranch("main"))
		refused(t, "a session on main", "Snapshot.id", err)
		_, err = r.ReadonlySession(ctx, AtSnapshot(c1))
		refused(t, "a session on the first commit", "Snapshot.id", err)
		_, err = r.WritableSession(ctx, "main")
		refused(t, "a writable session", "Snapshot.id", err)
	})

	t.Run("manifest", func(t *testing.T) {
		_, st, _, _ := requiredRepo(t)
		read := func() (data []byte, ok bool, err error) {
			r, err := Open(ctx, st, nil)
			if err != nil {
				t.Fatal(err)
			}
			s, err := r.ReadonlySession(ctx, AtBranch("main"))
			if err != nil {
				t.Fatal(err)
			}
			return s.GetChunk(ctx, "/x", []uint32{1})
		}
		if data, ok, err := read(); err != nil || !ok || len(data) != 8 {
			t.Fatalf("the chunk before: %v, %v, %v", data, ok, err)
		}
		zero(t, st, manifestsPrefix, format.FileTypeManifest)
		data, ok, err := read()
		refused(t, "reading a chunk", "Manifest.id", err)
		if ok || data != nil {
			t.Errorf("the chunk read as %v (present: %v)", data, ok)
		}
	})

	t.Run("transaction log", func(t *testing.T) {
		r, st, _, _ := requiredRepo(t)
		behind, ahead := flagSession(t, r), flagSession(t, r)
		for path, s := range map[string]*Session{"/ahead": ahead, "/behind": behind} {
			if err := s.CreateGroup(ctx, path, nil); err != nil {
				t.Fatal(err)
			}
		}
		if _, err := ahead.Commit(ctx, "ahead", nil); err != nil {
			t.Fatal(err)
		}
		zero(t, st, "transactions/", format.FileTypeTransactionLog)
		tip, err := r.LookupBranch(ctx, "main")
		if err != nil {
			t.Fatal(err)
		}
		_, err = behind.Commit(ctx, "behind", &CommitOptions{Rebase: true})
		refused(t, "rebasing", "TransactionLog.id", err)
		if now, err := r.LookupBranch(ctx, "main"); err != nil || now != tip {
			t.Errorf("main moved from %v to %v (%v)", tip, now, err)
		}
	})
}

package icechunk

import (
	"cmp"
	"context"
	"errors"
	"io"
	"io/fs"
	"slices"
	"sort"
	"strconv"
	"strings"
	"time"
)

// FS returns the snapshot of a read-only session as a read-only file
// system of its Zarr keys, for code that reads an fs.FS: fs.WalkDir,
// fs.ReadFile, http.FileServerFS, zarr-go's FSStore. Its files are the
// keys Store has ("zarr.json", "temperature/zarr.json",
// "temperature/c/0/1"), and its directories the prefixes of those keys:
// the nodes ("temperature") and the prefixes of chunk keys
// ("temperature/c", "temperature/c/0"). Files are read-only (0444) and
// directories 0555, and all have the snapshot's FlushedAt as their
// modification time.
//
// fs.FS methods take no context: ctx is used for every read. A writable
// session is refused, since its keys change under it.
//
// The file system implements fs.ReadFileFS, fs.ReadDirFS and fs.StatFS,
// and its files io.ReaderAt, io.Seeker and io.WriterTo. ReadFile reads a
// chunk with one request, and io.Copy and os.CopyFS with one for each 8 MiB.
// ReadAt reads just its range of a chunk, as Store.GetRange does, and so does
// the first Read after Open or Seek. Reads that follow read ahead: each
// request asks for as much as all before it, up to 8 MiB, which the file
// holds. So http.ServeContent serves a chunk, or a range of one, with few
// requests for at most about twice the bytes. A missing name is
// fs.ErrNotExist; any other failure, such as a storage or decoding error, is
// returned as itself, in an *fs.PathError.
func (s *Session) FS(ctx context.Context) (fs.FS, error) {
	if s.Writable() {
		return nil, errors.New("icechunk: FS needs a read-only session: a writable session's keys change under it")
	}
	nodes, err := s.nodes()
	if err != nil {
		return nil, err
	}
	return &snapshotFS{ctx: ctx, s: s, nodes: nodes, modTime: s.Snapshot().FlushedAt()}, nil
}

// snapshotFS is the file system FS returns.
type snapshotFS struct {
	ctx     context.Context
	s       *Session
	nodes   []*Node // sorted by path
	modTime time.Time
}

var (
	_ fs.ReadFileFS = (*snapshotFS)(nil)
	_ fs.ReadDirFS  = (*snapshotFS)(nil)
	_ fs.StatFS     = (*snapshotFS)(nil)
)

// node returns the node at path, or nil.
func (f *snapshotFS) node(path string) *Node {
	i := sort.Search(len(f.nodes), func(i int) bool { return f.nodes[i].Path >= path })
	if i < len(f.nodes) && f.nodes[i].Path == path {
		return f.nodes[i]
	}
	return nil
}

// nodesUnder returns the nodes whose paths begin with prefix.
func (f *snapshotFS) nodesUnder(prefix string) []*Node {
	i := sort.Search(len(f.nodes), func(i int) bool { return f.nodes[i].Path >= prefix })
	j := i
	for j < len(f.nodes) && strings.HasPrefix(f.nodes[j].Path, prefix) {
		j++
	}
	return f.nodes[i:j]
}

// chunkName splits a name inside the chunk keys of an array, "c" and
// what follows it in a chunk key ("a/c", "a/c/1", "a/c/1/2"), into the
// array and the coordinates it gives, as parseKey reads chunk keys: the
// last "c" followed only by coordinates. Coordinates are written as chunk
// keys write them, so "a/c/01" is no name.
func (f *snapshotFS) chunkName(name string) (n *Node, coords []uint32, ok bool) {
	segs := strings.Split(name, "/")
	for i := len(segs) - 1; i >= 0; i-- {
		if segs[i] == "c" {
			n = f.node("/" + strings.Join(segs[:i], "/"))
			if n == nil || n.Type != ArrayNode || len(segs)-i-1 > len(n.Array.Shape) {
				return nil, nil, false
			}
			for _, s := range segs[i+1:] {
				v, _ := strconv.ParseUint(s, 10, 32)
				coords = append(coords, uint32(v))
			}
			return n, coords, true
		}
		if v, err := strconv.ParseUint(segs[i], 10, 32); err != nil || strconv.FormatUint(v, 10) != segs[i] {
			return nil, nil, false
		}
	}
	return nil, nil, false
}

// chunksUnder yields the chunks of array n whose coordinates begin with
// lead.
func (f *snapshotFS) chunksUnder(n *Node, lead []uint32, yield func(ChunkEntry) bool) error {
	for e, err := range f.s.chunkRefs(f.ctx, n.Path, lead) {
		if err != nil {
			return err
		}
		if slices.Equal(e.Coords[:min(len(lead), len(e.Coords))], lead) && !yield(e) {
			return nil
		}
	}
	return nil
}

// fileInfo describes a file or directory of the file system.
type fileInfo struct {
	name    string
	size    int64
	dir     bool
	modTime time.Time
}

func (i *fileInfo) Name() string { return i.name }
func (i *fileInfo) Size() int64  { return i.size }
func (i *fileInfo) Mode() fs.FileMode {
	if i.dir {
		return fs.ModeDir | 0o555
	}
	return 0o444
}
func (i *fileInfo) ModTime() time.Time         { return i.modTime }
func (i *fileInfo) IsDir() bool                { return i.dir }
func (i *fileInfo) Sys() any                   { return nil }
func (i *fileInfo) Type() fs.FileMode          { return i.Mode().Type() }
func (i *fileInfo) Info() (fs.FileInfo, error) { return i, nil }
func (i *fileInfo) String() string             { return fs.FormatFileInfo(i) }

func (f *snapshotFS) info(name string, size int64, dir bool) *fileInfo {
	return &fileInfo{name: name[strings.LastIndexByte(name, '/')+1:], size: size, dir: dir, modTime: f.modTime}
}

// entry is what a name of the file system is: a directory, a zarr.json
// with its document, or a chunk.
type entry struct {
	info   *fileInfo
	md     []byte
	array  *Node // and coords and ref, for a chunk
	coords []uint32
	ref    *ChunkRef
}

// lookup finds name, failing with an *fs.PathError for op.
func (f *snapshotFS) lookup(op, name string) (entry, error) {
	if !fs.ValidPath(name) {
		return entry{}, &fs.PathError{Op: op, Path: name, Err: fs.ErrInvalid}
	}
	e, err := f.lookupValid(name)
	if err != nil {
		return entry{}, &fs.PathError{Op: op, Path: name, Err: err}
	}
	return e, nil
}

func (f *snapshotFS) lookupValid(name string) (entry, error) {
	if name == "." {
		return entry{info: f.info(".", 0, true)}, nil
	}
	if dir, ok := strings.CutSuffix("/"+name, "/zarr.json"); ok {
		if n := f.node(cmp.Or(dir, "/")); n != nil {
			return entry{info: f.info(name, int64(len(n.ZarrMetadata)), false), md: n.ZarrMetadata}, nil
		}
	}
	// A node, or the parent of one.
	if f.node("/"+name) != nil || len(f.nodesUnder("/"+name+"/")) > 0 {
		return entry{info: f.info(name, 0, true)}, nil
	}
	n, coords, ok := f.chunkName(name)
	if !ok {
		return entry{}, fs.ErrNotExist
	}
	if len(coords) == len(n.Array.Shape) {
		ref, err := f.s.storedChunkRef(f.ctx, n, coords) // a read-only session has no edits
		if err != nil {
			return entry{}, err
		}
		if ref == nil {
			return entry{}, fs.ErrNotExist
		}
		return entry{info: f.info(name, int64(ref.Size()), false), array: n, coords: coords, ref: ref}, nil
	}
	found := false
	if err := f.chunksUnder(n, coords, func(ChunkEntry) bool { found = true; return false }); err != nil {
		return entry{}, err
	}
	if !found {
		return entry{}, fs.ErrNotExist
	}
	return entry{info: f.info(name, 0, true)}, nil
}

// Stat implements fs.StatFS.
func (f *snapshotFS) Stat(name string) (fs.FileInfo, error) {
	e, err := f.lookup("stat", name)
	if err != nil {
		return nil, err
	}
	return e.info, nil
}

// ReadFile implements fs.ReadFileFS, reading a chunk with one request.
func (f *snapshotFS) ReadFile(name string) ([]byte, error) {
	e, err := f.lookup("readfile", name)
	switch {
	case err != nil:
		return nil, err
	case e.info.dir:
		return nil, &fs.PathError{Op: "readfile", Path: name, Err: errIsDir}
	case e.ref == nil:
		return slices.Clone(e.md), nil
	}
	return f.read("readfile", name, e, 0, -1)
}

// read reads length bytes of the chunk e at name from off, as
// Store.GetRange does once it has found the chunk (length < 0 reads to the
// end).
func (f *snapshotFS) read(op, name string, e entry, off, length int64) ([]byte, error) {
	data, err := f.s.repo.fetchChunk(f.s.repo.reqChunk(f.ctx, e.array.Path, e.coords), e.ref, off, length)
	if err != nil {
		return nil, &fs.PathError{Op: op, Path: name, Err: err}
	}
	return data, nil
}

var errIsDir = errors.New("is a directory")

// Open implements fs.FS.
func (f *snapshotFS) Open(name string) (fs.File, error) {
	e, err := f.lookup("open", name)
	if err != nil {
		return nil, err
	}
	if e.info.dir {
		return &dirFile{f: f, name: name, info: e.info}, nil
	}
	return &file{f: f, name: name, e: e}, nil
}

// ReadDir implements fs.ReadDirFS: the entries of a directory, sorted by
// name.
func (f *snapshotFS) ReadDir(name string) ([]fs.DirEntry, error) {
	e, err := f.lookup("readdir", name)
	if err != nil {
		return nil, err
	}
	if !e.info.dir {
		return nil, &fs.PathError{Op: "readdir", Path: name, Err: errors.New("not a directory")}
	}
	entries, err := f.entries(name)
	if err != nil {
		return nil, &fs.PathError{Op: "readdir", Path: name, Err: err}
	}
	return entries, nil
}

// entries lists the directory name, which exists.
func (f *snapshotFS) entries(name string) ([]fs.DirEntry, error) {
	dir := "/" // the node path name would have
	if name != "." {
		dir = "/" + name
	}
	byName := map[string]*fileInfo{}
	add := func(child string, size int64, isDir bool) {
		byName[child] = &fileInfo{name: child, size: size, dir: isDir, modTime: f.modTime}
	}
	n := f.node(dir)
	if n != nil {
		add("zarr.json", int64(len(n.ZarrMetadata)), false)
	}
	below := strings.TrimSuffix(dir, "/") + "/"
	for _, c := range f.nodesUnder(below) {
		if c.Path != dir { // the root node is "under" "/"
			child, _, _ := strings.Cut(c.Path[len(below):], "/")
			add(child, 0, true)
		}
	}
	var err error
	switch {
	case n != nil && n.Type == ArrayNode:
		// "c": the chunk of an array of no dimensions, or the directory
		// of the chunks of any other.
		err = f.chunksUnder(n, nil, func(e ChunkEntry) bool {
			if len(n.Array.Shape) == 0 {
				add("c", int64(e.Ref.Size()), false)
			} else {
				add("c", 0, true)
			}
			return false
		})
	case n == nil && name != ".":
		a, coords, ok := f.chunkName(name)
		if !ok || len(coords) >= len(a.Array.Shape) {
			break
		}
		last := len(coords)+1 == len(a.Array.Shape)
		err = f.chunksUnder(a, coords, func(e ChunkEntry) bool {
			size := int64(0)
			if last {
				size = int64(e.Ref.Size())
			}
			add(strconv.FormatUint(uint64(e.Coords[len(coords)]), 10), size, !last)
			return true
		})
	}
	if err != nil {
		return nil, err
	}
	out := make([]fs.DirEntry, 0, len(byName))
	for _, i := range byName {
		out = append(out, i)
	}
	slices.SortFunc(out, func(a, b fs.DirEntry) int { return strings.Compare(a.Name(), b.Name()) })
	return out, nil
}

// file is an open file: a zarr.json, held in memory, or a chunk, read as
// it is read.
type file struct {
	f      *snapshotFS
	name   string
	e      entry
	off    int64
	closed bool

	ahead []byte // the bytes of a chunk from off on that Read has read ahead
	run   int64  // how many Read has asked for since Open or Seek
}

// maxReadAhead bounds what Read reads ahead, and so what an open file holds.
const maxReadAhead = 8 << 20

func (fl *file) Stat() (fs.FileInfo, error) { return fl.e.info, nil }

func (fl *file) Close() error {
	if fl.closed {
		return &fs.PathError{Op: "close", Path: fl.name, Err: fs.ErrClosed}
	}
	fl.closed, fl.ahead = true, nil
	return nil
}

// Read fills p, unless the file ends, with what has been read ahead and then
// with one request, which may read ahead (see FS).
func (fl *file) Read(p []byte) (int, error) {
	if fl.closed || fl.e.ref == nil {
		n, err := fl.readAt("read", p, fl.off)
		fl.off += int64(n)
		return n, err
	}
	n := copy(p, fl.ahead)
	fl.ahead = fl.ahead[n:]
	fl.off += int64(n)
	if n == len(p) {
		return n, nil
	}
	fl.ahead = nil // so as not to hold it beside the next
	rest := fl.e.info.size - fl.off
	if rest <= 0 {
		return n, io.EOF
	}
	want := int64(len(p) - n)
	if fl.run > 0 {
		want = max(want, min(max(fl.run, 32<<10), maxReadAhead))
	}
	want = min(want, rest)
	data, err := fl.f.read("read", fl.name, fl.e, fl.off, want)
	if err != nil {
		return n, err
	}
	fl.run += want
	m := copy(p[n:], data)
	if m < len(data) {
		fl.ahead = data[m:]
	}
	fl.off += int64(m)
	if n += m; n < len(p) {
		return n, io.EOF
	}
	return n, nil
}

// WriteTo implements io.WriterTo for io.Copy, which wants all that is left
// and so need not start small.
func (fl *file) WriteTo(w io.Writer) (int64, error) {
	fl.run = max(fl.run, maxReadAhead)
	return io.Copy(w, struct{ io.Reader }{fl})
}

func (fl *file) ReadAt(p []byte, off int64) (int, error) {
	if off < 0 {
		return 0, &fs.PathError{Op: "readat", Path: fl.name, Err: fs.ErrInvalid}
	}
	return fl.readAt("readat", p, off)
}

// readAt reads at off what p can hold, reading only those bytes of a
// chunk. It returns io.EOF when p reaches past the end.
func (fl *file) readAt(op string, p []byte, off int64) (int, error) {
	if fl.closed {
		return 0, &fs.PathError{Op: op, Path: fl.name, Err: fs.ErrClosed}
	}
	size := fl.e.info.size
	if off >= size {
		if len(p) == 0 {
			return 0, nil
		}
		return 0, io.EOF
	}
	want := min(int64(len(p)), size-off)
	data := fl.e.md
	if fl.e.ref == nil {
		data = data[off : off+want]
	} else if want > 0 {
		var err error
		if data, err = fl.f.read(op, fl.name, fl.e, off, want); err != nil {
			return 0, err
		}
	}
	n := copy(p, data)
	if n < len(p) {
		return n, io.EOF
	}
	return n, nil
}

func (fl *file) Seek(offset int64, whence int) (int64, error) {
	if fl.closed {
		return 0, &fs.PathError{Op: "seek", Path: fl.name, Err: fs.ErrClosed}
	}
	switch whence {
	case io.SeekCurrent:
		offset += fl.off
	case io.SeekEnd:
		offset += fl.e.info.size
	case io.SeekStart:
	default:
		return 0, &fs.PathError{Op: "seek", Path: fl.name, Err: fs.ErrInvalid}
	}
	if offset < 0 {
		return 0, &fs.PathError{Op: "seek", Path: fl.name, Err: fs.ErrInvalid}
	}
	if skip := offset - fl.off; 0 < skip && skip < int64(len(fl.ahead)) {
		fl.ahead, fl.run = fl.ahead[skip:], 0
	} else if skip != 0 {
		fl.ahead, fl.run = nil, 0
	}
	fl.off = offset
	return offset, nil
}

// dirFile is an open directory.
type dirFile struct {
	f       *snapshotFS
	name    string
	info    *fileInfo
	entries []fs.DirEntry // nil until the first ReadDir
	read    bool
	closed  bool
}

func (d *dirFile) Stat() (fs.FileInfo, error) { return d.info, nil }

func (d *dirFile) Read([]byte) (int, error) {
	return 0, &fs.PathError{Op: "read", Path: d.name, Err: errIsDir}
}

func (d *dirFile) Close() error {
	if d.closed {
		return &fs.PathError{Op: "close", Path: d.name, Err: fs.ErrClosed}
	}
	d.closed = true
	return nil
}

// ReadDir implements fs.ReadDirFile.
func (d *dirFile) ReadDir(n int) ([]fs.DirEntry, error) {
	if d.closed {
		return nil, &fs.PathError{Op: "readdir", Path: d.name, Err: fs.ErrClosed}
	}
	if !d.read {
		entries, err := d.f.entries(d.name)
		if err != nil {
			return nil, &fs.PathError{Op: "readdir", Path: d.name, Err: err}
		}
		d.entries, d.read = entries, true
	}
	if n <= 0 {
		out := d.entries
		d.entries = nil
		return out, nil
	}
	if len(d.entries) == 0 {
		return nil, io.EOF
	}
	n = min(n, len(d.entries))
	out := d.entries[:n:n]
	d.entries = d.entries[n:]
	return out, nil
}

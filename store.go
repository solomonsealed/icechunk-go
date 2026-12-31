package icechunk

import (
	"cmp"
	"context"
	"errors"
	"fmt"
	"iter"
	"slices"
	"sort"
	"strconv"
	"strings"
)

// Store exposes a session as a Zarr v3 key/value store, using the same key
// layout as upstream Icechunk: "zarr.json", "<path>/zarr.json" for metadata
// and "<path>/c/<i>/<j>..." for chunks. Set and Delete need a writable
// session.
type Store struct {
	s *Session
}

// Store returns the session's Zarr key/value view.
func (s *Session) Store() *Store { return &Store{s: s} }

// Session returns the session backing the store.
func (st *Store) Session() *Session { return st.s }

type parsedKey struct {
	path     string // absolute node path
	metadata bool
	coords   []uint32
}

func parseKey(key string) (parsedKey, error) {
	invalid := fmt.Errorf("%w: invalid key %q", ErrKeyNotFound, key)
	if key == "zarr.json" {
		return parsedKey{path: "/", metadata: true}, nil
	}
	if p, ok := strings.CutSuffix(key, "/zarr.json"); ok {
		path, err := normalizePath(p)
		if err != nil {
			return parsedKey{}, invalid
		}
		return parsedKey{path: path, metadata: true}, nil
	}
	segs := strings.Split(key, "/")
	// The chunk marker is the last "c" segment followed only by integers.
	for i := len(segs) - 1; i >= 0; i-- {
		if segs[i] == "c" {
			coords := make([]uint32, 0, len(segs)-i-1)
			for _, s := range segs[i+1:] {
				v, err := strconv.ParseUint(s, 10, 32)
				if err != nil {
					return parsedKey{}, invalid
				}
				coords = append(coords, uint32(v))
			}
			path, err := normalizePath(strings.Join(segs[:i], "/"))
			if err != nil {
				return parsedKey{}, invalid
			}
			return parsedKey{path: path, coords: coords}, nil
		}
		if _, err := strconv.ParseUint(segs[i], 10, 32); err != nil {
			break
		}
	}
	return parsedKey{}, invalid
}

// Get returns the value of key, or an error wrapping ErrKeyNotFound.
func (st *Store) Get(ctx context.Context, key string) ([]byte, error) {
	return st.GetRange(ctx, key, 0, -1)
}

// GetRange returns length bytes of key's value starting at offset
// (length < 0 reads to the end), or, for a negative offset, its last -offset
// bytes, whatever length. Size and a second call could not give the end of a
// value safely: a commit that rebases in between can bring another value.
func (st *Store) GetRange(ctx context.Context, key string, offset, length int64) ([]byte, error) {
	k, node, ref, err := st.find(ctx, key)
	if err != nil {
		return nil, err
	}
	if k.metadata {
		md := node.ZarrMetadata
		offset, length, err := byteRange(offset, length, int64(len(md)))
		if err != nil {
			return nil, err
		}
		return append([]byte(nil), md[offset:offset+length]...), nil
	}
	return st.s.repo.fetchChunk(st.s.repo.reqChunk(ctx, node.Path, k.coords), ref, offset, length)
}

// find returns the node of key and, for a chunk key, the reference for the
// chunk, or an error wrapping ErrKeyNotFound if key has no value.
func (st *Store) find(ctx context.Context, key string) (parsedKey, *Node, *ChunkRef, error) {
	k, err := parseKey(key)
	if err != nil {
		return k, nil, nil, err
	}
	var n *Node
	var ref *ChunkRef
	if k.metadata {
		n, err = st.s.node(k.path)
	} else {
		n, ref, err = st.s.lookupChunk(ctx, k.path, k.coords)
	}
	unwritten := err == nil && ref == nil && !k.metadata
	if unwritten || noArray(err) {
		err = missingKey(key)
	}
	return k, n, ref, err
}

// missingKey is the error for a key without a value. It is not formatted until
// someone reads it: a sparse array has many such keys, and Exists drops it.
type missingKey string

func (k missingKey) Error() string { return ErrKeyNotFound.Error() + ": " + string(k) }
func (k missingKey) Unwrap() error { return ErrKeyNotFound }

// Exists reports whether key has a value.
func (st *Store) Exists(ctx context.Context, key string) (bool, error) {
	_, _, _, err := st.find(ctx, key)
	if errors.Is(err, ErrKeyNotFound) {
		return false, nil
	}
	return err == nil, err
}

// noArray reports whether err means that an array which a listing found
// has gone since, with its chunks: the session may have deleted it, or
// committed onto a commit that did.
func noArray(err error) bool {
	return errors.Is(err, ErrNodeNotFound) || errors.Is(err, ErrNotAnArray)
}

// ListDir lists the immediate children (keys and prefixes) under prefix,
// sorted. For an array this is always ["c", "zarr.json"], as upstream does.
// For a prefix inside an array's chunk keys ("a/c", or "c" for an array at
// the root) it is the next segment of the keys below it.
func (st *Store) ListDir(ctx context.Context, prefix string) ([]string, error) {
	prefix = strings.Trim(prefix, "/")
	path, err := normalizePath(prefix)
	if err != nil {
		return nil, err
	}
	node, err := st.s.node(path)
	switch {
	case err == nil && node.Type == ArrayNode:
		return []string{"c", "zarr.json"}, nil
	case err == nil:
		names, err := st.s.children(strings.TrimSuffix(path, "/") + "/")
		if err != nil {
			return nil, err
		}
		out := append(names, "zarr.json")
		sort.Strings(out)
		return out, nil
	case !errors.Is(err, ErrNodeNotFound):
		return nil, err
	}

	// Not a node: maybe a prefix inside an array's chunk keys ("a/c/0", or
	// "c/0" of an array at the root). As upstream, the closest ancestor
	// there is decides, the root included.
	segs := strings.Split(prefix, "/")
	for i := len(segs) - 1; i >= 0; i-- {
		anc, err := st.s.node("/" + strings.Join(segs[:i], "/"))
		if err != nil {
			continue
		}
		if anc.Type != ArrayNode {
			return nil, nil
		}
		seen := map[string]bool{}
		base := prefix + "/"
		for e, err := range st.s.ChunkRefs(ctx, anc.Path) {
			if err != nil {
				return nil, err
			}
			key := chunkKey(anc.Path, e.Coords)
			if rest, ok := strings.CutPrefix(key, base); ok {
				next, _, _ := strings.Cut(rest, "/")
				seen[next] = true
			}
		}
		out := make([]string, 0, len(seen))
		for k := range seen {
			out = append(out, k)
		}
		sort.Strings(out)
		return out, nil
	}
	return nil, nil
}

// ListPrefix returns, sorted, every key of the group or array that prefix
// names (with or without a trailing slash) and of everything below it, or
// every key for "". As upstream, a prefix that names no group or array is
// an error (wrapping ErrNodeNotFound): "a/b" lists /a/b's keys, not those
// of a sibling /a/bc. Listing chunk keys reads every manifest of the
// arrays listed.
func (st *Store) ListPrefix(ctx context.Context, prefix string) ([]string, error) {
	root := "/"
	if strings.Trim(prefix, "/") != "" {
		path, err := normalizePath(prefix)
		if err != nil {
			return nil, fmt.Errorf("%w: invalid prefix %q", ErrNodeNotFound, prefix)
		}
		if _, err := st.s.node(path); err != nil {
			return nil, fmt.Errorf("listing prefix %q: %w", prefix, err)
		}
		root = path
	}
	nodes, err := st.s.tree(root)
	if err != nil {
		return nil, err
	}
	var out []string
	for _, n := range nodes {
		if n.Path == "/" {
			out = append(out, "zarr.json")
		} else {
			out = append(out, strings.TrimPrefix(n.Path, "/")+"/zarr.json")
		}
		if n.Type != ArrayNode {
			continue
		}
		for e, err := range st.s.ChunkRefs(ctx, n.Path) {
			if noArray(err) {
				break
			}
			if err != nil {
				return nil, err
			}
			out = append(out, chunkKey(n.Path, e.Coords))
		}
	}
	sort.Strings(out)
	return out, nil
}

// WalkKeys yields every key that begins with prefix, compared as strings
// as object stores list them: "a/b" matches the keys of /a/b and of a
// sibling /a/bc, and "" matches every key. Unlike ListPrefix, it yields
// keys as it finds them, node by node in path order (a node's zarr.json,
// then its chunks), without collecting or sorting them, so a caller can
// stop at any point, by breaking out of the loop or cancelling ctx,
// having read less than twice the manifests it needed (see
// Session.ChunkRefs). Arrays, and manifests, that hold no key with the
// prefix are skipped: "a/c/3/" reads only the manifests of /a that hold
// chunks in row 3. An error, including ctx's, is yielded last.
func (st *Store) WalkKeys(ctx context.Context, prefix string) iter.Seq2[string, error] {
	return func(yield func(string, error) bool) {
		nodes, err := st.s.nodesOfKeys(prefix)
		if err != nil {
			yield("", err)
			return
		}
		for _, n := range nodes {
			if err := ctx.Err(); err != nil {
				yield("", err)
				return
			}
			base := "" // the prefix of all of n's keys
			if n.Path != "/" {
				base = strings.TrimPrefix(n.Path, "/") + "/"
			}
			if !strings.HasPrefix(base, prefix) && !strings.HasPrefix(prefix, base) {
				continue
			}
			if md := base + "zarr.json"; strings.HasPrefix(md, prefix) && !yield(md, nil) {
				return
			}
			if n.Type != ArrayNode {
				continue
			}
			rest := "" // what prefix adds to base
			if len(prefix) > len(base) {
				rest = prefix[len(base):]
			}
			lead, ok := leadingCoords(rest)
			if !ok {
				continue
			}
			for e, err := range st.s.chunkRefs(ctx, n.Path, lead) {
				if noArray(err) {
					break
				}
				if err == nil {
					err = ctx.Err()
				}
				if err != nil {
					yield("", err)
					return
				}
				if key := chunkKey(n.Path, e.Coords); strings.HasPrefix(key, prefix) && !yield(key, nil) {
					return
				}
			}
		}
	}
}

// nodesOfKeys returns, sorted by path, the nodes that can have a key which
// begins with prefix: those whose path begins with it, and those that it leads
// through, since "a/c/0" may be a chunk of /a.
func (s *Session) nodesOfKeys(prefix string) ([]*Node, error) {
	s.mu.RLock()
	defer s.mu.RUnlock()
	path := "/" + prefix
	var out []*Node
	for _, anc := range ancestors(path) {
		if p, err := normalizePath(anc); err != nil || p != anc {
			break // no node has this path, or one below it
		}
		n, err := s.nodeLocked(anc)
		if errors.Is(err, ErrNodeNotFound) {
			continue
		}
		if err != nil {
			return nil, err
		}
		out = append(out, n)
	}
	below, err := s.nodesLocked(path)
	return append(out, below...), err
}

// leadingCoords returns the chunk coordinates that rest, what a key prefix
// adds to an array's own prefix, fixes: [3 1] for "c/3/1/" or "c/3/1/2",
// whose last coordinate is only begun. ok is false when no chunk key can
// begin with rest.
func leadingCoords(rest string) (lead []uint32, ok bool) {
	after, found := strings.CutPrefix(rest, "c/")
	if !found {
		return nil, strings.HasPrefix("c/", rest)
	}
	segs := strings.Split(after, "/")
	for _, s := range segs[:len(segs)-1] {
		v, err := strconv.ParseUint(s, 10, 32)
		if err != nil {
			return nil, false
		}
		lead = append(lead, uint32(v))
	}
	return lead, true
}

// chunkKey formats the store key of a chunk: "<path>/c/<i>/<j>".
func chunkKey(path string, coords []uint32) string {
	var b strings.Builder
	if path != "/" {
		b.WriteString(strings.TrimPrefix(path, "/"))
		b.WriteString("/")
	}
	b.WriteString("c")
	for _, c := range coords {
		b.WriteString("/")
		b.WriteString(strconv.FormatUint(uint64(c), 10))
	}
	return b.String()
}

// Size returns the size in bytes of key's value without reading it (chunk
// sizes come from their manifest references).
func (st *Store) Size(ctx context.Context, key string) (int64, error) {
	k, node, ref, err := st.find(ctx, key)
	if err != nil {
		return 0, err
	}
	if k.metadata {
		return int64(len(node.ZarrMetadata)), nil
	}
	return int64(ref.Size()), nil
}

// Set writes a value: "…/zarr.json" creates or updates a node, chunk keys
// store encoded chunk bytes (like upstream's IcechunkStore.set). The
// session must be writable. Other keys fail with ErrInvalidKey.
func (st *Store) Set(ctx context.Context, key string, value []byte) error {
	k, err := parseKey(key)
	if err != nil {
		return fmt.Errorf("%w: %q is neither a zarr.json nor a chunk key of the default encoding", ErrInvalidKey, key)
	}
	if k.metadata {
		return st.s.SetMetadata(ctx, k.path, value)
	}
	return st.s.SetChunk(ctx, k.path, k.coords, value)
}

// SetIfNotExists writes a value as Set does, but only if key has none: a
// zarr.json key where no group or array is, or a chunk key whose chunk
// was never written, or was deleted. Otherwise it leaves the value as it
// is. It returns nil either way, as upstream's set_if_not_exists does, and
// fails only where Set would: like Set, it stores a zarr.json below an
// array. Within the session, looking the key up and writing it are one
// step with respect to every other write: zarr-python creates missing
// parent groups with it, so that a group created at the same time is kept.
func (st *Store) SetIfNotExists(ctx context.Context, key string, value []byte) error {
	k, err := parseKey(key)
	if err != nil {
		return fmt.Errorf("%w: %q is neither a zarr.json nor a chunk key of the default encoding", ErrInvalidKey, key)
	}
	if k.metadata {
		return st.s.setMetadataIfAbsent(k.path, value)
	}
	return st.s.setChunkIfAbsent(ctx, k.path, k.coords, value)
}

// setMetadataIfAbsent creates the node that zarrJSON describes at path,
// as SetMetadata does (below an array too), unless a node is there, under
// one hold of the session's lock.
func (s *Session) setMetadataIfAbsent(path string, zarrJSON []byte) error {
	if _, err := s.writable(); err != nil {
		return err
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.cs == nil {
		return ErrReadOnlySession
	}
	if _, err := s.nodeLocked(path); !errors.Is(err, ErrNodeNotFound) {
		return err // nil: the node is kept
	}
	typ, edit, err := parseNodeMetadata(zarrJSON)
	if err != nil {
		return err
	}
	if err := checkUTF8("node path", path); err != nil {
		return err
	}
	s.gen++
	n := &Node{ID: randomNodeID(), Path: path, Type: typ, ZarrMetadata: append([]byte(nil), zarrJSON...)}
	if typ == ArrayNode {
		n.Array = &ArrayInfo{Shape: edit.shape, DimensionNames: edit.dims}
	}
	s.cs.newNodes[path] = n
	return nil
}

// errChunkKept stops setChunkIfAbsent from recording over a chunk.
var errChunkKept = errors.New("icechunk: chunk kept")

// setChunkIfAbsent stores a chunk, as SetChunk does, unless the chunk
// has a value. The snapshot's chunks stay as they are for the session, so
// they are looked up first; the session's own edits are looked up again
// under the lock that records the chunk. A chunk found then was uploaded
// for nothing, if it was too large to be kept inline.
func (s *Session) setChunkIfAbsent(ctx context.Context, path string, coords []uint32, data []byte) error {
	if _, err := s.writable(); err != nil {
		return err
	}
	n, ref, err := s.lookupChunk(ctx, path, coords)
	if err != nil || ref != nil {
		return err
	}
	same := s.sameNode(n)
	err = s.putChunk(ctx, n, coords, data, func() (*Node, error) {
		cur, err := same()
		if err != nil {
			return nil, err
		}
		if e, ok := s.cs.chunks[cur.ID][coordsKey(coords)]; ok && e.ref != nil {
			return nil, errChunkKept
		}
		return cur, nil
	})
	if errors.Is(err, errChunkKept) {
		return nil
	}
	return err
}

// Delete removes a key: a node (with everything below it) for metadata
// keys, a chunk for chunk keys.
func (st *Store) Delete(ctx context.Context, key string) error {
	k, err := parseKey(key)
	if err != nil {
		return err
	}
	if k.metadata {
		return st.s.DeleteNode(ctx, k.path)
	}
	return st.s.DeleteChunk(ctx, k.path, k.coords)
}

// DeleteDir deletes what upstream's store deletes for delete_dir, which
// zarr-python calls to clear a path before creating a node there with
// overwrite. If prefix (with or without slashes around it, "" for the
// root) names a group or array, that is the node with everything below
// it. If it lies inside the chunk keys of an array ("a/c", "a/c/0"), it
// is the array's chunks whose keys begin with prefix, segment by segment
// ("a/c/1" holds "a/c/1/0", not "a/c/10/0"). Any other prefix deletes
// nothing, even where nodes lie below it. The session must be writable.
func (st *Store) DeleteDir(ctx context.Context, prefix string) error {
	s := st.s
	if _, err := s.writable(); err != nil {
		return err
	}
	prefix = strings.Trim(prefix, "/")
	path, err := normalizePath(prefix)
	if err != nil {
		// Upstream refuses ".." segments, and takes empty and "." ones,
		// which no node path or chunk key has: nothing to delete.
		if slices.Contains(strings.Split(prefix, "/"), "..") {
			return fmt.Errorf("%w: invalid key prefix %q", ErrInvalidKey, prefix)
		}
		return nil
	}
	if _, err := s.node(path); err == nil {
		return s.DeleteNode(ctx, path)
	} else if !errors.Is(err, ErrNodeNotFound) {
		return err
	}
	// As upstream: the closest ancestor there is decides.
	var n *Node
	for p := path; p != "/" && n == nil; {
		p = cmp.Or(p[:strings.LastIndexByte(p, '/')], "/")
		if n, err = s.node(p); err != nil && !errors.Is(err, ErrNodeNotFound) {
			return err
		}
	}
	if n == nil || n.Type != ArrayNode {
		return nil
	}
	var coords [][]uint32
	for e, err := range s.ChunkRefs(ctx, n.Path) {
		if err != nil {
			return err
		}
		if k := chunkKey(n.Path, e.Coords); k == prefix || strings.HasPrefix(k, prefix+"/") {
			coords = append(coords, e.Coords)
		}
	}
	for _, c := range coords {
		if err := s.setChunkRef(c, nil, s.sameNode(n)); err != nil {
			return err
		}
	}
	return nil
}

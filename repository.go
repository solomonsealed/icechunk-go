package icechunk

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"iter"
	"math"
	"net/url"
	"sort"
	"strings"
	"sync"
	"time"

	"github.com/solomonsealed/icechunk-go/internal/cache"
	"github.com/solomonsealed/icechunk-go/storage"
)

// Storage paths, relative to the repository root.
const (
	repoInfoPath    = "repo"
	snapshotsPrefix = "snapshots/"
	manifestsPrefix = "manifests/"
	chunksPrefix    = "chunks/"
	v1RefsPrefix    = "refs/"
	// overwrittenPrefix holds the replaced repo info files (spec v2).
	overwrittenPrefix = "overwritten/"
	defaultCacheSize  = 256 << 20
)

// Options tunes how a repository is read. The zero value is usable.
type Options struct {
	// VirtualChunkContainers maps URL prefixes (e.g. "s3://my-bucket/",
	// "https://example.com/data/" or, for upstream's named containers,
	// "vcc://name/") to the Storage that serves them. A virtual chunk whose
	// location starts with a prefix is read from that storage at the rest of
	// the location, percent-decoded and without any ?query or #fragment; the
	// longest matching prefix wins. As upstream's, prefixes match whole path
	// segments: one not ending in "/" is matched as if it did, so
	// "s3://bucket/data" does not match "s3://bucket/data2/x" (and a prefix
	// given both ways is served by the storage of the one ending in "/").
	// Locations matching no prefix fail with ErrNoVirtualContainer, and
	// locations with "." or ".." path segments are rejected, so only
	// explicitly configured locations are ever accessed.
	//
	// These prefixes alone decide what is read, since each comes with its
	// Storage. That differs from upstream, which picks the longest url_prefix
	// among the repository's configured containers and then needs exactly
	// that url_prefix authorized: a prefix here also serves locations upstream
	// refuses, such as those under a parent of a configured container's
	// url_prefix, or matching no configured container.
	VirtualChunkContainers map[string]storage.Storage

	// CacheBytes bounds the memory used to cache decoded snapshots and
	// manifests, the manifest files that commits wrote, and the nodes of the
	// arrays whose chunks are read or written.
	// A single manifest or snapshot that is larger is kept too, until something
	// else is loaded: every chunk that is read needs its manifest. Zero means
	// 256 MiB; negative disables caching.
	CacheBytes int64

	// MaxMetadataSize bounds, in bytes, what a metadata file (the repo info
	// file, a snapshot, a manifest or a transaction log) may decompress to.
	// Reading a larger one fails with ErrMetadataTooLarge. Zero or less sets
	// no limit, as upstream, which has none: a file of a megabyte can then
	// decompress to tens of gigabytes. Set it when reading repositories
	// that are not trusted, or where memory is short.
	//
	// The storages of this package's module, and others that know
	// storage.WithMaxSize, stop reading a file that is itself larger than
	// the limit by more than 1/128 and 1 KiB: no file within the limit is.
	// A file that declares a larger size is refused without decompressing
	// it. One that does not, as upstream's older releases wrote them, is
	// refused once it has decompressed to the limit and at most a block
	// (128 KiB) more. A file made to evade that, with a zstd window larger
	// than the limit or in several frames, can cost about three times the
	// limit in memory before it is refused. The limit is for each file, and a
	// call may have Concurrency of them in memory. It does not bound chunks.
	MaxMetadataSize int64

	// RepoInfoTTL is how long a fetched repo info file (branches, tags and
	// the snapshot graph of spec v2 repos) is reused before refetching. Zero
	// asks for it on every ref lookup, which always observes the latest commits.
	// Most stores send the file only if it has changed since the last time, and
	// it is decoded again only then.
	RepoInfoTTL time.Duration

	// Concurrency bounds parallel chunk reads and writes per call of the
	// arrays that icezarr.OpenArray and icezarr.CreateArray open without
	// options of their own, and the requests that a commit, a listing of
	// chunks, Diff or ChunkStorageStats makes at once for metadata files. Zero
	// means 16.
	Concurrency int

	// Attribution labels every request to the object store (sent as the
	// User-Agent header by HTTP-based storages); see Attribution.
	Attribution Attribution

	// StorageSettings override, field by field, the storage settings
	// persisted in the repository's configuration (storage classes and
	// object metadata), as the config given to upstream's Repository.open
	// does. They are not persisted, not even by Create.
	StorageSettings StorageSettings
}

type virtualContainer struct {
	prefix string
	store  storage.Storage
}

// Repository is a handle to an Icechunk repository (spec v1 or v2). It
// reads through read-only and writable sessions, and, when its storage
// implements storage.Writer, writes spec v2 repositories: commits, branches
// and tags. It is safe for concurrent use, and is meant to be long-lived:
// it caches immutable snapshots and manifests across sessions.
type Repository struct {
	storage    storage.Storage
	opts       Options
	labels     requestLabels
	spec       int
	cache      *cache.Cache[cacheKey]
	containers []virtualContainer

	mu        sync.Mutex
	info      *RepoInfo // the newest file seen
	infoAt    time.Time // when it was, zero to read the file again
	refreshes uint64    // calls of Refresh

	repoInfoRead storage.LastRead // so that stores need not send it again
}

// cacheKey names a snapshot, a manifest, the file of a manifest that was not
// decoded yet, or a node of a snapshot in Repository.cache.
type cacheKey struct {
	kind byte       // 's' snapshot, 'm' manifest, 'f' its file, 'n' node
	id   ObjectID12 // of the snapshot or manifest
	path string     // of the node
}

// Open opens the repository rooted at st, detecting its spec version.
func Open(ctx context.Context, st storage.Storage, opts *Options) (*Repository, error) {
	r := &Repository{storage: st}
	if opts != nil {
		r.opts = *opts
	}
	var err error
	if r.labels, err = newRequestLabels(r.opts.Attribution); err != nil {
		return nil, err
	}
	budget := r.opts.CacheBytes
	switch {
	case budget == 0:
		budget = defaultCacheSize
	case budget < 0:
		budget = 0
	}
	r.cache = cache.New[cacheKey](budget)
	r.containers = virtualContainers(r.opts.VirtualChunkContainers)

	info, err := r.fetchRepoInfo(ctx)
	switch {
	case err == nil:
		r.spec = info.SpecVersion
		r.info, r.infoAt = info, time.Now()
		return r, nil
	case !errors.Is(err, ErrRepositoryNotFound):
		return nil, err
	}
	// No repo info file: a spec v1 repository is identified by its main branch.
	if _, err := r.getMetadata(r.req(ctx), v1BranchKey("main")); err != nil {
		if isNotFound(err) {
			return nil, ErrRepositoryNotFound
		}
		return nil, err
	}
	r.spec = 1
	return r, nil
}

// SpecVersion returns the repository's on-disk format version (1 or 2).
func (r *Repository) SpecVersion() int { return r.spec }

// Storage returns the storage the repository reads from.
func (r *Repository) Storage() storage.Storage { return r.storage }

// Options returns the options the repository was opened or created with.
// The map of VirtualChunkContainers is shared, not copied: treat it as
// read-only.
func (r *Repository) Options() Options { return r.opts }

// repoInfoReq is req for reading the repo info file, which the store need not
// send if it is as it was read last.
func (r *Repository) repoInfoReq(ctx context.Context) context.Context {
	return storage.WithLastRead(r.req(ctx), &r.repoInfoRead)
}

// getMetadata reads the metadata file at key whole. ctx is that of the request
// (see req). It fails with ErrMetadataTooLarge if the file is larger than one
// within Options.MaxMetadataSize can be.
func (r *Repository) getMetadata(ctx context.Context, key string) ([]byte, error) {
	raw, err := r.storage.Get(r.withMaxSize(ctx), key, nil)
	return raw, metadataError(err)
}

// withMaxSize has the storage stop at the most bytes that a metadata file within
// Options.MaxMetadataSize can have: what zstd cannot compress grows by less than
// 1/128, and there is the header.
func (r *Repository) withMaxSize(ctx context.Context) context.Context {
	limit := r.opts.MaxMetadataSize
	if limit <= 0 || limit > math.MaxInt64/2 {
		return ctx
	}
	return storage.WithMaxSize(ctx, limit+limit/128+1024)
}

// metadataError makes the error of a storage that stopped at that size an
// ErrMetadataTooLarge.
func metadataError(err error) error {
	if errors.Is(err, storage.ErrTooLarge) {
		return fmt.Errorf("%w: %w", ErrMetadataTooLarge, err)
	}
	return err
}

func (r *Repository) fetchRepoInfo(ctx context.Context) (*RepoInfo, error) {
	raw, err := r.getMetadata(r.repoInfoReq(ctx), repoInfoPath)
	if err != nil {
		if isNotFound(err) {
			return nil, ErrRepositoryNotFound
		}
		return nil, fmt.Errorf("icechunk: reading repo info: %w", err)
	}
	r.mu.Lock()
	last := r.info
	r.mu.Unlock()
	if last != nil && last.file != nil && bytes.Equal(raw, last.file) {
		return last, nil // decoded already
	}
	info, err := parseRepoInfo(raw, r.opts.MaxMetadataSize)
	if err != nil {
		r.repoInfoRead.Reset() // it may have been damaged on the way
		return nil, fmt.Errorf("icechunk: parsing repo info: %w", err)
	}
	info.file = raw
	return info, nil
}

// RepoInfo returns the decoded repo info file of a spec v2 repository,
// refetching it when older than Options.RepoInfoTTL. The caller may change what
// it gets, but for the metadata of the snapshots (see SnapshotInfo.Metadata).
func (r *Repository) RepoInfo(ctx context.Context) (*RepoInfo, error) {
	info, _, err := r.repoInfo(ctx)
	if err != nil {
		return nil, err
	}
	return info.clone(), nil
}

// repoInfo is RepoInfo for lookups, which share info while the file stays the
// same, and only read it. kept reports whether info is from an earlier request.
func (r *Repository) repoInfo(ctx context.Context) (info *RepoInfo, kept bool, err error) {
	if r.spec < 2 {
		return nil, false, fmt.Errorf("icechunk: spec v%d repositories have no repo info file", r.spec)
	}
	r.mu.Lock()
	if r.info != nil && r.opts.RepoInfoTTL > 0 && time.Since(r.infoAt) < r.opts.RepoInfoTTL {
		info := r.info
		r.mu.Unlock()
		return info, true, nil
	}
	refreshes := r.refreshes
	r.mu.Unlock()
	info, err = r.fetchRepoInfo(ctx)
	if err != nil {
		return nil, false, err
	}
	r.keep(info, refreshes)
	return info, false, nil
}

// keep makes info, the result of a request, the file that lookups use, unless a
// newer one is there: requests can end in another order than the store carried
// them out in. Every version of the file has a later update than the one before.
// refreshes is r.refreshes from when the request began. If Refresh was called
// since, the next lookup still reads the file again.
func (r *Repository) keep(info *RepoInfo, refreshes uint64) {
	r.mu.Lock()
	defer r.mu.Unlock()
	if r.info != nil && info.changedAt().Before(r.info.changedAt()) {
		return
	}
	r.info = info
	if r.refreshes == refreshes {
		r.infoAt = time.Now()
	}
}

// Refresh forces the next ref lookup to refetch the repo info file.
func (r *Repository) Refresh() {
	r.mu.Lock()
	r.infoAt = time.Time{}
	r.refreshes++
	r.mu.Unlock()
}

// Config returns the stored repository configuration (spec v2 only), e.g.
// inline chunk threshold, manifest splitting and virtual chunk containers.
func (r *Repository) Config(ctx context.Context) (any, error) {
	info, _, err := r.repoInfo(ctx)
	if err != nil {
		return nil, err
	}
	return cloneValue(info.Config), nil
}

// OpsLog yields the operations log of a spec v2 repository, newest first,
// as upstream's Repository.ops_log does: the latest repo info file holds
// only its most recent updates (RepoInfo.Updates), and points at the
// previous file, kept in overwritten/, for older ones.
func (r *Repository) OpsLog(ctx context.Context) iter.Seq2[Update, error] {
	return func(yield func(Update, error) bool) {
		info, _, err := r.repoInfo(ctx)
		seen := map[string]bool{}
		file := "" // the older repo info file being read
		for {
			if err != nil {
				yield(Update{}, err)
				return
			}
			for i, u := range info.Updates {
				// As upstream reports it, the newest update of an older file
				// was backed up as that file.
				if i == 0 && u.BackupPath == "" && len(seen) > 0 {
					u.BackupPath = file
				}
				if !yield(u, nil) {
					return
				}
			}
			prev := info.RepoBeforeUpdates
			if prev == "" {
				return
			}
			if seen[prev] {
				yield(Update{}, fmt.Errorf("%w: repo info files form a cycle at %s", ErrFormat, prev))
				return
			}
			seen[prev] = true
			file = prev
			raw, gerr := r.getMetadata(r.req(ctx), overwrittenPrefix+prev)
			if gerr != nil {
				err = fmt.Errorf("icechunk: reading older repo info %s: %w", prev, gerr)
				continue
			}
			if info, err = parseRepoInfo(raw, r.opts.MaxMetadataSize); err != nil {
				err = fmt.Errorf("icechunk: parsing older repo info %s: %w", prev, err)
			}
		}
	}
}

// ---------------------------------------------------------------------------
// Refs

// Spec v1 stores each ref under its own key. Upstream builds those keys as
// object_store paths, which percent-encode the name ("refs/branch.%C3%BC"
// for branch "ü"); listing refs returns the names in that encoded form, as
// upstream lists them.
func v1BranchKey(name string) string {
	return v1RefsPrefix + objectStorePart("branch."+name) + "/ref.json"
}
func v1TagKey(name string) string { return v1RefsPrefix + objectStorePart("tag."+name) + "/ref.json" }

// objectStoreEncoded are the ASCII characters object_store percent-encodes
// in a path segment, besides control characters (its INVALID set).
const objectStoreEncoded = "/\\{^}%`]\"<>[~#|*?"

// objectStorePart encodes one path segment as object_store's PathPart does:
// non-ASCII bytes, control characters and objectStoreEncoded become %XX,
// and the segments "." and ".." are escaped.
func objectStorePart(s string) string {
	switch s {
	case ".":
		return "%2E"
	case "..":
		return "%2E%2E"
	}
	var b strings.Builder
	for i := 0; i < len(s); i++ {
		c := s[i]
		if c < 0x20 || c >= 0x7f || strings.IndexByte(objectStoreEncoded, c) >= 0 {
			fmt.Fprintf(&b, "%%%02X", c)
		} else {
			b.WriteByte(c)
		}
	}
	return b.String()
}

// validRefName rejects names that cannot exist. Only spec v1 stores refs as
// storage keys, so only v1 forbids "/" in names. Like upstream, any other
// name is accepted, the empty one included.
func (r *Repository) validRefName(name string) error {
	if r.spec == 1 && strings.Contains(name, "/") {
		return fmt.Errorf("%w: invalid ref name %q", ErrRefNotFound, name)
	}
	return nil
}

func (r *Repository) readV1Ref(ctx context.Context, key, name string) (SnapshotID, error) {
	raw, err := r.getMetadata(r.req(ctx), key)
	if err != nil {
		if isNotFound(err) {
			return SnapshotID{}, fmt.Errorf("%w: %s", ErrRefNotFound, name)
		}
		return SnapshotID{}, err
	}
	var data struct {
		Snapshot string `json:"snapshot"`
	}
	if err := json.Unmarshal(raw, &data); err != nil {
		return SnapshotID{}, fmt.Errorf("%w: ref %s: %v", ErrFormat, name, err)
	}
	return ParseSnapshotID(data.Snapshot)
}

// LookupBranch returns the snapshot a branch currently points to.
func (r *Repository) LookupBranch(ctx context.Context, name string) (SnapshotID, error) {
	if err := r.validRefName(name); err != nil {
		return SnapshotID{}, err
	}
	if r.spec == 1 {
		return r.readV1Ref(ctx, v1BranchKey(name), name)
	}
	info, _, err := r.repoInfo(ctx)
	if err != nil {
		return SnapshotID{}, err
	}
	id, ok := info.Branches[name]
	if !ok {
		return SnapshotID{}, fmt.Errorf("%w: branch %s", ErrRefNotFound, name)
	}
	return id, nil
}

// LookupTag returns the snapshot a tag points to. Deleted tags are not found.
func (r *Repository) LookupTag(ctx context.Context, name string) (SnapshotID, error) {
	if err := r.validRefName(name); err != nil {
		return SnapshotID{}, err
	}
	if r.spec == 1 {
		_, err := r.getMetadata(r.req(ctx), v1TagKey(name)+".deleted")
		switch {
		case err == nil:
			return SnapshotID{}, fmt.Errorf("%w: tag %s was deleted", ErrRefNotFound, name)
		case !isNotFound(err):
			return SnapshotID{}, err
		}
		return r.readV1Ref(ctx, v1TagKey(name), name)
	}
	info, _, err := r.repoInfo(ctx)
	if err != nil {
		return SnapshotID{}, err
	}
	id, ok := info.Tags[name]
	if !ok {
		return SnapshotID{}, fmt.Errorf("%w: tag %s", ErrRefNotFound, name)
	}
	return id, nil
}

// ListBranches returns all branch names, sorted. Spec v1 repositories
// require a storage that implements storage.Lister.
func (r *Repository) ListBranches(ctx context.Context) ([]string, error) {
	if r.spec == 1 {
		return r.listV1Refs(ctx, "branch.")
	}
	info, _, err := r.repoInfo(ctx)
	if err != nil {
		return nil, err
	}
	return info.BranchNames(), nil
}

// ListTags returns all (non-deleted) tag names, sorted.
func (r *Repository) ListTags(ctx context.Context) ([]string, error) {
	if r.spec == 1 {
		return r.listV1Refs(ctx, "tag.")
	}
	info, _, err := r.repoInfo(ctx)
	if err != nil {
		return nil, err
	}
	return info.TagNames(), nil
}

func (r *Repository) listV1Refs(ctx context.Context, kind string) ([]string, error) {
	l, ok := r.storage.(storage.Lister)
	if !ok {
		return nil, fmt.Errorf("icechunk: listing refs of a spec v1 repository needs a storage that supports listing (%T does not)", r.storage)
	}
	keys, err := l.List(r.req(ctx), v1RefsPrefix+kind)
	if err != nil {
		return nil, err
	}
	refs, deleted := map[string]bool{}, map[string]bool{}
	for _, k := range keys {
		rest := strings.TrimPrefix(k, v1RefsPrefix+kind)
		name, file, ok := strings.Cut(rest, "/")
		if !ok {
			continue
		}
		switch file {
		case "ref.json":
			refs[name] = true
		case "ref.json.deleted":
			deleted[name] = true
		}
	}
	var out []string
	for name := range refs {
		if !deleted[name] {
			out = append(out, name)
		}
	}
	sort.Strings(out)
	return out, nil
}

// ---------------------------------------------------------------------------
// Versions

type versionKind uint8

const (
	versionBranch versionKind = iota + 1
	versionTag
	versionSnapshot
	versionRef
)

// Version selects a snapshot: a branch tip, a tag, a snapshot id, or a name
// that can be any of them. The zero Version selects nothing.
type Version struct {
	kind versionKind
	name string
	id   SnapshotID
}

// AtBranch selects the current tip of a branch.
func AtBranch(name string) Version { return Version{kind: versionBranch, name: name} }

// AtTag selects the snapshot a tag points to.
func AtTag(name string) Version { return Version{kind: versionTag, name: name} }

// AtSnapshot selects a snapshot by id.
func AtSnapshot(id SnapshotID) Version { return Version{kind: versionSnapshot, id: id} }

// AtRef selects the branch called name, else the tag, else the snapshot with
// that id, for names that can be any of them, such as those in a URL or on a
// command line. In a spec v2 repository, one read of the repo info file answers
// for all three. The error for a name that is none of them wraps
// ErrSnapshotNotFound if it has the form of a snapshot id, and ErrRefNotFound
// otherwise.
func AtRef(name string) Version { return Version{kind: versionRef, name: name} }

func (v Version) String() string {
	switch v.kind {
	case versionSnapshot:
		return "snapshot " + v.id.String()
	case versionTag:
		return fmt.Sprintf("tag %q", v.name)
	case versionBranch:
		return fmt.Sprintf("branch %q", v.name)
	case versionRef:
		return fmt.Sprintf("ref %q", v.name)
	}
	return "no version"
}

// resolve returns the snapshot that find gives for v. For AtRef it tries the
// branch, the tag and the snapshot id of that name in turn.
func (v Version) resolve(find func(Version) (SnapshotID, error)) (SnapshotID, error) {
	if v.kind != versionRef {
		return find(v)
	}
	id, err := find(AtBranch(v.name))
	if errors.Is(err, ErrRefNotFound) {
		id, err = find(AtTag(v.name))
	}
	if errors.Is(err, ErrRefNotFound) {
		if sid, perr := ParseSnapshotID(v.name); perr == nil {
			return find(AtSnapshot(sid))
		}
	}
	return id, err
}

// resolveIn returns the snapshot of v in a repo info file that has these
// branches and tags. listed reports whether it lists a snapshot.
func (v Version) resolveIn(branches, tags map[string]SnapshotID, listed func(SnapshotID) bool) (SnapshotID, error) {
	return v.resolve(func(v Version) (SnapshotID, error) {
		switch v.kind {
		case versionSnapshot:
			if !listed(v.id) {
				return SnapshotID{}, fmt.Errorf("%w: %s", ErrSnapshotNotFound, v.id)
			}
			return v.id, nil
		case versionTag:
			id, ok := tags[v.name]
			if !ok {
				return SnapshotID{}, fmt.Errorf("%w: tag %s", ErrRefNotFound, v.name)
			}
			return id, nil
		case versionBranch:
			id, ok := branches[v.name]
			if !ok {
				return SnapshotID{}, fmt.Errorf("%w: branch %s", ErrRefNotFound, v.name)
			}
			return id, nil
		}
		return SnapshotID{}, errEmptyVersion
	})
}

var errEmptyVersion = errors.New("icechunk: empty version")

// Resolve returns the snapshot id a Version refers to. In spec v2
// repositories a snapshot id must be listed in the repo info, as upstream
// requires: snapshots of expired history are not, nor those upstream writes
// for forked sessions (since 2.3.0, unregistered until merged).
func (r *Repository) Resolve(ctx context.Context, v Version) (SnapshotID, error) {
	id, _, err := r.resolve(ctx, v)
	return id, err
}

// resolve is Resolve, and also returns the repo info file that the snapshot was
// found in (nil for spec v1), for callers that need more of it: another read
// takes as long, and can give another file.
func (r *Repository) resolve(ctx context.Context, v Version) (SnapshotID, *RepoInfo, error) {
	if r.spec < 2 {
		id, err := v.resolve(func(v Version) (SnapshotID, error) {
			switch v.kind {
			case versionSnapshot:
				return v.id, nil
			case versionTag:
				return r.LookupTag(ctx, v.name)
			case versionBranch:
				return r.LookupBranch(ctx, v.name)
			}
			return SnapshotID{}, errEmptyVersion
		})
		return id, nil, err
	}
	info, kept, err := r.repoInfo(ctx)
	if err != nil {
		return SnapshotID{}, nil, err
	}
	id, err := info.resolve(v)
	if kept && errors.Is(err, ErrSnapshotNotFound) {
		r.Refresh() // the snapshot may be newer than the file
		if info, _, err = r.repoInfo(ctx); err != nil {
			return SnapshotID{}, nil, err
		}
		id, err = info.resolve(v)
	}
	return id, info, err
}

// ---------------------------------------------------------------------------
// Snapshots and ancestry

// Snapshot fetches (or returns cached) snapshot id.
func (r *Repository) Snapshot(ctx context.Context, id SnapshotID) (*Snapshot, error) {
	v, err := r.cache.Get(ctx, cacheKey{kind: 's', id: id}, func() (any, int64, error) {
		raw, err := r.getMetadata(r.req(ctx), snapshotsPrefix+id.String())
		if err != nil {
			if isNotFound(err) {
				return nil, 0, fmt.Errorf("%w: %s", ErrSnapshotNotFound, id)
			}
			return nil, 0, err
		}
		s, err := parseSnapshot(raw, r.opts.MaxMetadataSize)
		if err != nil {
			return nil, 0, fmt.Errorf("icechunk: snapshot %s: %w", id, err)
		}
		return s, int64(len(s.buf)), nil
	})
	if err != nil {
		return nil, err
	}
	return v.(*Snapshot), nil
}

// node returns the node at path of snap, which is snapshot id, and caches it.
// The node of an array lists all of the array's manifests, so decoding it for
// each chunk would take far longer than finding the chunk. It is shared:
// callers must not change it. Nothing is fetched, so a request may wait for
// another one's node, whatever their storage.Scope.
func (r *Repository) node(id SnapshotID, snap *Snapshot, path string) (*Node, error) {
	v, err := r.cache.Get(context.Background(), cacheKey{kind: 'n', id: id, path: path}, func() (any, int64, error) {
		n, err := snap.Node(path)
		if err != nil {
			return nil, 0, err
		}
		return n, n.size(), nil
	})
	if err != nil {
		return nil, err
	}
	return v.(*Node), nil
}

// manifest fetches (or returns cached) manifest id.
func (r *Repository) manifest(ctx context.Context, id ManifestID) (*Manifest, error) {
	v, err := r.cache.Get(ctx, cacheKey{kind: 'm', id: id}, func() (any, int64, error) {
		raw, err := r.manifestFile(ctx, id)
		if err != nil {
			return nil, 0, err
		}
		m, err := parseManifest(raw, r.opts.MaxMetadataSize)
		if err != nil {
			return nil, 0, fmt.Errorf("icechunk: manifest %s: %w", id, err)
		}
		return m, int64(len(m.buf)), nil
	})
	if err != nil {
		return nil, err
	}
	return v.(*Manifest), nil
}

// manifestFile returns the file of manifest id. The commit that wrote it may
// have left it in the cache.
func (r *Repository) manifestFile(ctx context.Context, id ManifestID) ([]byte, error) {
	if file, ok := r.cache.Take(cacheKey{kind: 'f', id: id}); ok {
		return file.([]byte), nil
	}
	file, err := r.getMetadata(r.req(ctx), manifestsPrefix+id.String())
	if err != nil {
		return nil, fmt.Errorf("icechunk: reading manifest %s: %w", id, err)
	}
	return file, nil
}

// Ancestry yields the snapshot selected by v and then each of its ancestors,
// newest first, ending with the repository's initial snapshot. In a spec v2
// repository all of it comes from the read of the repo info file that finds v,
// so that what others change meanwhile does not show.
func (r *Repository) Ancestry(ctx context.Context, v Version) iter.Seq2[SnapshotInfo, error] {
	return func(yield func(SnapshotInfo, error) bool) {
		id, info, err := r.resolve(ctx, v)
		if err != nil {
			yield(SnapshotInfo{}, err)
			return
		}
		if info != nil {
			// As upstream (since 2.4.0): an ancestry visits each snapshot at
			// most once, so more steps than snapshots means the parents of a
			// malformed repo info file form a cycle.
			for steps := 0; ; steps++ {
				if steps >= len(info.Snapshots) {
					yield(SnapshotInfo{}, fmt.Errorf("%w: snapshot parents form a cycle at %s", ErrFormat, id))
					return
				}
				si, ok := info.snapshot(id)
				if !ok {
					yield(SnapshotInfo{}, fmt.Errorf("%w: %s", ErrSnapshotNotFound, id))
					return
				}
				if !yield(*si, nil) || si.ParentID == nil {
					return
				}
				id = *si.ParentID
			}
		}
		// Spec v1 has no list of the snapshots to count against: each names
		// its parent. A snapshot met twice is a cycle all the same.
		seen := map[SnapshotID]bool{}
		for {
			if seen[id] {
				yield(SnapshotInfo{}, fmt.Errorf("%w: snapshot parents form a cycle at %s", ErrFormat, id))
				return
			}
			seen[id] = true
			snap, err := r.Snapshot(ctx, id)
			if err != nil {
				yield(SnapshotInfo{}, err)
				return
			}
			si, err := snap.info()
			if !yield(si, err) || err != nil || si.ParentID == nil {
				return
			}
			id = *si.ParentID
		}
	}
}

// ReadonlySession opens the snapshot selected by v for reading.
func (r *Repository) ReadonlySession(ctx context.Context, v Version) (*Session, error) {
	id, err := r.Resolve(ctx, v)
	if err != nil {
		return nil, err
	}
	snap, err := r.Snapshot(ctx, id)
	if err != nil {
		return nil, err
	}
	return &Session{repo: r, snap: snap, id: id}, nil
}

// ---------------------------------------------------------------------------
// Chunk bytes

// fetchChunk reads bytes [off, off+length) of the chunk described by ref, or
// what byteRange makes of a negative off or length.
func (r *Repository) fetchChunk(ctx context.Context, ref *ChunkRef, off, length int64) ([]byte, error) {
	// A storage range is an int64 offset and an int64 length. A native or
	// virtual ref that ends beyond math.MaxInt64 has no such range, and
	// adding a position in the chunk to its offset can overflow.
	if ref.Kind != InlineChunk && (ref.Offset > math.MaxInt64 || ref.Length > math.MaxInt64-ref.Offset) {
		return nil, fmt.Errorf("%w: chunk ref of %d bytes at offset %d ends beyond the largest int64", ErrFormat, ref.Length, ref.Offset)
	}
	off, length, err := byteRange(off, length, int64(ref.Size()))
	if err != nil {
		return nil, err
	}
	if length == 0 {
		return []byte{}, nil // nothing to fetch (and "bytes=n-(n-1)" is not a valid range)
	}
	switch ref.Kind {
	case InlineChunk:
		return append([]byte(nil), ref.Inline[off:off+length]...), nil
	case NativeChunk:
		data, err := r.storage.Get(r.req(ctx), chunksPrefix+ref.ID.String(), storage.RangeOf(int64(ref.Offset)+off, length))
		if err != nil {
			return nil, fmt.Errorf("icechunk: reading chunk %s: %w", ref.ID, err)
		}
		return checkLen(data, length, ref.ID.String())
	case VirtualChunk:
		c, key, err := r.resolveVirtual(ref.Location)
		if err != nil {
			return nil, err
		}
		opts := storage.RangeOf(int64(ref.Offset)+off, length)
		opts.IfMatch = ref.ETag
		opts.IfUnmodifiedSince = ref.LastModified
		data, err := c.store.Get(r.req(ctx), key, opts)
		if err != nil {
			if errors.Is(err, storage.ErrPreconditionFailed) {
				return nil, fmt.Errorf("%w: %s", ErrChunkModified, ref.Location)
			}
			return nil, fmt.Errorf("icechunk: reading virtual chunk %s: %w", ref.Location, err)
		}
		return checkLen(data, length, ref.Location)
	}
	return nil, fmt.Errorf("%w: unknown chunk ref kind %d", ErrFormat, ref.Kind)
}

func checkLen(data []byte, want int64, what string) ([]byte, error) {
	if int64(len(data)) != want {
		return nil, fmt.Errorf("icechunk: %s: expected %d bytes, got %d", what, want, len(data))
	}
	return data, nil
}

// virtualContainers returns the containers of Options.VirtualChunkContainers,
// longest prefix first. As upstream does with container prefixes and
// credential keys, a prefix not ending in "/" gets one, so that it matches
// whole path segments only.
func virtualContainers(m map[string]storage.Storage) []virtualContainer {
	var cs []virtualContainer
	for prefix, s := range m {
		if !strings.HasSuffix(prefix, "/") {
			if _, ok := m[prefix+"/"]; ok {
				continue
			}
			prefix += "/"
		}
		cs = append(cs, virtualContainer{prefix: prefix, store: s})
	}
	sort.Slice(cs, func(i, j int) bool { return len(cs[i].prefix) > len(cs[j].prefix) })
	return cs
}

// resolveVirtual maps a virtual chunk location to its container and the
// object key inside it. As upstream does, the query and fragment are dropped
// and the path is percent-decoded. Keys with "." or ".." segments are
// rejected: they could otherwise escape the container's prefix (a local
// directory, or an HTTP base URL once fetch normalizes the path).
func (r *Repository) resolveVirtual(location string) (virtualContainer, string, error) {
	loc := location
	if _, rest, ok := strings.Cut(loc, "://"); ok {
		pathStart := len(loc) - len(rest)
		if i := strings.IndexByte(rest, '/'); i >= 0 {
			pathStart += i
		} else {
			pathStart = len(loc)
		}
		if j := strings.IndexAny(loc[pathStart:], "?#"); j >= 0 {
			loc = loc[:pathStart+j]
		}
	}
	for _, c := range r.containers {
		if !strings.HasPrefix(loc, c.prefix) {
			continue
		}
		key, err := url.PathUnescape(loc[len(c.prefix):])
		if err != nil {
			return c, "", fmt.Errorf("%w: invalid virtual chunk location %q: %v", ErrFormat, location, err)
		}
		for _, seg := range strings.Split(key, "/") {
			if seg == "." || seg == ".." {
				return c, "", fmt.Errorf("%w: virtual chunk location %q has relative path segments", ErrFormat, location)
			}
		}
		return c, key, nil
	}
	return virtualContainer{}, "", fmt.Errorf("%w: %s", ErrNoVirtualContainer, location)
}

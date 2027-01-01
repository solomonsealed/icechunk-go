package icechunk

import (
	"bytes"
	"cmp"
	"context"
	"encoding/binary"
	"encoding/json"
	"errors"
	"fmt"
	"maps"
	"math"
	"math/rand/v2"
	"reflect"
	"regexp"
	"slices"
	"sort"
	"strings"
	"time"

	"github.com/solomonsealed/icechunk-go/internal/fbs"
	"github.com/solomonsealed/icechunk-go/internal/format"
	"github.com/solomonsealed/icechunk-go/storage"
)

var (
	// ErrConflict is wrapped by *ConflictError.
	ErrConflict = errors.New("icechunk: conflict")
	// ErrNoChanges is returned when committing a session without changes.
	ErrNoChanges = errors.New("icechunk: no changes to commit")
	// ErrRepositoryNotOnline means the repository status forbids writes.
	ErrRepositoryNotOnline = errors.New("icechunk: repository is not online")
	// ErrTooManyRetries means the repo info file kept changing under us.
	ErrTooManyRetries = errors.New("icechunk: gave up updating the repository after repeated concurrent updates")
	// ErrFeatureDisabled is wrapped by *FeatureDisabledError: the repository
	// has switched an operation off with a feature flag. As upstream (since
	// icechunk 2.4.0 for most flags), a disabled flag refuses
	// writable sessions (commit), commits by what they change
	// (create_new_nodes, delete_nodes, update_chunks, update_array_metadata,
	// update_group_metadata), rebases (rebase), and branch and tag operations
	// (create_branch, delete_branch, reset_branch, create_tag, delete_tag).
	// Flags are set with icechunk-python (Repository.set_feature_flag).
	ErrFeatureDisabled = errors.New("icechunk: feature disabled for this repository")
	// ErrClockSkew means the local clock disagrees with the object store's
	// by more than maxClockSkew; writing would record misleading timestamps.
	ErrClockSkew = errors.New("icechunk: local clock differs too much from the object store's clock")
	// ErrCannotDeleteMain is returned by DeleteBranch("main").
	ErrCannotDeleteMain = errors.New("icechunk: main branch cannot be deleted")
)

// maxClockSkew mirrors upstream's limit on the difference between commit
// timestamps and the object store's clock.
const maxClockSkew = 10 * time.Minute

// ConflictError reports that a branch was not where a write expected it: a
// commit could not be applied because the branch moved since the session
// started (and rebasing was off or impossible), or ResetBranchFrom found
// the branch at another snapshot than the one it was given.
type ConflictError struct {
	Branch           string
	Expected, Actual SnapshotID
	Reason           string
}

func (e *ConflictError) Error() string {
	msg := fmt.Sprintf("icechunk: conflict updating branch %s: expected tip %s, found %s", e.Branch, e.Expected, e.Actual)
	if e.Reason != "" {
		msg += ": " + e.Reason
	}
	return msg
}

// Is makes errors.Is(err, ErrConflict) true.
func (e *ConflictError) Is(target error) bool { return target == ErrConflict }

// InitialSnapshotID is the well-known id of every repository's first snapshot.
var InitialSnapshotID = SnapshotID{0x0b, 0x1c, 0xc8, 0xd6, 0x78, 0x75, 0x80, 0xf0, 0xe3, 0x3a, 0x65, 0x34}

const defaultMaxRebases = 100

// Upstream's defaults for retrying repo info updates (RepoUpdateRetryConfig),
// which apply to the fields the repository's config leaves unset.
const (
	defaultRepoUpdateMaxTries       = 100
	defaultRepoUpdateInitialBackoff = 50 * time.Millisecond
	defaultRepoUpdateMaxBackoff     = 30 * time.Second
	// immediateRepoRetries is how many retries upstream makes without delay
	// before it backs off exponentially.
	immediateRepoRetries = 5
)

// repoUpdateRetries bound the attempts at updating the repo info file.
type repoUpdateRetries struct {
	maxTries                   int
	initialBackoff, maxBackoff time.Duration
}

// resolveRepoUpdateRetries reads the repo_update_retries entry of a
// repository's stored configuration, taking each unset field from
// upstream's defaults, as upstream's RepoUpdateRetryConfig::retries does.
func resolveRepoUpdateRetries(config any) repoUpdateRetries {
	s := repoUpdateRetries{defaultRepoUpdateMaxTries, defaultRepoUpdateInitialBackoff, defaultRepoUpdateMaxBackoff}
	cfg, _ := config.(map[string]any)
	retries, _ := cfg["repo_update_retries"].(map[string]any)
	d, _ := retries["default"].(map[string]any)
	if n, ok := configUint(d["max_tries"]); ok && n > 0 {
		s.maxTries = int(n)
	}
	if ms, ok := configUint(d["initial_backoff_ms"]); ok {
		s.initialBackoff = time.Duration(ms) * time.Millisecond
	}
	if ms, ok := configUint(d["max_backoff_ms"]); ok {
		s.maxBackoff = time.Duration(ms) * time.Millisecond
	}
	return s
}

// configUint returns an unsigned integer of a decoded configuration.
func configUint(v any) (uint64, bool) {
	switch x := v.(type) {
	case uint64:
		return x, true
	case int64:
		return uint64(x), x >= 0
	}
	return 0, false
}

// backoff returns the delay before retry n (from 1), without jitter:
// none for the first immediateRepoRetries, then initialBackoff, doubling up
// to maxBackoff, as upstream's backoff schedule.
func (s repoUpdateRetries) backoff(n int) time.Duration {
	if n <= immediateRepoRetries {
		return 0
	}
	d := s.initialBackoff
	for i := immediateRepoRetries + 1; i < n; i++ {
		if d < s.maxBackoff {
			d *= 2
		}
		d = min(d, s.maxBackoff)
	}
	return d
}

func (r *Repository) writer() (storage.Writer, error) {
	if r.spec < 2 {
		return nil, fmt.Errorf("icechunk: writing spec v%d repositories is not supported; upgrade with icechunk-python (icechunk.upgrade_icechunk_repository)", r.spec)
	}
	w, ok := r.storage.(storage.Writer)
	if !ok {
		return nil, ErrReadOnlyStorage
	}
	return w, nil
}

// encodeMetadata stores commit metadata the way upstream does: each value
// as a FlexBuffer of a JSON value. Values are normalized through JSON first
// (structs become objects, []byte a base64 string), because upstream
// parses every snapshot's metadata as JSON and a non-JSON value (such as a
// FlexBuffer blob) would make the repository unusable for it.
func encodeMetadata(md map[string]any) ([]rawMetadataItem, error) {
	items := make([]rawMetadataItem, 0, len(md))
	for _, k := range slices.Sorted(maps.Keys(md)) {
		norm, err := normalizeJSON(k, md[k])
		if err != nil {
			return nil, err
		}
		b, err := format.EncodeFlexBuffer(norm)
		if err != nil {
			return nil, fmt.Errorf("icechunk: metadata %q: %w", k, err)
		}
		items = append(items, rawMetadataItem{name: k, value: b})
	}
	return items, nil
}

// checkCommit refuses a message or metadata that a commit cannot store.
func checkCommit(message string, metadata map[string]any) error {
	if err := checkUTF8("commit message", message); err != nil {
		return err
	}
	if _, err := encodeMetadata(metadata); err != nil {
		return err
	}
	return checkValueUTF8("commit metadata", reflect.ValueOf(metadata))
}

// withIcechunkMetadata returns a copy of md with key set to v in its
// "__icechunk" object, replacing "__icechunk" if it is not an object (as
// upstream's inject_icechunk_metadata does).
func withIcechunkMetadata(md map[string]any, key string, v any) (map[string]any, error) {
	out := make(map[string]any, len(md)+1)
	maps.Copy(out, md)
	ic := map[string]any{}
	if prev, ok := md["__icechunk"]; ok {
		norm, err := normalizeJSON("__icechunk", prev)
		if err != nil {
			return nil, err
		}
		if obj, ok := norm.(map[string]any); ok {
			ic = obj
		}
	}
	ic[key] = v
	out["__icechunk"] = ic
	return out, nil
}

// normalizeJSON round-trips the metadata value v through JSON, keeping
// numbers exact as json.Number.
func normalizeJSON(name string, v any) (any, error) {
	raw, err := json.Marshal(v)
	if err != nil {
		return nil, fmt.Errorf("icechunk: metadata %q is not JSON-compatible: %w", name, err)
	}
	dec := json.NewDecoder(bytes.NewReader(raw))
	dec.UseNumber()
	var norm any
	err = dec.Decode(&norm)
	return norm, err
}

// backupName names the copy of the repo info file kept in overwritten/:
// "repo.<ms until 3000-01-01>.<random id>", newest sorting first.
func backupName(now time.Time) string {
	const year3000 = 32503680000000
	return fmt.Sprintf("repo.%014d.%s", year3000-now.UnixMilli(), randomID12())
}

// updateRepo applies mutate to the latest repo info file and writes the
// result with a conditional put, retrying when another writer got there
// first, up to the repository's repo_update_retries (as upstream: at most
// max_tries attempts). As upstream requires, the replaced file is first
// copied to overwritten/.
func (r *Repository) updateRepo(ctx context.Context, mutate func(doc *repoDoc, backup string, now time.Time) error) (err error) {
	w, err := r.writer()
	if err != nil {
		return err
	}
	defer func() {
		if err != nil {
			r.Refresh() // the file may have changed all the same
		}
	}()
	ctx = r.req(ctx)
	retries := resolveRepoUpdateRetries(r.storedConfig())
	for attempt := 1; attempt <= retries.maxTries; attempt++ {
		// Immediate retries first, then exponential backoff with jitter.
		if d := retries.backoff(attempt - 1); attempt > 1 && d > 0 {
			d += time.Duration(rand.Float64() * float64(d))
			select {
			case <-time.After(d):
			case <-ctx.Done():
				return ctx.Err()
			}
		}
		raw, version, err := w.GetVersion(r.withMaxSize(r.repoInfoReq(ctx)), repoInfoPath)
		if err != nil {
			return fmt.Errorf("icechunk: reading repo info: %w", metadataError(err))
		}
		doc, err := parseRepoDoc(raw, r.opts.MaxMetadataSize)
		if err != nil {
			r.repoInfoRead.Reset()
			return err
		}
		if doc.status.availability != fbs.RepoAvailabilityOnline {
			return notOnlineError(availabilityName(doc.status.availability), deref(doc.status.reason))
		}
		now := time.Now()
		backup := backupName(now)
		if err := mutate(doc, backup, now); err != nil {
			return err
		}
		enc, err := doc.encode()
		if err != nil {
			return err
		}
		ws := r.writeSettings()
		if c, ok := w.(storage.Copier); ok {
			// As upstream: a server-side copy of the version read, which
			// keeps its metadata, and fails if another writer replaced it.
			_, err := c.Copy(ctx, repoInfoPath, overwrittenPrefix+backup, &storage.PutOptions{IfMatch: version, StorageClass: ws.storageClass})
			if errors.Is(err, storage.ErrPreconditionFailed) || errors.Is(err, storage.ErrNotFound) {
				continue
			}
			if err != nil {
				return fmt.Errorf("icechunk: backing up repo info: %w", err)
			}
		} else if _, err := w.Put(ctx, overwrittenPrefix+backup, raw, ws.repoInfo(doc.specVersion, storage.PutOptions{})); err != nil {
			return fmt.Errorf("icechunk: backing up repo info: %w", err)
		}
		// The backup was just written: its store timestamp is the store's
		// "now". Refuse to record our timestamps if our clock is far off.
		if mt, ok := w.(storage.ModTimer); ok {
			if stored, err := mt.LastModified(ctx, overwrittenPrefix+backup); err == nil {
				if d := now.Sub(stored); d > maxClockSkew || d < -maxClockSkew {
					return fmt.Errorf("%w: local %s, store %s", ErrClockSkew, now.UTC().Format(time.RFC3339), stored.UTC().Format(time.RFC3339))
				}
			}
		}
		r.mu.Lock()
		refreshes := r.refreshes
		r.mu.Unlock()
		if _, err := w.Put(ctx, repoInfoPath, enc, ws.repoInfo(doc.specVersion, storage.PutOptions{IfMatch: version})); err != nil {
			if errors.Is(err, storage.ErrPreconditionFailed) {
				continue
			}
			return fmt.Errorf("icechunk: writing repo info: %w", err)
		}
		if info, err := parseRepoInfo(enc, 0); err == nil {
			if r.opts.MaxMetadataSize <= 0 {
				info.file = enc // reading it has nothing more to check
			}
			r.keep(info, refreshes)
		}
		return nil
	}
	return fmt.Errorf("%w (%d attempts)", ErrTooManyRetries, retries.maxTries)
}

// notOnlineError refuses a write because of the repository's status. Like
// upstream's error, it gives the reason recorded with the status, which is
// where a repository tells writers why, and what they would need.
func notOnlineError(availability, reason string) error {
	if reason == "" {
		return fmt.Errorf("%w (status %s)", ErrRepositoryNotOnline, availability)
	}
	return fmt.Errorf("%w (status %s): %s", ErrRepositoryNotOnline, availability, reason)
}

// ---------------------------------------------------------------------------
// Creating repositories and sessions

// Create initializes a new spec v2 repository in st, which must implement
// storage.Writer and not already hold a repository. It stores no config:
// see CreateWithConfig.
func Create(ctx context.Context, st storage.Storage, opts *Options) (*Repository, error) {
	return create(ctx, st, opts, nil)
}

// create is Create, storing config, the FlexBuffer of a stored config, in
// the repo info file unless it is nil.
func create(ctx context.Context, st storage.Storage, opts *Options, config []byte) (*Repository, error) {
	w, ok := st.(storage.Writer)
	if !ok {
		return nil, ErrReadOnlyStorage
	}
	var o Options
	if opts != nil {
		o = *opts
	}
	labels, err := newRequestLabels(o.Attribution)
	if err != nil {
		return nil, err
	}
	ctx = storage.WithUserAgent(ctx, labels.userAgent("", false, nil, false))
	if rs := resolveRetries(nil, o.StorageSettings.Retries); rs != (storage.Retries{}) {
		ctx = storage.WithRetries(ctx, rs)
	}
	for _, key := range []string{repoInfoPath, v1BranchKey("main")} {
		if _, err := st.Get(ctx, key, storage.RangeOf(0, 1)); err == nil {
			return nil, fmt.Errorf("%w: a repository already exists here", ErrAlreadyExists)
		} else if !isNotFound(err) {
			return nil, err
		}
	}
	now := uint64(time.Now().UnixMicro())
	md, err := encodeMetadata(map[string]any{"__icechunk": map[string]any{"is_root": true}})
	if err != nil {
		return nil, err
	}
	snap, err := encodeSnapshot(&snapshotSpec{
		id: InitialSnapshotID, flushedAt: now, message: "Repository initialized", metadata: md,
	})
	if err != nil {
		return nil, err
	}
	tx, err := encodeTxLog(&txLog{id: InitialSnapshotID})
	if err != nil {
		return nil, err
	}
	doc := &repoDoc{
		specVersion: writeSpecVersion,
		tags:        map[string]SnapshotID{},
		branches:    map[string]SnapshotID{"main": InitialSnapshotID},
		snapshots: []docSnapshot{{
			id: InitialSnapshotID, flushedAt: now, message: "Repository initialized", metadata: md,
		}},
		status:    docStatus{availability: fbs.RepoAvailabilityOnline, setAt: now},
		updates:   []docUpdate{{typ: fbs.UpdateTypeRepoInitializedUpdate, updatedAt: now}},
		config:    config,
		hasConfig: config != nil,
	}
	repoFile, err := doc.encode()
	if err != nil {
		return nil, err
	}
	ws := resolveWriteSettings(nil, o.StorageSettings)
	if _, err := w.Put(ctx, snapshotsPrefix+InitialSnapshotID.String(), snap, ws.file(fileTypeSnapshot)); err != nil {
		return nil, err
	}
	if _, err := w.Put(ctx, "transactions/"+InitialSnapshotID.String(), tx, ws.file(fileTypeTransactionLog)); err != nil {
		return nil, err
	}
	// The repo info file goes last: it is what makes the repository exist.
	if _, err := w.Put(ctx, repoInfoPath, repoFile, ws.repoInfo(doc.specVersion, storage.PutOptions{IfNotExists: true})); err != nil {
		if errors.Is(err, storage.ErrPreconditionFailed) {
			return nil, fmt.Errorf("%w: a repository already exists here", ErrAlreadyExists)
		}
		return nil, err
	}
	return Open(ctx, st, opts)
}

// WritableSession starts a session on the current tip of branch. Its
// changes become visible to others only when committed. As upstream, a
// repository that is not online, or whose commit feature flag is disabled,
// refuses the session, whatever the branch, so that nothing gets written to
// it. The session splits manifests by the rules the repository's config
// holds when it starts, as upstream's sessions keep the config they start
// with.
func (r *Repository) WritableSession(ctx context.Context, branch string) (*Session, error) {
	if _, err := r.writer(); err != nil {
		return nil, err
	}
	r.Refresh() // always start from the latest tip
	info, _, err := r.repoInfo(ctx)
	if err != nil {
		return nil, err
	}
	if st := info.Status; st.Availability != "online" {
		return nil, notOnlineError(st.Availability, st.Reason)
	}
	if err := info.featureFlags().require(requiredFlag{featureCommit, "create writable session"}); err != nil {
		return nil, err
	}
	id, ok := info.Branches[branch]
	if !ok {
		return nil, fmt.Errorf("%w: branch %s", ErrRefNotFound, branch)
	}
	snap, err := r.Snapshot(ctx, id)
	if err != nil {
		return nil, err
	}
	return &Session{repo: r, snap: snap, id: id, branch: branch, cs: newChangeSet(), config: info.Config}, nil
}

// ---------------------------------------------------------------------------
// Commit

// CommitOptions tunes Session.Commit.
type CommitOptions struct {
	// Metadata is stored with the commit (JSON-compatible values, whose
	// strings have to be UTF-8).
	Metadata map[string]any
	// Rebase, when the branch moved since the session started, re-applies
	// this session's changes on the new tip if the intervening commits did
	// not touch the same chunks or nodes; otherwise the commit fails with a
	// *ConflictError. However often the commit has to rebase, it writes only
	// those manifests again that take chunks from ones that the other commits
	// changed.
	Rebase bool
	// MaxRebases bounds rebase attempts under contention (default 100).
	MaxRebases int
	// AllowEmpty permits committing a session without changes.
	AllowEmpty bool
}

type commitPlan struct {
	id        SnapshotID
	snapshot  []byte
	parsed    *Snapshot
	flushedAt uint64
	txLog     []byte
	manifests []*manifestFile // the new ones that the snapshot refers to
}

// manifestFile is a new manifest of the array at path.
type manifestFile struct {
	id      ManifestID
	path    string
	data    []byte
	refs    int
	extents []ChunkRange
	stored  bool // whether an attempt at the commit has uploaded it
}

// Commit writes the session's changes as a new snapshot and moves the
// branch to it. Afterwards the session is a read-only view of that snapshot.
// As upstream, the repository's feature flags are checked for what the
// commit changes before anything is uploaded, and again when the repo info
// file is updated (see ErrFeatureDisabled).
func (s *Session) Commit(ctx context.Context, message string, opts *CommitOptions) (SnapshotID, error) {
	return s.commit(ctx, message, opts, false)
}

// Transaction opens a writable session on branch, calls fn with it, and
// commits the session with message and opts if fn returns nil, as
// upstream's Repository.transaction. It returns the new snapshot's id.
//
// fn is called once. If it fails, nothing is committed and its error is
// returned as is. Commit's errors are returned as they are too, such as
// ErrNoChanges if fn changed nothing and opts does not allow an empty
// commit, or a *ConflictError if another commit moved the branch first.
// fn is never called again on a conflict, since that would repeat whatever
// else it does: with opts.Rebase, the commit re-applies the session's
// changes on the new tip instead, as upstream's rebase_with does.
//
// The chunks fn writes are uploaded as it writes them. If fn fails or the
// commit is refused, they stay in storage, unreferenced, and the branch
// does not move; upstream's garbage collection removes them. fn must not
// keep the session. A message or metadata that cannot be stored is refused
// before fn is called.
func (r *Repository) Transaction(ctx context.Context, branch, message string, fn func(s *Session) error, opts *CommitOptions) (SnapshotID, error) {
	if opts == nil {
		opts = &CommitOptions{}
	}
	if err := checkCommit(message, opts.Metadata); err != nil {
		return SnapshotID{}, err
	}
	s, err := r.WritableSession(ctx, branch)
	if err != nil {
		return SnapshotID{}, err
	}
	if err := fn(s); err != nil {
		return SnapshotID{}, err
	}
	return s.Commit(ctx, message, opts)
}

// commit is Commit. With rewrite, it is upstream's manifest rewrite: every
// array's manifests are written anew, split by the session's rules.
func (s *Session) commit(ctx context.Context, message string, opts *CommitOptions, rewrite bool) (SnapshotID, error) {
	w, err := s.writable()
	if err != nil {
		return SnapshotID{}, err
	}
	if opts == nil {
		opts = &CommitOptions{}
	}
	if err := checkCommit(message, opts.Metadata); err != nil {
		return SnapshotID{}, err
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.cs == nil {
		return SnapshotID{}, ErrReadOnlySession
	}
	if s.cs.isEmpty() && !opts.AllowEmpty {
		return SnapshotID{}, ErrNoChanges
	}
	maxRebases := opts.MaxRebases
	if maxRebases <= 0 {
		maxRebases = defaultMaxRebases
	}
	base, baseID, rebases := s.snap, s.id, 0
	// rebase moves base on to the tip where conflict found the branch, unless
	// the commits up to there touch what this session changed.
	rebase := func(conflict *ConflictError) error {
		if !opts.Rebase || rebases == maxRebases {
			return conflict
		}
		rebases++
		if err := s.checkRebase(ctx, baseID, conflict.Actual); err != nil {
			return err
		}
		tip, err := s.repo.Snapshot(ctx, conflict.Actual)
		if err != nil {
			return err
		}
		base, baseID = tip, conflict.Actual
		return nil
	}
	arrays := map[NodeID]*arraySplits{} // see buildCommit
	for {
		// As upstream, a disabled flag fails the commit before it uploads
		// anything, whatever the repository's status; the repo info update
		// below checks the flags again.
		flags, err := s.cs.commitFlags(base)
		if err != nil {
			return SnapshotID{}, err
		}
		if rewrite {
			// Checked after commit, as upstream checks it.
			flags = slices.Insert(flags, 1, requiredFlag{featureRewriteManifests, "commit manifest rewrite"})
		}
		s.repo.Refresh()
		info, _, err := s.repo.repoInfo(ctx)
		if err != nil {
			return SnapshotID{}, err
		}
		if err := info.featureFlags().require(flags...); err != nil {
			return SnapshotID{}, err
		}
		// If the branch has moved already, an attempt on base would write its
		// files for nothing. A repo info file that does not list base is an old
		// one, though, and one that is not online refuses the update below.
		tip, ok := info.Branches[s.branch]
		if _, listed := info.snapshot(baseID); ok && tip != baseID && listed && info.Status.Availability == "online" {
			if err := rebase(&ConflictError{Branch: s.branch, Expected: baseID, Actual: tip}); err != nil {
				return SnapshotID{}, err
			}
			continue
		}
		md := opts.Metadata
		if opts.Rebase {
			// Like upstream, rebasing commits record how many rebases they took.
			if md, err = withIcechunkMetadata(md, "rebase_attempts", rebases); err != nil {
				return SnapshotID{}, err
			}
		}
		if rewrite {
			// Like upstream, a manifest rewrite records the splitting config
			// it used, upstream's default when the repository sets none.
			var splitting any = defaultSplitting()
			if sp := storedSplitting(s.config); sp != nil {
				splitting = sp
			}
			if md, err = withIcechunkMetadata(md, "splitting_config", splitting); err != nil {
				return SnapshotID{}, err
			}
		}
		metadata, err := encodeMetadata(md)
		if err != nil {
			return SnapshotID{}, err
		}
		plan, err := s.buildCommit(ctx, base, message, metadata, rewrite, arrays)
		if err != nil {
			return SnapshotID{}, err
		}
		if err := s.upload(ctx, w, plan); err != nil {
			return SnapshotID{}, err
		}
		err = s.repo.updateRepo(ctx, func(doc *repoDoc, backup string, now time.Time) error {
			if err := doc.featureFlags().require(flags...); err != nil {
				return err
			}
			tip, ok := doc.branches[s.branch]
			if !ok {
				return fmt.Errorf("%w: branch %s was deleted", ErrRefNotFound, s.branch)
			}
			if tip != baseID {
				return &ConflictError{Branch: s.branch, Expected: baseID, Actual: tip}
			}
			parent := baseID
			if err := doc.addSnapshot(docSnapshot{
				id: plan.id, parent: &parent, flushedAt: plan.flushedAt, message: message, metadata: metadata,
			}); err != nil {
				return err
			}
			doc.branches[s.branch] = plan.id
			doc.pushUpdate(docUpdate{typ: fbs.UpdateTypeNewCommitUpdate, name: s.branch, newSnap: plan.id,
				updatedAt: doc.nextUpdateTime(now)}, backup, doc.updatesLimit())
			return nil
		})
		var conflict *ConflictError
		if errors.As(err, &conflict) {
			if err := rebase(conflict); err != nil {
				return SnapshotID{}, err
			}
			continue
		}
		if err != nil {
			return SnapshotID{}, err
		}
		// The next reads and commits need what this one wrote. A manifest is
		// decoded when one asks for it, as if it had been fetched. It is not
		// kept earlier: a commit that fails, or rebases, must not push what
		// others read out of the cache.
		for _, m := range plan.manifests {
			s.repo.cache.Add(cacheKey{kind: 'f', id: m.id}, m.data, int64(cap(m.data)))
		}
		s.repo.cache.Get(ctx, cacheKey{kind: 's', id: plan.id}, func() (any, int64, error) {
			return plan.parsed, int64(len(plan.parsed.buf)), nil
		})
		s.snap, s.id, s.cs = plan.parsed, plan.id, nil
		s.gen++
		return plan.id, nil
	}
}

// upload writes the files of a commit, several at once, except the manifests
// that an earlier attempt has written. Nothing refers to them until the repo
// info file does. The snapshot goes last all the same: wherever an upload fails,
// a snapshot in the storage has its manifests and its transaction log there.
func (s *Session) upload(ctx context.Context, w storage.Writer, plan *commitPlan) error {
	r, ws := s.repo, s.repo.writeSettings()
	put := func(ctx context.Context, what, key, fileType string, data []byte) error {
		if _, err := w.Put(ctx, key, data, ws.file(fileType)); err != nil {
			return fmt.Errorf("icechunk: writing %s: %w", what, err)
		}
		return nil
	}
	manifests := slices.DeleteFunc(slices.Clone(plan.manifests), func(m *manifestFile) bool { return m.stored })
	n := len(manifests)
	next, stop := ahead(ctx, n+1, r.requests(), r.aheadBytes(), func(i int) int64 {
		if i == n {
			return int64(len(plan.txLog))
		}
		return int64(len(manifests[i].data))
	}, func(ctx context.Context, i int) (struct{}, error) {
		if i == n {
			return struct{}{}, put(r.req(ctx), "transaction log", "transactions/"+plan.id.String(), fileTypeTransactionLog, plan.txLog)
		}
		m := manifests[i]
		err := put(r.reqArray(ctx, m.path), "manifest", manifestsPrefix+m.id.String(), fileTypeManifest, m.data)
		m.stored = err == nil
		return struct{}{}, err
	})
	defer stop()
	for range n + 1 {
		if _, err := next(); err != nil {
			return err
		}
	}
	return put(r.req(ctx), "snapshot", snapshotsPrefix+plan.id.String(), fileTypeSnapshot, plan.snapshot)
}

// buildCommit computes the files of a commit applying the session's changes
// on top of base, rewriting every manifest when rewrite is set. It fails
// with a *ConflictError if base contradicts the changes (which only happens
// when rebasing). arrays holds, by node, what the attempts at this commit have
// made for the arrays that change.
func (s *Session) buildCommit(ctx context.Context, base *Snapshot, message string, metadata []rawMetadataItem, rewrite bool, arrays map[NodeID]*arraySplits) (*commitPlan, error) {
	cs := s.cs
	baseNodes, err := base.Nodes()
	if err != nil {
		return nil, err
	}
	byPath := make(map[string]*Node, len(baseNodes))
	byID := make(map[NodeID]*Node, len(baseNodes))
	for _, n := range baseNodes {
		byPath[n.Path], byID[n.ID] = n, n
	}
	conflict := func(reason string) error {
		return &ConflictError{Branch: s.branch, Expected: s.id, Actual: base.ID(), Reason: reason}
	}
	for id, n := range cs.deleted {
		if bn, ok := byID[id]; !ok || bn.Path != n.Path {
			return nil, conflict(fmt.Sprintf("deleted node %s no longer exists", n.Path))
		}
	}
	for id := range cs.updatedGroups {
		if bn, ok := byID[id]; !ok || bn.Type != GroupNode {
			return nil, conflict("an updated group no longer exists")
		}
	}
	for id := range cs.updatedArrays {
		if bn, ok := byID[id]; !ok || bn.Type != ArrayNode {
			return nil, conflict("an updated array no longer exists")
		}
	}
	isNew := map[NodeID]bool{}
	for path, n := range cs.newNodes {
		isNew[n.ID] = true
		if bn, ok := byPath[path]; ok {
			if _, deleted := cs.deleted[bn.ID]; !deleted {
				return nil, conflict(fmt.Sprintf("a node already exists at %s", path))
			}
		}
	}
	for id := range cs.chunks {
		if _, ok := byID[id]; !ok && !isNew[id] {
			return nil, conflict("an array with chunk changes no longer exists")
		}
	}

	// Final node list.
	var nodes []*Node
	for _, bn := range baseNodes {
		if n, err := cs.overlay(bn); err == nil {
			nodes = append(nodes, n)
		}
	}
	nodes = slices.AppendSeq(nodes, maps.Values(cs.newNodes))
	sort.Slice(nodes, func(i, j int) bool { return nodes[i].Path < nodes[j].Path })

	// New nodes need valid parents when rebasing. As upstream's
	// NewNodeInInvalidGroup, no ancestor may be an array in the snapshot
	// rebased onto, whatever this session did to it; a session that is not
	// rebasing commits nodes below an array, as upstream's store creates
	// them. And an ancestor that existed when the session started must not
	// have been deleted (or replaced) by a concurrent commit.
	rebasing := base != s.snap
	for path := range cs.newNodes {
		for _, anc := range ancestors(path) {
			bn, inBase := byPath[anc]
			if inBase && rebasing && bn.Type != GroupNode {
				return nil, conflict(fmt.Sprintf("cannot create %s: %s is an array", path, anc))
			}
			if !rebasing {
				continue
			}
			if on, err := s.snap.Node(anc); err == nil {
				if _, deletedByUs := cs.deleted[on.ID]; !deletedByUs && (!inBase || bn.ID != on.ID) {
					return nil, conflict(fmt.Sprintf("cannot create %s: %s was deleted", path, anc))
				}
			}
		}
	}
	// The other way round, a node this session deleted must not have gained
	// a descendant in a concurrent commit, which committing the delete would
	// leave without its parent. Upstream's ConflictDetector misses both.
	// Deleting a node deletes every node below it that the session sees, so
	// a node of the snapshot rebased onto that is below a deleted node but
	// not deleted itself is new.
	if rebasing && len(cs.deleted) > 0 {
		deletedPaths := make(map[string]bool, len(cs.deleted))
		for _, n := range cs.deleted {
			deletedPaths[n.Path] = true
		}
		for _, bn := range baseNodes {
			if _, deleted := cs.deleted[bn.ID]; deleted {
				continue
			}
			for _, anc := range ancestors(bn.Path) {
				if deletedPaths[anc] {
					return nil, conflict(fmt.Sprintf("cannot delete %s: a concurrent commit created %s", anc, bn.Path))
				}
			}
		}
	}

	// Manifests: as upstream, arrays without chunk changes or a new zarr.json
	// keep theirs, and the others are written split by split (splitManifests).
	baseFiles, err := base.ManifestFiles()
	if err != nil {
		return nil, err
	}
	fileInfo := make(map[ManifestID]ManifestFileInfo, len(baseFiles))
	for _, f := range baseFiles {
		fileInfo[f.ID] = f
	}
	plan := &commitPlan{id: randomID12()}
	var files []ManifestFileInfo
	seenFile := map[ManifestID]bool{}
	// keep carries a base manifest over to the new snapshot as is.
	keep := func(mr ManifestRef) error {
		fi, ok := fileInfo[mr.ID]
		if !ok {
			return fmt.Errorf("%w: snapshot lacks info for manifest %s", ErrFormat, mr.ID)
		}
		if !seenFile[mr.ID] {
			seenFile[mr.ID] = true
			files = append(files, fi)
		}
		return nil
	}
	// use adds a new manifest to the snapshot. Its extents are the box around
	// its chunks, as upstream writes them.
	use := func(m *manifestFile) ManifestRef {
		plan.manifests = append(plan.manifests, m)
		files = append(files, ManifestFileInfo{ID: m.id, SizeBytes: uint64(len(m.data)), NumChunkRefs: uint32(m.refs)})
		return ManifestRef{ID: m.id, Extents: m.extents}
	}
	// The manifests to read for the arrays that change. They are read ahead, in
	// the order in which splitManifests takes them.
	type staleManifest struct {
		id   ManifestID
		path string
	}
	var stale []staleManifest
	for _, n := range nodes {
		if n.Type != ArrayNode {
			continue
		}
		edits := cs.chunks[n.ID]
		if _, updated := cs.updatedArrays[n.ID]; !updated && len(edits) == 0 && !rewrite {
			continue
		}
		size, err := splitSizes(s.config, n)
		if err != nil {
			return nil, err
		}
		splits := manifestSplits{size: size, shape: n.Array.Shape}
		as := arrays[n.ID]
		if as == nil || !as.equal(splits) {
			as = splitArray(n, splits, edits, rewrite)
			arrays[n.ID] = as
		}
		as.onto(n.Array)
		for _, mr := range n.Array.Manifests {
			if as.reads(mr) {
				stale = append(stale, staleManifest{mr.ID, n.Path})
			}
		}
	}
	next, stop := ahead(ctx, len(stale), s.repo.requests(), s.repo.aheadBytes(), func(i int) int64 {
		return int64(min(fileInfo[stale[i].id].SizeBytes, math.MaxInt64))
	}, func(ctx context.Context, i int) (*Manifest, error) {
		return s.repo.manifest(s.repo.reqArray(ctx, stale[i].path), stale[i].id)
	})
	defer stop()
	for i, n := range nodes {
		if n.Type != ArrayNode {
			continue
		}
		a := n.Array
		as := arrays[n.ID]
		if as == nil {
			for _, mr := range a.Manifests {
				if err := keep(mr); err != nil {
					return nil, err
				}
			}
			continue
		}
		refs, err := as.splitManifests(n, next, keep, use)
		if err != nil {
			return nil, err
		}
		sort.Slice(refs, func(i, j int) bool { return compareExtents(refs[i].Extents, refs[j].Extents) < 0 })
		// A copy: n belongs to the base snapshot or to the session.
		c, ca := *n, *a
		ca.Manifests = refs
		c.Array = &ca
		nodes[i] = &c
	}

	// Snapshot timestamps must increase along the history: a snapshot is
	// dated one microsecond after its parent if the clock has not moved past
	// the parent, as upstream's timestamp_after does since 2.4.2.
	now := time.Now()
	plan.flushedAt = uint64(now.UnixMicro())
	if parent := uint64(base.FlushedAt().UnixMicro()); plan.flushedAt <= parent {
		// The parent claims to be from the future (a writer with a fast
		// clock): follow it only within the clock-skew allowance. Upstream
		// refuses the same commit when it finds that the snapshot's date
		// differs from the object store's clock by too much, but only after
		// writing the snapshot.
		if time.UnixMicro(int64(parent)).Sub(now) > maxClockSkew {
			return nil, fmt.Errorf("%w: the parent snapshot is dated %s", ErrClockSkew, base.FlushedAt().Format(time.RFC3339))
		}
		plan.flushedAt = parent + 1
	}
	if plan.snapshot, err = encodeSnapshot(&snapshotSpec{
		id: plan.id, flushedAt: plan.flushedAt, message: message, metadata: metadata,
		manifestFiles: files, nodes: nodes,
	}); err != nil {
		return nil, err
	}
	if plan.parsed, err = parseSnapshot(plan.snapshot, 0); err != nil {
		return nil, fmt.Errorf("icechunk: new snapshot does not decode: %w", err)
	}

	tx := &txLog{
		id:            plan.id,
		updatedGroups: slices.Collect(maps.Keys(cs.updatedGroups)),
		updatedArrays: slices.Collect(maps.Keys(cs.updatedArrays)),
		updatedChunks: map[NodeID][][]uint32{},
	}
	for _, n := range cs.newNodes {
		if n.Type == GroupNode {
			tx.newGroups = append(tx.newGroups, n.ID)
		} else {
			tx.newArrays = append(tx.newArrays, n.ID)
		}
	}
	for id, n := range cs.deleted {
		if n.Type == GroupNode {
			tx.deletedGroups = append(tx.deletedGroups, id)
		} else {
			tx.deletedArrays = append(tx.deletedArrays, id)
		}
	}
	for id, edits := range cs.chunks {
		for _, e := range edits {
			tx.updatedChunks[id] = append(tx.updatedChunks[id], e.coords)
		}
	}
	if plan.txLog, err = encodeTxLog(tx); err != nil {
		return nil, err
	}
	return plan, nil
}

// ---------------------------------------------------------------------------
// Manifest splitting

// manifestSplits divides an array's chunk grid into the regions upstream
// writes separate manifests for (its ManifestSplits): along dimension d,
// runs of size[d] chunks, the last one ending with the grid (size 0: the
// dimension is not split).
type manifestSplits struct {
	size  []uint32
	shape []DimensionShape
}

func (ms manifestSplits) equal(other manifestSplits) bool {
	return slices.Equal(ms.size, other.size) && slices.Equal(ms.shape, other.shape)
}

func (ms manifestSplits) index(d int, c uint32) uint32 {
	if ms.size[d] == 0 {
		return 0
	}
	return c / ms.size[d]
}

// appendKey appends the key of the split holding chunk coords to b: the
// coordsKey of its indices.
func (ms manifestSplits) appendKey(b []byte, coords []uint32) []byte {
	for d, c := range coords {
		b = binary.BigEndian.AppendUint32(b, ms.index(d, c))
	}
	return b
}

// within returns the key of the split holding all of extents, if one does.
// That is upstream's complete overlap of a manifest with a split: empty
// extents cover the whole grid, and so are within a split only of an array
// without dimensions, and extents reaching beyond the grid within none.
func (ms manifestSplits) within(extents []ChunkRange) (string, bool) {
	if len(extents) != len(ms.shape) {
		return "", false
	}
	idx := make([]uint32, len(extents))
	for d, r := range extents {
		if r.To <= r.From || r.To > ms.shape[d].NumChunks || ms.index(d, r.From) != ms.index(d, r.To-1) {
			return "", false
		}
		idx[d] = ms.index(d, r.From)
	}
	return coordsKey(idx), true
}

// arraySplits are the splits of an array that the commit changes or rewrites,
// with its edits and its new manifests. A commit that has to rebase makes
// another attempt, from the manifests that the array has in the snapshot that it
// rebases onto. The edits are still the same, so a new manifest is used again if
// the ones that it was made from are still there (see onto).
type arraySplits struct {
	manifestSplits
	rewrite bool
	edits   map[string]chunkEntry
	dirty   map[string]bool // the splits with an edit

	// The new manifests: of the splits written anew, and of the parts that the
	// manifests across splits have in clean ones.
	merged map[string]*mergedManifest
	parts  []*manifestFile
	// Which manifests the array has now across splits, and inside each split that
	// is written anew (see appendManifestRef).
	across []byte
	inside map[string][]byte
	// What is left to make: the manifests of these splits, which hold their edits
	// already, and whether parts is.
	left      map[string]*newManifest
	partsLeft bool
}

// mergedManifest is the new manifest of a split that is written anew, nil if no
// chunk is left there, and which manifests inside the split it was made from.
type mergedManifest struct {
	file *manifestFile
	from []byte
}

// splitArray returns the splits of array n with its edits.
func splitArray(n *Node, splits manifestSplits, edits map[string]chunkEntry, rewrite bool) *arraySplits {
	as := &arraySplits{manifestSplits: splits, rewrite: rewrite, edits: edits, dirty: map[string]bool{}}
	as.listEdits(n.Array)
	for k := range as.left {
		as.dirty[k] = true
	}
	return as
}

// listEdits sets left to the splits with an edit that have no new manifest yet.
// The lists take memory, so they are there only until the manifests are made.
func (as *arraySplits) listEdits(a *ArrayInfo) {
	as.left = map[string]*newManifest{}
	var key []byte
	for _, e := range as.edits {
		if !a.validChunkCoord(e.coords) {
			continue
		}
		key = as.appendKey(key[:0], e.coords)
		if as.merged[string(key)] != nil {
			continue
		}
		nm := as.left[string(key)]
		if nm == nil { // or each edit allocates a string
			nm = &newManifest{}
			as.left[string(key)] = nm
		}
		if e.ref != nil {
			nm.edits = append(nm.edits, e)
		}
	}
}

// isDirty reports whether the chunks of split k go to one new manifest.
func (as *arraySplits) isDirty(k string) bool { return as.rewrite || as.dirty[k] }

// keeps reports whether a manifest of the array stays as it is: it lies within
// a split that stays clean.
func (as *arraySplits) keeps(mr ManifestRef) bool {
	k, ok := as.within(mr.Extents)
	return ok && !as.isDirty(k)
}

// onto prepares for an attempt on a snapshot in which the array is a. It drops
// those new manifests that may come out differently now: the one of a split takes
// refs from the manifests inside the split and from any across splits, and each
// of parts from one across splits. It looks at splits with edits only, because a
// rewrite, which makes others anew too, never rebases.
func (as *arraySplits) onto(a *ArrayInfo) {
	var across []byte
	inside := map[string][]byte{}
	for _, mr := range a.Manifests {
		if k, ok := as.within(mr.Extents); !ok {
			across = appendManifestRef(across, mr)
		} else if as.isDirty(k) {
			inside[k] = appendManifestRef(inside[k], mr)
		}
	}
	if as.merged == nil || !bytes.Equal(as.across, across) {
		as.merged, as.parts, as.partsLeft = map[string]*mergedManifest{}, nil, true
	}
	as.across, as.inside = across, inside
	missing := false
	for k := range as.dirty {
		if m := as.merged[k]; m == nil || !bytes.Equal(m.from, inside[k]) {
			delete(as.merged, k)
			missing = true
		}
	}
	if missing && len(as.left) == 0 { // the first attempt has them from splitArray
		as.listEdits(a)
	}
}

// appendManifestRef appends to b what tells mr from any other manifest: files
// never change, so that is its id, and its extents.
func appendManifestRef(b []byte, mr ManifestRef) []byte {
	b = append(b, mr.ID[:]...)
	b = binary.BigEndian.AppendUint32(b, uint32(len(mr.Extents)))
	for _, r := range mr.Extents {
		b = binary.BigEndian.AppendUint32(binary.BigEndian.AppendUint32(b, r.From), r.To)
	}
	return b
}

// reads reports whether the new manifests that are left to make take refs from
// a manifest of the array.
func (as *arraySplits) reads(mr ManifestRef) bool {
	if k, ok := as.within(mr.Extents); ok {
		return as.isDirty(k) && as.merged[k] == nil
	}
	return as.partsLeft || len(as.left) > 0
}

// splitManifests returns the manifests of array n, which the commit changes
// or rewrites, as upstream's flush_existing_node writes them: split by
// split of its new shape, the chunks of a split go to one new manifest when
// the commit edits one of them, or when rewrite is set. A split that stays
// clean keeps each of the array's manifests that lies within it (calling
// keep), and gets a new manifest for the part of each other manifest that
// it holds. next returns the manifests that reads asks for, one after the
// other. use is called with each new manifest, also of an earlier attempt.
func (as *arraySplits) splitManifests(n *Node, next func() (*Manifest, error),
	keep func(ManifestRef) error, use func(*manifestFile) ManifestRef) ([]ManifestRef, error) {
	// The part of manifest i in a clean split k.
	type part struct {
		split    string
		manifest int
	}
	parts := map[part]*newManifest{}
	var refs []ManifestRef
	for i, mr := range n.Array.Manifests {
		if as.keeps(mr) {
			if err := keep(mr); err != nil {
				return nil, err
			}
			refs = append(refs, mr)
		}
		if !as.reads(mr) {
			continue
		}
		m, err := next()
		if err != nil {
			return nil, err
		}
		runs, err := as.splitRefs(m, n, mr)
		if err != nil {
			return nil, err
		}
		for k, run := range runs {
			switch {
			case !as.isDirty(k):
				if as.partsLeft {
					parts[part{k, i}] = &newManifest{runs: []*refRun{run}}
				}
			case as.left[k] != nil:
				as.left[k].runs = append(as.left[k].runs, run)
			case as.merged[k] == nil: // of a rewrite
				as.left[k] = &newManifest{runs: []*refRun{run}}
			}
		}
	}
	for _, k := range slices.Sorted(maps.Keys(as.left)) {
		file, err := as.left[k].file(n)
		if err != nil {
			return nil, err
		}
		as.merged[k] = &mergedManifest{file: file, from: as.inside[k]}
		delete(as.left, k)
	}
	for _, p := range slices.SortedFunc(maps.Keys(parts), func(x, y part) int {
		return cmp.Or(strings.Compare(x.split, y.split), cmp.Compare(x.manifest, y.manifest))
	}) {
		file, err := parts[p].file(n)
		if err != nil {
			return nil, err
		}
		as.parts = append(as.parts, file)
	}
	as.partsLeft = false
	for _, k := range slices.Sorted(maps.Keys(as.merged)) {
		if file := as.merged[k].file; file != nil {
			refs = append(refs, use(file))
		}
	}
	for _, file := range as.parts {
		refs = append(refs, use(file))
	}
	return refs, nil
}

// splitRefs returns the refs of array n in manifest m, which mr points at, by
// the split that they are in. Those of chunks that the session changed, or that
// are outside the array's shape, are left out.
func (as *arraySplits) splitRefs(m *Manifest, n *Node, mr ManifestRef) (runs map[string]*refRun, err error) {
	defer recoverFormat(&err)
	runs = map[string]*refRun{}
	am, ok := m.arrayManifest(n.ID)
	if !ok {
		return runs, nil
	}
	var cr fbs.ChunkRef
	var coords, last []uint32
	var key, split []byte
	var run *refRun // of the last ref that was not left out, whose split is split
	sorted := true
	for i := range vecLen(am.RefsLength(), m.buf) {
		am.Refs(&cr, i)
		coords, last = appendIndex(last[:0], &cr), coords
		sorted = sorted && (i == 0 || compareCoords(last, coords) < 0)
		if !mr.contains(coords) || !n.Array.validChunkCoord(coords) {
			continue
		}
		if len(as.edits) > 0 {
			key = appendCoordsKey(key[:0], coords)
			if _, edited := as.edits[string(key)]; edited {
				continue
			}
		}
		if key = as.appendKey(key[:0], coords); run == nil || !bytes.Equal(key, split) {
			split = append(split[:0], key...)
			if run = runs[string(split)]; run == nil {
				run = &refRun{m: m, am: am}
				runs[string(split)] = run
			}
		}
		run.refs = append(run.refs, int32(i))
	}
	if !sorted { // no writer does that, and lookups may miss such a ref
		for _, run := range runs {
			run.sort()
		}
	}
	return runs, nil
}

// compareExtents orders manifest refs by their extents.
func compareExtents(a, b []ChunkRange) int {
	return slices.CompareFunc(a, b, func(x, y ChunkRange) int {
		return cmp.Or(cmp.Compare(x.From, y.From), cmp.Compare(x.To, y.To))
	})
}

// splitSizes returns, per dimension, how many chunks each manifest of array
// n covers under the manifest.splitting entry of config, a stored
// repository config (0: not split). As upstream's get_split_sizes, every
// rule of split_sizes whose array condition matches applies, in order: a
// dimension takes its size from the first condition matching it in the
// first such rule that has one. Patterns match anywhere in the path, name
// or dimension name. As upstream, which cannot split by 0 chunks, a size of
// 0 for a dimension fails.
func splitSizes(config any, n *Node) ([]uint32, error) {
	sizes := make([]uint32, len(n.Array.Shape))
	matched := make([]bool, len(sizes))
	rules, _ := storedSplittingRules(config)
	for _, rule := range rules {
		pair, _ := rule.([]any)
		if len(pair) != 2 || !arrayConditionMatches(pair[0], n.Path) {
			continue
		}
		dims, _ := pair[1].([]any)
		for d := range sizes {
			if matched[d] {
				continue
			}
			name := ""
			if d < len(n.Array.DimensionNames) {
				name = n.Array.DimensionNames[d]
			}
			for _, dc := range dims {
				m, _ := dc.(map[string]any)
				if !dimConditionMatches(m["condition"], d, name) {
					continue
				}
				k, ok := configInt(m["num_chunks"])
				if ok && k == 0 {
					return nil, fmt.Errorf("%w: the manifest splitting config splits %s into runs of 0 chunks along dimension %d", ErrInvalidConfig, n.Path, d)
				}
				if ok && k > 0 && k < math.MaxUint32 {
					sizes[d] = uint32(k)
				}
				matched[d] = true
				break
			}
		}
	}
	return sizes, nil
}

// storedSplittingRules returns the split_sizes of a stored config.
func storedSplittingRules(config any) ([]any, bool) {
	splitting, _ := storedSplitting(config).(map[string]any)
	rules, ok := splitting["split_sizes"].([]any)
	return rules, ok
}

func configInt(v any) (int64, bool) {
	switch x := v.(type) {
	case int64:
		return x, true
	case uint64:
		return int64(min(x, math.MaxInt64)), true
	case float64:
		return int64(x), true
	}
	return 0, false
}

// matchesPattern reports whether the regular expression pattern matches s
// anywhere. As upstream, a pattern that does not compile matches nothing.
func matchesPattern(pattern, s string) bool {
	re, err := regexp.Compile(pattern)
	return err == nil && re.MatchString(s)
}

// arrayConditionMatches evaluates a stored ManifestSplitCondition:
// "any_array", {"path_matches": {"regex": ...}}, {"name_matches": ...},
// {"and": [...]} or {"or": [...]}.
func arrayConditionMatches(c any, path string) bool {
	if s, ok := c.(string); ok {
		return s == "any_array"
	}
	m, _ := c.(map[string]any)
	regex := func(v any) string {
		spec, _ := v.(map[string]any)
		pattern, _ := spec["regex"].(string)
		return pattern
	}
	for k, v := range m {
		switch k {
		case "path_matches":
			return matchesPattern(regex(v), path)
		case "name_matches":
			return matchesPattern(regex(v), path[strings.LastIndexByte(path, '/')+1:])
		case "and", "or":
			list, _ := v.([]any)
			for _, sub := range list {
				if arrayConditionMatches(sub, path) == (k == "or") {
					return k == "or"
				}
			}
			return k == "and"
		}
	}
	return false
}

// dimConditionMatches evaluates a stored ManifestSplitDimCondition: "Any",
// {"Axis": i} or {"DimensionName": pattern}, which a dimension without a
// name does not match.
func dimConditionMatches(c any, axis int, name string) bool {
	if s, ok := c.(string); ok {
		return s == "Any"
	}
	m, _ := c.(map[string]any)
	if v, ok := m["Axis"]; ok {
		i, ok := configInt(v)
		return ok && i == int64(axis)
	}
	if v, ok := m["DimensionName"]; ok {
		pattern, _ := v.(string)
		return name != "" && matchesPattern(pattern, name)
	}
	return false
}

// ancestors returns the proper ancestors of an absolute path, root first.
func ancestors(path string) []string {
	if path == "/" {
		return nil
	}
	out := []string{"/"}
	for i := 1; i < len(path); i++ {
		if path[i] == '/' {
			out = append(out, path[:i])
		}
	}
	return out
}

// checkRebase verifies that the commits between base and the new tip did
// not touch what this session changed, using their transaction logs. As
// upstream, it refuses to when the rebase feature flag is disabled.
func (s *Session) checkRebase(ctx context.Context, base, tip SnapshotID) error {
	raw, err := s.repo.getMetadata(s.repo.repoInfoReq(ctx), repoInfoPath)
	if err != nil {
		return err
	}
	doc, err := parseRepoDoc(raw, s.repo.opts.MaxMetadataSize)
	if err != nil {
		s.repo.repoInfoRead.Reset()
		return err
	}
	if err := doc.featureFlags().require(requiredFlag{featureRebase, "rebase session"}); err != nil {
		return err
	}
	conflict := func(reason string) error {
		return &ConflictError{Branch: s.branch, Expected: base, Actual: tip, Reason: reason}
	}
	// Transaction logs to check: each commit between base and tip, preceded
	// by the logs of expired ancestors folded into it (spec 2.1:
	// pruned_ancestor_tx_logs is part of a snapshot's history).
	var between []SnapshotID
	for id, steps := tip, 0; id != base; steps++ {
		i, ok := doc.snapshotIndex(id)
		// More steps than snapshots means the parents form a cycle.
		if !ok || doc.snapshots[i].parent == nil || steps >= len(doc.snapshots) {
			return conflict("the session's base snapshot is not an ancestor of the branch tip")
		}
		between = append(between, id)
		between = append(between, doc.snapshots[i].pruned...)
		id = *doc.snapshots[i].parent
	}
	// touched reports whether this session deleted node n or updated its metadata.
	touched := func(n NodeID) bool {
		_, deleted := s.cs.deleted[n]
		_, group := s.cs.updatedGroups[n]
		_, array := s.cs.updatedArrays[n]
		return deleted || group || array
	}
	next, stop := ahead(ctx, len(between), s.repo.requests(), 0, unknownSize, func(ctx context.Context, i int) ([]byte, error) {
		return s.repo.getMetadata(s.repo.req(ctx), "transactions/"+between[i].String())
	})
	defer stop()
	for _, id := range between {
		raw, err := next()
		if isNotFound(err) {
			return conflict(fmt.Sprintf("the transaction log of commit %s is missing", id))
		}
		if err != nil {
			return fmt.Errorf("icechunk: rebasing: reading transaction log of %s: %w", id, err)
		}
		tx, err := parseTxLog(raw, s.repo.opts.MaxMetadataSize)
		if err != nil {
			return err
		}
		if len(tx.moved) > 0 {
			return conflict(fmt.Sprintf("commit %s moved nodes", id))
		}
		for _, list := range [][]NodeID{tx.updatedGroups, tx.updatedArrays, tx.deletedGroups, tx.deletedArrays} {
			for _, n := range list {
				if touched(n) {
					return conflict(fmt.Sprintf("commit %s changed or deleted a node this session changed", id))
				}
				if _, ok := s.cs.chunks[n]; ok {
					return conflict(fmt.Sprintf("commit %s changed or deleted an array this session wrote chunks to", id))
				}
			}
		}
		for n, coords := range tx.updatedChunks {
			if touched(n) {
				return conflict(fmt.Sprintf("commit %s wrote chunks of a node this session changed", id))
			}
			ours := s.cs.chunks[n]
			for _, c := range coords {
				if _, clash := ours[coordsKey(c)]; clash {
					return conflict(fmt.Sprintf("commit %s wrote chunk %v that this session also wrote", id, c))
				}
			}
		}
	}
	return nil
}

// ---------------------------------------------------------------------------
// Branches and tags

func (r *Repository) refUpdate(ctx context.Context, f func(doc *repoDoc) (docUpdate, error)) error {
	return r.updateRepo(ctx, func(doc *repoDoc, backup string, now time.Time) error {
		u, err := f(doc)
		if err != nil {
			return err
		}
		u.updatedAt = doc.nextUpdateTime(now)
		doc.pushUpdate(u, backup, doc.updatesLimit())
		return nil
	})
}

func checkSnapshot(doc *repoDoc, id SnapshotID) error {
	if _, ok := doc.snapshotIndex(id); !ok {
		return fmt.Errorf("%w: %s", ErrSnapshotNotFound, id)
	}
	return nil
}

// CreateBranch creates a branch pointing at snapshot id.
func (r *Repository) CreateBranch(ctx context.Context, name string, id SnapshotID) error {
	if err := r.validRefName(name); err != nil {
		return err
	}
	if err := checkUTF8("branch name", name); err != nil {
		return err
	}
	return r.refUpdate(ctx, func(doc *repoDoc) (docUpdate, error) {
		if err := doc.featureFlags().require(requiredFlag{featureCreateBranch, "branch creation"}); err != nil {
			return docUpdate{}, err
		}
		if _, exists := doc.branches[name]; exists {
			return docUpdate{}, fmt.Errorf("%w: branch %s", ErrAlreadyExists, name)
		}
		if err := checkSnapshot(doc, id); err != nil {
			return docUpdate{}, err
		}
		doc.branches[name] = id
		return docUpdate{typ: fbs.UpdateTypeBranchCreatedUpdate, name: name}, nil
	})
}

// ResetBranch points an existing branch at snapshot id, wherever the branch
// is, so a commit made on it since the caller last read it leaves its
// history. ResetBranchFrom resets only a branch that has not moved.
func (r *Repository) ResetBranch(ctx context.Context, name string, id SnapshotID) error {
	return r.resetBranch(ctx, name, id, nil)
}

// ResetBranchFrom is ResetBranch, made only if the branch is at snapshot
// from, as upstream's reset_branch(branch, snapshot_id, from_snapshot_id).
// If the branch is elsewhere, it fails with a *ConflictError (errors.Is
// ErrConflict) whose Expected is from and Actual is the branch's snapshot,
// and leaves the branch and the repo info file as they were. The branch is
// checked in the repo info file that the reset replaces, so a commit that
// lands while it runs is never dropped.
func (r *Repository) ResetBranchFrom(ctx context.Context, name string, id, from SnapshotID) error {
	return r.resetBranch(ctx, name, id, &from)
}

// resetBranch checks, as upstream, the feature flag, then that the branch
// exists, then where it is (if from is set), then that id exists.
func (r *Repository) resetBranch(ctx context.Context, name string, id SnapshotID, from *SnapshotID) error {
	return r.refUpdate(ctx, func(doc *repoDoc) (docUpdate, error) {
		if err := doc.featureFlags().require(requiredFlag{featureResetBranch, "branch reset"}); err != nil {
			return docUpdate{}, err
		}
		prev, exists := doc.branches[name]
		if !exists {
			return docUpdate{}, fmt.Errorf("%w: branch %s", ErrRefNotFound, name)
		}
		if from != nil && prev != *from {
			return docUpdate{}, &ConflictError{Branch: name, Expected: *from, Actual: prev}
		}
		if err := checkSnapshot(doc, id); err != nil {
			return docUpdate{}, err
		}
		doc.branches[name] = id
		return docUpdate{typ: fbs.UpdateTypeBranchResetUpdate, name: name, prevSnap: prev}, nil
	})
}

// DeleteBranch deletes a branch. The main branch cannot be deleted.
func (r *Repository) DeleteBranch(ctx context.Context, name string) error {
	if name == "main" {
		return ErrCannotDeleteMain
	}
	return r.refUpdate(ctx, func(doc *repoDoc) (docUpdate, error) {
		if err := doc.featureFlags().require(requiredFlag{featureDeleteBranch, "branch delete"}); err != nil {
			return docUpdate{}, err
		}
		prev, exists := doc.branches[name]
		if !exists {
			return docUpdate{}, fmt.Errorf("%w: branch %s", ErrRefNotFound, name)
		}
		delete(doc.branches, name)
		return docUpdate{typ: fbs.UpdateTypeBranchDeletedUpdate, name: name, prevSnap: prev}, nil
	})
}

// CreateTag creates an immutable tag pointing at snapshot id. Names of
// deleted tags cannot be reused.
func (r *Repository) CreateTag(ctx context.Context, name string, id SnapshotID) error {
	if err := r.validRefName(name); err != nil {
		return err
	}
	if err := checkUTF8("tag name", name); err != nil {
		return err
	}
	return r.refUpdate(ctx, func(doc *repoDoc) (docUpdate, error) {
		if err := doc.featureFlags().require(requiredFlag{featureCreateTag, "tag creation"}); err != nil {
			return docUpdate{}, err
		}
		if _, exists := doc.tags[name]; exists {
			return docUpdate{}, fmt.Errorf("%w: tag %s", ErrAlreadyExists, name)
		}
		if slices.Contains(doc.deletedTags, name) {
			return docUpdate{}, fmt.Errorf("%w: tag %s was deleted and its name cannot be reused", ErrAlreadyExists, name)
		}
		if err := checkSnapshot(doc, id); err != nil {
			return docUpdate{}, err
		}
		doc.tags[name] = id
		return docUpdate{typ: fbs.UpdateTypeTagCreatedUpdate, name: name}, nil
	})
}

// DeleteTag deletes a tag; its name can never be used again.
func (r *Repository) DeleteTag(ctx context.Context, name string) error {
	return r.refUpdate(ctx, func(doc *repoDoc) (docUpdate, error) {
		if err := doc.featureFlags().require(requiredFlag{featureDeleteTag, "tag delete"}); err != nil {
			return docUpdate{}, err
		}
		prev, exists := doc.tags[name]
		if !exists {
			return docUpdate{}, fmt.Errorf("%w: tag %s", ErrRefNotFound, name)
		}
		delete(doc.tags, name)
		doc.deletedTags = append(doc.deletedTags, name)
		return docUpdate{typ: fbs.UpdateTypeTagDeletedUpdate, name: name, prevSnap: prev}, nil
	})
}

package icechunk

import (
	"context"
	"errors"
	"slices"
	"strconv"
	"strings"
	"testing"
	"time"

	"github.com/solomonsealed/icechunk-go/internal/fbs"
	"github.com/solomonsealed/icechunk-go/storage"
)

// The feature flag tests set flags by rewriting the repo info file, as this
// module has no operation that sets them (icechunk-python does:
// Repository.set_feature_flag). testdata/writer has the same refusals
// recorded from icechunk-python; these tests add what its outcomes do not
// show: the messages, what a refused commit leaves in the store, and flags
// that change while a commit is under way.

// flagArray is a zarr.json for an uncompressed int32 array of 2-element chunks.
func flagArray(size int) []byte {
	return []byte(`{"zarr_format":3,"node_type":"array","shape":[` + strconv.Itoa(size) + `],"data_type":"int32",
		"chunk_grid":{"name":"regular","configuration":{"chunk_shape":[2]}},
		"chunk_key_encoding":{"name":"default","configuration":{"separator":"/"}},
		"fill_value":0,"codecs":[{"name":"bytes","configuration":{"endian":"little"}}],"attributes":{}}`)
}

// flagRepo returns a repository in memory whose main branch has one commit:
// the root group, the group /g and the array /x (8 elements in 4 chunks) with
// its first chunk written.
func flagRepo(t *testing.T) (*Repository, *storage.Memory, SnapshotID) {
	t.Helper()
	ctx := context.Background()
	st := storage.NewMemory(nil)
	r, err := Create(ctx, st, nil)
	if err != nil {
		t.Fatal(err)
	}
	s := flagSession(t, r)
	for _, err := range []error{
		s.CreateGroup(ctx, "/", nil),
		s.CreateGroup(ctx, "/g", nil),
		s.SetMetadata(ctx, "/x", flagArray(8)),
		s.SetChunk(ctx, "/x", []uint32{0}, make([]byte, 8)),
	} {
		if err != nil {
			t.Fatal(err)
		}
	}
	c1, err := s.Commit(ctx, "c1", nil)
	if err != nil {
		t.Fatal(err)
	}
	return r, st, c1
}

func flagSession(t *testing.T, r *Repository) *Session {
	t.Helper()
	s, err := r.WritableSession(context.Background(), "main")
	if err != nil {
		t.Fatal(err)
	}
	return s
}

// setFlags replaces the repository's explicit flag settings.
func setFlags(t *testing.T, r *Repository, enabled, disabled []uint16) {
	t.Helper()
	if err := r.updateRepo(context.Background(), func(doc *repoDoc, _ string, _ time.Time) error {
		doc.enabledFlags, doc.hasEnabledFlags = slices.Sorted(slices.Values(enabled)), len(enabled) > 0
		doc.disabledFlags, doc.hasDisabledFlags = slices.Sorted(slices.Values(disabled)), len(disabled) > 0
		return nil
	}); err != nil {
		t.Fatal(err)
	}
}

func setReadOnly(t *testing.T, r *Repository) {
	t.Helper()
	if err := r.updateRepo(context.Background(), func(doc *repoDoc, _ string, _ time.Time) error {
		doc.status.availability = fbs.RepoAvailabilityReadOnly
		return nil
	}); err != nil {
		t.Fatal(err)
	}
}

// wantDisabled checks that err is the refusal of operation by flag, with
// upstream's message.
func wantDisabled(t *testing.T, what string, err error, operation, flag string) {
	t.Helper()
	var disabled *FeatureDisabledError
	if !errors.As(err, &disabled) || !errors.Is(err, ErrFeatureDisabled) {
		t.Errorf("%s: %v, want a *FeatureDisabledError for %s", what, err, flag)
		return
	}
	want := "icechunk: " + operation + " is disabled by a feature flag (" + flag + ")"
	if disabled.Flag != flag || disabled.Operation != operation || err.Error() != want {
		t.Errorf("%s: %q, want %q", what, err, want)
	}
}

func listFiles(t *testing.T, st *storage.Memory) []string {
	t.Helper()
	files, err := st.List(context.Background(), "")
	if err != nil {
		t.Fatal(err)
	}
	return files
}

// As upstream's RepoInfo::feature_flag_enabled: a flag in the enabled list is
// on, else one in the disabled list is off, else it is on by default; and
// the first disabled flag of those an operation needs refuses it.
func TestFeatureFlagResolution(t *testing.T) {
	for _, c := range []struct {
		enabled, disabled []uint16
		want              bool
	}{
		{nil, nil, true},
		{nil, []uint16{featureCommit}, false},
		{[]uint16{featureCommit}, nil, true},
		{[]uint16{featureCommit}, []uint16{featureCommit}, true},
		{[]uint16{featureRebase}, []uint16{featureCreateTag, featureCommit}, false},
		{nil, []uint16{featureCreateTag, 9999}, true},
	} {
		if got := (featureFlags{c.enabled, c.disabled}).isEnabled(featureCommit); got != c.want {
			t.Errorf("commit with enabled %v, disabled %v: %v, want %v", c.enabled, c.disabled, got, c.want)
		}
	}
	flags := featureFlags{disabled: []uint16{featureUpdateChunks, featureDeleteNodes}}
	if err := flags.require(requiredFlag{featureCommit, "commit"}, requiredFlag{featureCreateNewNodes, "commit new nodes"}); err != nil {
		t.Errorf("enabled flags refused: %v", err)
	}
	err := flags.require(requiredFlag{featureCommit, "commit"}, requiredFlag{featureDeleteNodes, "commit node delete"},
		requiredFlag{featureUpdateChunks, "commit chunk update"})
	wantDisabled(t, "two disabled flags", err, "commit node delete", "delete_nodes")
	for id, name := range featureFlagNames {
		wantDisabled(t, name, featureFlags{disabled: []uint16{id}}.require(requiredFlag{id, "op"}), "op", name)
	}
}

// Every refusal carries upstream's description of the operation.
func TestFeatureFlagMessages(t *testing.T) {
	ctx := context.Background()
	commitOf := func(edit func(s *Session) error) func(r *Repository, s *Session) error {
		return func(_ *Repository, s *Session) error {
			if err := edit(s); err != nil {
				return err
			}
			_, err := s.Commit(ctx, "refused", nil)
			return err
		}
	}
	for _, c := range []struct {
		flag      uint16
		operation string
		do        func(r *Repository, s *Session) error // s was opened before the flag was disabled
	}{
		{featureCommit, "create writable session", func(r *Repository, _ *Session) error {
			_, err := r.WritableSession(ctx, "main")
			return err
		}},
		{featureCommit, "commit", commitOf(func(s *Session) error { return s.CreateGroup(ctx, "/new", nil) })},
		{featureCreateNewNodes, "commit new nodes", commitOf(func(s *Session) error { return s.CreateGroup(ctx, "/new", nil) })},
		{featureDeleteNodes, "commit node delete", commitOf(func(s *Session) error { return s.DeleteNode(ctx, "/g") })},
		{featureUpdateChunks, "commit chunk update", commitOf(func(s *Session) error {
			return s.SetChunk(ctx, "/x", []uint32{1}, make([]byte, 8))
		})},
		{featureUpdateChunks, "commit chunk update", commitOf(func(s *Session) error { return s.DeleteChunk(ctx, "/x", []uint32{3}) })},
		{featureUpdateChunks, "commit chunk update", commitOf(func(s *Session) error { return s.SetMetadata(ctx, "/x", flagArray(4)) })},
		{featureUpdateArrayMetadata, "commit array metadata update", commitOf(func(s *Session) error {
			return s.SetMetadata(ctx, "/x", flagArray(7)) // still 4 chunks
		})},
		{featureUpdateGroupMetadata, "commit group metadata update", commitOf(func(s *Session) error {
			return s.SetMetadata(ctx, "/g", []byte(`{"zarr_format":3,"node_type":"group","attributes":{"k":1}}`))
		})},
		{featureRebase, "rebase session", func(r *Repository, s *Session) error {
			other := flagSession(t, r)
			if err := other.CreateGroup(ctx, "/other", nil); err != nil {
				return err
			}
			if _, err := other.Commit(ctx, "moves main", nil); err != nil {
				return err
			}
			if err := s.CreateGroup(ctx, "/new", nil); err != nil {
				return err
			}
			_, err := s.Commit(ctx, "refused", &CommitOptions{Rebase: true})
			return err
		}},
		{featureCreateBranch, "branch creation", func(r *Repository, _ *Session) error {
			return r.CreateBranch(ctx, "main", SnapshotID{1}) // neither a new name nor a snapshot
		}},
		{featureResetBranch, "branch reset", func(r *Repository, _ *Session) error { return r.ResetBranch(ctx, "nope", SnapshotID{1}) }},
		{featureResetBranch, "branch reset", func(r *Repository, _ *Session) error {
			return r.ResetBranchFrom(ctx, "main", SnapshotID{1}, SnapshotID{2}) // main is elsewhere, and no snapshot
		}},
		{featureDeleteBranch, "branch delete", func(r *Repository, _ *Session) error { return r.DeleteBranch(ctx, "nope") }},
		{featureCreateTag, "tag creation", func(r *Repository, _ *Session) error { return r.CreateTag(ctx, "t", SnapshotID{1}) }},
		{featureDeleteTag, "tag delete", func(r *Repository, _ *Session) error { return r.DeleteTag(ctx, "nope") }},
	} {
		r, st, c1 := flagRepo(t)
		s := flagSession(t, r)
		setFlags(t, r, nil, []uint16{c.flag})
		before := listFiles(t, st)
		wantDisabled(t, c.operation, c.do(r, s), c.operation, featureFlagNames[c.flag])
		if c.flag == featureRebase {
			continue // the other session committed
		}
		if after := listFiles(t, st); !slices.Equal(before, after) {
			t.Errorf("%s: the refusal changed the files from %v to %v", c.operation, before, after)
		}
		if tip, err := r.LookupBranch(ctx, "main"); err != nil || tip != c1 {
			t.Errorf("%s: main is at %v after the refusal (%v)", c.operation, tip, err)
		}
	}
}

// As upstream: a commit without changes fails for that reason before any
// flag; a disabled flag refuses the commit of a session opened earlier
// before the repository's status does, and before anything is uploaded; a
// new session is refused by the status first. A refused session stays
// usable, and commits once the flag is back.
func TestCommitFlagPrecedence(t *testing.T) {
	ctx := context.Background()
	r, st, c1 := flagRepo(t)
	empty, changed := flagSession(t, r), flagSession(t, r)
	if err := changed.CreateGroup(ctx, "/new", nil); err != nil {
		t.Fatal(err)
	}
	setFlags(t, r, nil, []uint16{featureCommit, featureCreateNewNodes})
	if _, err := empty.Commit(ctx, "empty", nil); !errors.Is(err, ErrNoChanges) {
		t.Errorf("commit without changes: %v, want ErrNoChanges", err)
	}
	_, err := empty.Commit(ctx, "empty", &CommitOptions{AllowEmpty: true})
	wantDisabled(t, "empty commit", err, "commit", "commit")
	_, err = changed.Commit(ctx, "new", nil)
	wantDisabled(t, "commit and new nodes disabled", err, "commit", "commit")

	setReadOnly(t, r)
	before := listFiles(t, st)
	_, err = changed.Commit(ctx, "new", nil)
	wantDisabled(t, "read-only repository", err, "commit", "commit")
	if _, err := r.WritableSession(ctx, "main"); !errors.Is(err, ErrRepositoryNotOnline) {
		t.Errorf("new session on a read-only repository: %v, want ErrRepositoryNotOnline", err)
	}
	if after := listFiles(t, st); !slices.Equal(before, after) {
		t.Errorf("refusals changed the files from %v to %v", before, after)
	}

	// Back online with the flags at their defaults, the same session commits.
	if err := r.updateRepo(ctx, func(doc *repoDoc, _ string, _ time.Time) error { return nil }); !errors.Is(err, ErrRepositoryNotOnline) {
		t.Fatalf("update of a read-only repository: %v", err)
	}
	rewriteRepo(t, st, func(doc *repoDoc) {
		doc.status.availability = fbs.RepoAvailabilityOnline
		doc.disabledFlags, doc.hasDisabledFlags = nil, false
	})
	c2, err := changed.Commit(ctx, "new", nil)
	if err != nil {
		t.Fatalf("commit with the flags back: %v", err)
	}
	if tip, err := r.LookupBranch(ctx, "main"); err != nil || tip != c2 || c2 == c1 {
		t.Errorf("main is at %v (%v), want %v", tip, err, c2)
	}
}

// rewriteRepo edits the repo info file in place, whatever its status.
func rewriteRepo(t *testing.T, st *storage.Memory, edit func(doc *repoDoc)) {
	t.Helper()
	ctx := context.Background()
	raw, err := st.Get(ctx, repoInfoPath, nil)
	if err != nil {
		t.Fatal(err)
	}
	doc, err := parseRepoDoc(raw, 0)
	if err != nil {
		t.Fatal(err)
	}
	edit(doc)
	enc, err := doc.encode()
	if err != nil {
		t.Fatal(err)
	}
	if _, err := st.Put(ctx, repoInfoPath, enc, nil); err != nil {
		t.Fatal(err)
	}
}

// hookStore runs a hook before each Put.
type hookStore struct {
	*storage.Memory
	beforePut func(key string)
}

func (h *hookStore) Put(ctx context.Context, key string, data []byte, opts *storage.PutOptions) (string, error) {
	if h.beforePut != nil {
		h.beforePut(key)
	}
	return h.Memory.Put(ctx, key, data, opts)
}

// As upstream, the repo info update of a commit checks the flags again: a
// flag disabled after the commit's files were uploaded still refuses it.
func TestCommitFlagDisabledDuringCommit(t *testing.T) {
	ctx := context.Background()
	rival, mem, c1 := flagRepo(t)
	st := &hookStore{Memory: mem}
	r, err := Open(ctx, st, nil)
	if err != nil {
		t.Fatal(err)
	}
	s := flagSession(t, r)
	if err := s.CreateGroup(ctx, "/new", nil); err != nil {
		t.Fatal(err)
	}
	uploaded := ""
	st.beforePut = func(key string) {
		if strings.HasPrefix(key, snapshotsPrefix) && uploaded == "" {
			uploaded = key
			setFlags(t, rival, nil, []uint16{featureCreateNewNodes})
		}
	}
	_, err = s.Commit(ctx, "refused", nil)
	wantDisabled(t, "flag disabled after the upload", err, "commit new nodes", "create_new_nodes")
	if uploaded == "" || !slices.Contains(listFiles(t, mem), uploaded) {
		t.Errorf("the commit's snapshot %q was not uploaded before the flag changed", uploaded)
	}
	if tip, err := r.LookupBranch(ctx, "main"); err != nil || tip != c1 {
		t.Errorf("main is at %v after the refusal (%v)", tip, err)
	}
	info, err := r.RepoInfo(ctx)
	if err != nil || len(info.Snapshots) != 2 {
		t.Errorf("the refused commit is registered: %d snapshots (%v)", len(info.Snapshots), err)
	}
}

// As upstream: the rebase flag matters only to a commit that has to rebase,
// and deleting main is refused as such whatever the delete_branch flag.
func TestFlagsOnlyRefuseWhatTheyGuard(t *testing.T) {
	ctx := context.Background()
	r, _, c1 := flagRepo(t)
	setFlags(t, r, nil, []uint16{featureRebase, featureDeleteBranch, featureCreateTag})
	s := flagSession(t, r)
	if err := s.CreateGroup(ctx, "/new", nil); err != nil {
		t.Fatal(err)
	}
	if _, err := s.Commit(ctx, "no rebase needed", &CommitOptions{Rebase: true}); err != nil {
		t.Errorf("commit that asks to rebase without needing to: %v", err)
	}
	if err := r.DeleteBranch(ctx, "main"); !errors.Is(err, ErrCannotDeleteMain) || errors.Is(err, ErrFeatureDisabled) {
		t.Errorf("delete main: %v, want ErrCannotDeleteMain", err)
	}
	if err := r.CreateBranch(ctx, "b", c1); err != nil {
		t.Errorf("create branch: %v", err)
	}
	if err := r.ResetBranch(ctx, "b", InitialSnapshotID); err != nil {
		t.Errorf("reset branch: %v", err)
	}
	// An explicitly enabled flag wins over the disabled list.
	setFlags(t, r, []uint16{featureCreateTag}, []uint16{featureCreateTag, featureDeleteBranch})
	if err := r.CreateTag(ctx, "v1", c1); err != nil {
		t.Errorf("create tag with the flag in both lists: %v", err)
	}
	wantDisabled(t, "delete branch", r.DeleteBranch(ctx, "b"), "branch delete", "delete_branch")
}

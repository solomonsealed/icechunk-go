package icechunk

import (
	"context"
	"errors"
	"fmt"

	"github.com/solomonsealed/icechunk-go/internal/fbs"
	"github.com/solomonsealed/icechunk-go/internal/format"
	"github.com/solomonsealed/icechunk-go/storage"
)

// ErrInvalidConfig means a RepositoryConfig or split rules cannot be stored.
var ErrInvalidConfig = errors.New("icechunk: invalid repository config")

// RepositoryConfig is the persisted configuration of a repository that
// icechunk-go can write: for now, how its manifests are split. The settings
// it leaves out are stored unset, so upstream's defaults apply to them.
type RepositoryConfig struct {
	// ManifestSplitting decides how many chunks each manifest of an array
	// covers, as upstream's ManifestSplittingConfig does. Every rule whose
	// condition matches an array applies, in order: each dimension is split
	// by the first DimSplit matching it in the first of those rules that has
	// one. A dimension that none matches is not split, and without rules no
	// array is.
	ManifestSplitting []SplitRule
}

// SplitRule gives the split sizes of the arrays its condition matches.
type SplitRule struct {
	Arrays ArrayCondition
	Dims   []DimSplit
}

// DimSplit splits the dimensions Dim matches into runs of NumChunks chunks,
// so that each manifest covers at most NumChunks chunks along them.
// NumChunks must be at least 1: upstream cannot write the manifests of an
// array a split size of 0 applies to.
type DimSplit struct {
	Dim       DimCondition
	NumChunks uint32
}

// ArrayCondition selects the arrays a SplitRule applies to, as upstream's
// ManifestSplitCondition does. Make one with AnyArray, PathMatches,
// NameMatches, And or Or; the zero value is refused.
//
// Patterns are regular expressions that match anywhere in the text unless
// anchored with ^ and $. Upstream matches them with Rust's regex crate and
// this module with Go's regexp, so keep to the syntax the two share. As
// upstream, a pattern that does not compile matches nothing.
type ArrayCondition struct {
	op    string // upstream's serialized name: any_array, path_matches, ...
	regex string
	of    []ArrayCondition
}

// AnyArray matches every array.
func AnyArray() ArrayCondition { return ArrayCondition{op: "any_array"} }

// PathMatches matches the arrays whose path, such as "/group/array",
// matches the pattern.
func PathMatches(regex string) ArrayCondition {
	return ArrayCondition{op: "path_matches", regex: regex}
}

// NameMatches matches the arrays whose name, the last component of their
// path, matches the pattern.
func NameMatches(regex string) ArrayCondition {
	return ArrayCondition{op: "name_matches", regex: regex}
}

// And matches the arrays all of cs match. As upstream, And() matches every
// array.
func And(cs ...ArrayCondition) ArrayCondition { return ArrayCondition{op: "and", of: cs} }

// Or matches the arrays any of cs matches. As upstream, Or() matches none.
func Or(cs ...ArrayCondition) ArrayCondition { return ArrayCondition{op: "or", of: cs} }

// DimCondition selects the dimensions a DimSplit applies to, as upstream's
// ManifestSplitDimCondition does. Make one with AnyDim, Axis or
// DimensionName; the zero value is refused.
type DimCondition struct {
	op    string // Any, Axis or DimensionName
	axis  int
	regex string
}

// AnyDim matches every dimension.
func AnyDim() DimCondition { return DimCondition{op: "Any"} }

// Axis matches dimension i, counted from 0. It must not be negative.
func Axis(i int) DimCondition { return DimCondition{op: "Axis", axis: i} }

// DimensionName matches the dimensions whose name, in the array's
// dimension_names, matches the pattern (see ArrayCondition for patterns).
// As upstream, the pattern matches anywhere in the name: "y" matches "y"
// and also "yx", so use "^y$" for that name alone. Unnamed dimensions match
// no DimensionName.
func DimensionName(regex string) DimCondition { return DimCondition{op: "DimensionName", regex: regex} }

// document is the condition as upstream serializes it.
func (c ArrayCondition) document() (any, error) {
	switch c.op {
	case "any_array":
		return "any_array", nil
	case "path_matches", "name_matches":
		if err := checkUTF8("pattern", c.regex); err != nil {
			return nil, fmt.Errorf("%w: %w", ErrInvalidConfig, err)
		}
		return map[string]any{c.op: map[string]any{"regex": c.regex}}, nil
	case "and", "or":
		of := make([]any, len(c.of))
		for i, sub := range c.of {
			d, err := sub.document()
			if err != nil {
				return nil, err
			}
			of[i] = d
		}
		return map[string]any{c.op: of}, nil
	}
	return nil, fmt.Errorf("%w: an ArrayCondition must be made by AnyArray, PathMatches, NameMatches, And or Or", ErrInvalidConfig)
}

func (c DimCondition) document() (any, error) {
	switch c.op {
	case "Any":
		return "Any", nil
	case "Axis":
		if c.axis < 0 {
			return nil, fmt.Errorf("%w: negative axis %d", ErrInvalidConfig, c.axis)
		}
		// Upstream's axis is a usize, which it stores as an unsigned integer.
		return map[string]any{"Axis": uint64(c.axis)}, nil
	case "DimensionName":
		if err := checkUTF8("pattern", c.regex); err != nil {
			return nil, fmt.Errorf("%w: %w", ErrInvalidConfig, err)
		}
		return map[string]any{"DimensionName": c.regex}, nil
	}
	return nil, fmt.Errorf("%w: a DimCondition must be made by AnyDim, Axis or DimensionName", ErrInvalidConfig)
}

// splittingDocument is the manifest.splitting entry of a stored config for
// rules, as upstream serializes its ManifestSplittingConfig: each rule a
// pair of its condition and its dimension splits.
func splittingDocument(rules []SplitRule) (map[string]any, error) {
	sizes := make([]any, len(rules))
	for i, rule := range rules {
		cond, err := rule.Arrays.document()
		if err != nil {
			return nil, fmt.Errorf("split rule %d: %w", i, err)
		}
		dims := make([]any, len(rule.Dims))
		for j, ds := range rule.Dims {
			dc, err := ds.Dim.document()
			if err != nil {
				return nil, fmt.Errorf("split rule %d, dimension %d: %w", i, j, err)
			}
			if ds.NumChunks == 0 {
				return nil, fmt.Errorf("%w: split rule %d, dimension %d: NumChunks must be at least 1", ErrInvalidConfig, i, j)
			}
			dims[j] = map[string]any{"condition": dc, "num_chunks": ds.NumChunks}
		}
		sizes[i] = []any{cond, dims}
	}
	return map[string]any{"split_sizes": sizes}, nil
}

// The fields of upstream's RepositoryConfig and ManifestConfig (icechunk
// 2.4.2). Upstream stores a config with every one of them, null when unset,
// and so does this module.
var (
	configFields = []string{
		"inline_chunk_threshold_bytes", "get_partial_values_concurrency", "compression",
		"max_concurrent_requests", "max_concurrent_decodes", "caching", "storage",
		"virtual_chunk_containers", "manifest", "previous_file", "repo_update_retries",
		"num_updates_per_repo_info_file",
	}
	manifestConfigFields = []string{
		"preload", "splitting", "virtual_chunk_location_compression",
		"max_concurrent_manifest_fetches_during_commit",
	}
)

func unsetFields(fields []string) map[string]any {
	m := make(map[string]any, len(fields))
	for _, f := range fields {
		m[f] = nil
	}
	return m
}

// withSplitting returns the stored config document cfg (nil when the
// repository stores none) with its manifest splitting replaced by
// splitting, keeping every other setting.
func withSplitting(cfg any, splitting map[string]any) (map[string]any, error) {
	doc := unsetFields(configFields)
	if cfg != nil {
		m, ok := cfg.(map[string]any)
		if !ok {
			return nil, fmt.Errorf("%w: the stored repository config is a %T, not a map", ErrFormat, cfg)
		}
		doc = m
	}
	manifest, ok := doc["manifest"].(map[string]any)
	if !ok {
		manifest = unsetFields(manifestConfigFields)
	}
	manifest["splitting"] = splitting
	doc["manifest"] = manifest
	return doc, nil
}

// encode returns the config as upstream stores it, or nil when it holds
// nothing but upstream's defaults, which upstream does not store.
func (c *RepositoryConfig) encode() ([]byte, error) {
	if c == nil || len(c.ManifestSplitting) == 0 {
		return nil, nil
	}
	splitting, err := splittingDocument(c.ManifestSplitting)
	if err != nil {
		return nil, err
	}
	doc, err := withSplitting(nil, splitting)
	if err != nil {
		return nil, err
	}
	return format.EncodeFlexBuffer(doc)
}

// defaultSplitting is upstream's ManifestSplittingConfig::default(), which
// applies when a config sets no splitting: every dimension of every array
// in runs of 2^32-1 chunks, that is, not split.
func defaultSplitting() map[string]any {
	return map[string]any{"split_sizes": []any{[]any{
		map[string]any{"path_matches": map[string]any{"regex": ".*"}},
		[]any{map[string]any{"condition": "Any", "num_chunks": uint64(1<<32 - 1)}},
	}}}
}

// storedSplitting returns the manifest.splitting entry of a stored config,
// nil when unset.
func storedSplitting(config any) any {
	cfg, _ := config.(map[string]any)
	manifest, _ := cfg["manifest"].(map[string]any)
	return manifest["splitting"]
}

// CreateWithConfig is Create, storing cfg in the new repository as upstream's
// Repository.create(storage, config=...) does: in its repo info file, with a
// RepoInitialized update as the only entry of its ops log. A nil cfg, or one
// that sets nothing, stores no config, as Create does.
//
// Unlike upstream, it does not store the storage's default settings along
// with cfg: a client then applies the defaults of the storage it opens the
// repository with.
func CreateWithConfig(ctx context.Context, st storage.Storage, opts *Options, cfg *RepositoryConfig) (*Repository, error) {
	config, err := cfg.encode()
	if err != nil {
		return nil, err
	}
	return create(ctx, st, opts, config)
}

// SetManifestSplitting replaces the manifest splitting rules stored in the
// repository's config, keeping its other settings, and adds a ConfigChanged
// update to the ops log, as upstream's Repository.save_config does. With no
// rules, nothing is split.
//
// Sessions opened afterwards split by the new rules; those opened before
// keep the rules they started with, as upstream's do. As upstream, an
// array's manifests are re-split the next time a commit changes the array
// (its chunks or its zarr.json): afterwards none spans more than one split,
// though a split may hold several. RewriteManifests re-splits every array
// at once, into one manifest per split.
//
// Like other writes, it needs a spec v2 repository that is online. As
// upstream, the update_config feature flag can disable it (see
// ErrFeatureDisabled).
func (r *Repository) SetManifestSplitting(ctx context.Context, rules []SplitRule) error {
	splitting, err := splittingDocument(rules)
	if err != nil {
		return err
	}
	return r.refUpdate(ctx, func(doc *repoDoc) (docUpdate, error) {
		if err := doc.featureFlags().require(requiredFlag{featureUpdateConfig, "config update"}); err != nil {
			return docUpdate{}, err
		}
		var stored any
		if len(doc.config) > 0 {
			if stored, err = format.DecodeFlexBuffer(doc.config); err != nil {
				return docUpdate{}, fmt.Errorf("decoding repo config: %w", err)
			}
		}
		cfg, err := withSplitting(stored, splitting)
		if err != nil {
			return docUpdate{}, err
		}
		if doc.config, err = format.EncodeFlexBuffer(cfg); err != nil {
			return docUpdate{}, err
		}
		doc.hasConfig = true
		return docUpdate{typ: fbs.UpdateTypeConfigChangedUpdate}, nil
	})
}

// errRewriteRebase is upstream's refusal of a rebasing manifest rewrite.
var errRewriteRebase = errors.New("icechunk: rewriting manifests cannot be combined with rebase")

// RewriteManifests commits on branch a snapshot whose arrays hold the same
// chunks in new manifests, split by the repository's current rules, as
// upstream's Repository.rewrite_manifests does. No chunk is written. As
// upstream, the commit's metadata records the splitting config it used,
// under "__icechunk": {"splitting_config": ...}, along with opts.Metadata.
//
// Of opts, only Metadata applies: the commit is made even when nothing
// changes, and upstream refuses to rebase it, so Rebase is refused too. It
// fails with a *ConflictError when the branch moves while it runs. The
// commit and rewrite_manifests feature flags can disable it.
func (r *Repository) RewriteManifests(ctx context.Context, branch, message string, opts *CommitOptions) (SnapshotID, error) {
	var o CommitOptions
	if opts != nil {
		o = *opts
	}
	if o.Rebase {
		return SnapshotID{}, errRewriteRebase
	}
	s, err := r.WritableSession(ctx, branch)
	if err != nil {
		return SnapshotID{}, err
	}
	o.AllowEmpty = true
	return s.commit(ctx, message, &o, true)
}

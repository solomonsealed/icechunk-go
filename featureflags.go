package icechunk

import (
	"fmt"
	"slices"
)

// Feature flags let a repository switch single operations off. These are
// upstream's ids (icechunk/src/feature_flags.rs) for the operations this
// module has: create_tag and delete_tag since icechunk 2.0, the others since
// 2.4.0. The flags of operations it lacks (amend, move_node,
// garbage_collection, expiration, update_repository_metadata) have nothing
// to guard here, nor does set_default_commit_metadata: sessions have no
// default commit metadata.
const (
	featureCommit              uint16 = 1
	featureCreateTag           uint16 = 4
	featureDeleteTag           uint16 = 5
	featureRebase              uint16 = 6
	featureCreateNewNodes      uint16 = 7
	featureDeleteNodes         uint16 = 8
	featureUpdateChunks        uint16 = 9
	featureUpdateArrayMetadata uint16 = 10
	featureUpdateGroupMetadata uint16 = 11
	featureCreateBranch        uint16 = 12
	featureDeleteBranch        uint16 = 13
	featureResetBranch         uint16 = 14
	featureUpdateConfig        uint16 = 18
	featureRewriteManifests    uint16 = 21
)

var featureFlagNames = map[uint16]string{
	featureCommit:              "commit",
	featureCreateTag:           "create_tag",
	featureDeleteTag:           "delete_tag",
	featureRebase:              "rebase",
	featureCreateNewNodes:      "create_new_nodes",
	featureDeleteNodes:         "delete_nodes",
	featureUpdateChunks:        "update_chunks",
	featureUpdateArrayMetadata: "update_array_metadata",
	featureUpdateGroupMetadata: "update_group_metadata",
	featureCreateBranch:        "create_branch",
	featureDeleteBranch:        "delete_branch",
	featureResetBranch:         "reset_branch",
	featureUpdateConfig:        "update_config",
	featureRewriteManifests:    "rewrite_manifests",
}

// FeatureDisabledError reports an operation that the repository has switched
// off with a feature flag.
type FeatureDisabledError struct {
	// Flag is upstream's name of the flag, such as "create_branch".
	Flag string
	// Operation is what was refused, in upstream's words, such as "branch
	// creation" or "commit new nodes".
	Operation string
}

// Error gives upstream's message for a disabled flag.
func (e *FeatureDisabledError) Error() string {
	return fmt.Sprintf("icechunk: %s is disabled by a feature flag (%s)", e.Operation, e.Flag)
}

// Is makes errors.Is(err, ErrFeatureDisabled) true.
func (e *FeatureDisabledError) Is(target error) bool { return target == ErrFeatureDisabled }

// requiredFlag is a feature flag an operation needs, with upstream's words
// for the operation.
type requiredFlag struct {
	id        uint16
	operation string
}

// featureFlags are the explicit settings of a repo info file.
type featureFlags struct {
	enabled, disabled []uint16
}

func (d *repoDoc) featureFlags() featureFlags { return featureFlags{d.enabledFlags, d.disabledFlags} }

func (ri *RepoInfo) featureFlags() featureFlags {
	return featureFlags{ri.EnabledFeatureFlags, ri.DisabledFeatureFlags}
}

// isEnabled resolves a flag as upstream does: one in the enabled list is
// on, otherwise one in the disabled list is off, otherwise the flag's
// default applies, and every flag defaults to enabled.
func (f featureFlags) isEnabled(id uint16) bool {
	return slices.Contains(f.enabled, id) || !slices.Contains(f.disabled, id)
}

// require returns a *FeatureDisabledError for the first of flags that is
// disabled.
func (f featureFlags) require(flags ...requiredFlag) error {
	for _, flag := range flags {
		if !f.isEnabled(flag.id) {
			return &FeatureDisabledError{Flag: featureFlagNames[flag.id], Operation: flag.operation}
		}
	}
	return nil
}

// commitFlags returns the feature flags a commit of these changes needs, in
// the order upstream checks them (commit_required_flags). base is the
// snapshot the session started from.
//
// As upstream: chunks written to an array the session created are part of
// creating it, so they need only create_new_nodes. A chunk delete needs
// update_chunks, also when the chunk was never written. An update of an
// existing array needs update_chunks too when it drops chunk coordinates,
// which is when a dimension has fewer chunks or the number of dimensions
// changes.
func (cs *changeSet) commitFlags(base *Snapshot) ([]requiredFlag, error) {
	flags := []requiredFlag{{featureCommit, "commit"}}
	if len(cs.newNodes) > 0 {
		flags = append(flags, requiredFlag{featureCreateNewNodes, "commit new nodes"})
	}
	if len(cs.deleted) > 0 {
		flags = append(flags, requiredFlag{featureDeleteNodes, "commit node delete"})
	}
	chunkChanges, err := cs.shrinksArray(base)
	if err != nil {
		return nil, err
	}
	if !chunkChanges {
		created := make(map[NodeID]bool, len(cs.newNodes))
		for _, n := range cs.newNodes {
			created[n.ID] = true
		}
		for id, edits := range cs.chunks {
			if len(edits) > 0 && !created[id] {
				chunkChanges = true
				break
			}
		}
	}
	if chunkChanges {
		flags = append(flags, requiredFlag{featureUpdateChunks, "commit chunk update"})
	}
	if len(cs.updatedArrays) > 0 {
		flags = append(flags, requiredFlag{featureUpdateArrayMetadata, "commit array metadata update"})
	}
	if len(cs.updatedGroups) > 0 {
		flags = append(flags, requiredFlag{featureUpdateGroupMetadata, "commit group metadata update"})
	}
	return flags, nil
}

// shrinksArray reports whether an update of an existing array drops chunk
// coordinates: a dimension has fewer chunks than in base, or the number of
// dimensions differs.
func (cs *changeSet) shrinksArray(base *Snapshot) (bool, error) {
	if len(cs.updatedArrays) == 0 {
		return false, nil
	}
	nodes, err := base.Nodes()
	if err != nil {
		return false, err
	}
	for _, n := range nodes {
		edit, updated := cs.updatedArrays[n.ID]
		if !updated || n.Type != ArrayNode {
			continue
		}
		old := n.Array.Shape
		if len(old) != len(edit.shape) {
			return true, nil
		}
		for d := range old {
			if edit.shape[d].NumChunks < old[d].NumChunks {
				return true, nil
			}
		}
	}
	return false, nil
}

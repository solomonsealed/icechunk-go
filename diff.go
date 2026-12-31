package icechunk

import (
	"context"
	"errors"
	"fmt"
	"maps"
	"slices"
)

// ErrNotAncestor is returned by Repository.Diff when the from snapshot is
// not in the ancestry of to, as upstream refuses: a snapshot on another
// branch, a later one, and to itself.
var ErrNotAncestor = errors.New("icechunk: to's ancestry does not include from")

// Diff is an overview of what the commits from one snapshot to a later one
// did, as upstream's Diff: the nodes they created, deleted or gave new
// metadata, the chunks they wrote or deleted, and the nodes they moved.
//
// It records operations, not net changes. A chunk written and later
// written back to its old value is listed, and so is an array created and
// later given new metadata, in NewArrays and in UpdatedArrays. A node is
// named by its path in to, or in from if it is not in to, so a node that a
// commit created and a later one deleted is not listed at all; neither are
// the chunks written to it.
type Diff struct {
	NewGroups     []string
	NewArrays     []string
	DeletedGroups []string
	DeletedArrays []string
	// UpdatedGroups and UpdatedArrays hold the nodes whose zarr.json
	// changed.
	UpdatedGroups []string
	UpdatedArrays []string
	// UpdatedChunks maps the path of each array to the coordinates of the
	// chunks written to it or deleted from it, sorted. An array deleted and
	// another created at its path share an entry.
	UpdatedChunks map[string][][]uint32
	// MovedNodes are the moves in upstream's order: by commit, newest
	// first, and in a commit by destination.
	MovedNodes []Move
}

// Move is a node moving from one path to another.
type Move struct {
	From, To string
}

// IsEmpty reports whether the diff lists nothing.
func (d Diff) IsEmpty() bool {
	return len(d.NewGroups) == 0 && len(d.NewArrays) == 0 && len(d.DeletedGroups) == 0 &&
		len(d.DeletedArrays) == 0 && len(d.UpdatedGroups) == 0 && len(d.UpdatedArrays) == 0 &&
		len(d.UpdatedChunks) == 0 && len(d.MovedNodes) == 0
}

// Diff returns what the commits after from, up to and including to, did,
// as upstream's Repository.diff, by reading their transaction logs. from
// must be an ancestor of to; otherwise, including when they are the same
// snapshot, it fails with ErrNotAncestor.
//
// Paths are sorted. Every coordinate the commits wrote or deleted is held
// in memory, but no chunk or manifest is read, and of the snapshots only
// from and to (spec 1, which has no repo info file, reads those between
// them too, for their parents). Up to Options.Concurrency files are read at a
// time.
//
// As upstream, the logs of the commits that expiration folded into a later
// one (spec 2.1) are read too, and those of them that are missing are
// skipped: garbage collection before icechunk 2.1.0 deleted them, so the
// diff then leaves out what they did. Any other missing log is an error.
func (r *Repository) Diff(ctx context.Context, from, to Version) (Diff, error) {
	fromID, toID, logs, err := r.diffLogs(ctx, from, to)
	if err != nil {
		return Diff{}, err
	}
	// The logs, and then the two snapshots, whose nodes have the paths.
	ends := []SnapshotID{fromID, toID}
	type file struct {
		log  []byte
		snap *Snapshot
	}
	next, stop := ahead(ctx, len(logs)+len(ends), r.requests(), 0, unknownSize, func(ctx context.Context, i int) (f file, err error) {
		if i < len(logs) {
			f.log, err = r.getMetadata(r.req(ctx), "transactions/"+logs[i].id.String())
		} else {
			f.snap, err = r.Snapshot(ctx, ends[i-len(logs)])
		}
		return f, err
	})
	defer stop()
	b := newDiffBuilder()
	for _, l := range logs {
		f, err := next()
		if err != nil {
			if l.pruned && isNotFound(err) {
				continue
			}
			return Diff{}, fmt.Errorf("icechunk: reading transaction log of %s: %w", l.id, err)
		}
		tx, err := parseTxLog(f.log, r.opts.MaxMetadataSize)
		if err != nil {
			return Diff{}, fmt.Errorf("icechunk: transaction log of %s: %w", l.id, err)
		}
		b.add(tx)
	}
	// As upstream, nodes are named by their path in to, else in from.
	paths := map[NodeID]string{}
	for range ends {
		f, err := next()
		if err != nil {
			return Diff{}, err
		}
		nodes, err := f.snap.Nodes()
		if err != nil {
			return Diff{}, err
		}
		for _, n := range nodes {
			paths[n.ID] = n.Path
		}
	}
	return b.diff(paths), nil
}

// diffLog is a transaction log to read for a diff: that of a commit, or of
// an ancestor that expiration pruned from under it.
type diffLog struct {
	id     SnapshotID
	pruned bool
}

// diffLogs resolves from and to, and lists the transaction logs of the
// commits after from up to to in upstream's order: commits newest first,
// each preceded by the logs of the ancestors expiration pruned from under
// it, as the repo info file lists them.
func (r *Repository) diffLogs(ctx context.Context, from, to Version) (fromID, toID SnapshotID, logs []diffLog, err error) {
	if r.spec < 2 {
		if fromID, err = r.Resolve(ctx, from); err != nil {
			return
		}
		if toID, err = r.Resolve(ctx, to); err != nil {
			return
		}
		seen := map[SnapshotID]bool{}
		for id := toID; id != fromID; {
			if seen[id] {
				return fromID, toID, nil, fmt.Errorf("%w: snapshot parents form a cycle at %s", ErrFormat, id)
			}
			seen[id] = true
			snap, err := r.Snapshot(ctx, id)
			if err != nil {
				return fromID, toID, nil, err
			}
			parent, ok := snap.ParentID()
			if !ok {
				return fromID, toID, nil, ErrNotAncestor
			}
			logs = append(logs, diffLog{id: id})
			id = parent
		}
	} else {
		// One repo info file resolves both versions and holds the history
		// between them, with what expiration pruned.
		raw, err := r.getMetadata(r.repoInfoReq(ctx), repoInfoPath)
		if err != nil {
			if isNotFound(err) {
				err = ErrRepositoryNotFound
			}
			return fromID, toID, nil, err
		}
		_, doc, _, err := decodeRepoDoc(raw, false, r.opts.MaxMetadataSize)
		if err != nil {
			r.repoInfoRead.Reset()
			return fromID, toID, nil, fmt.Errorf("icechunk: parsing repo info: %w", err)
		}
		if fromID, err = doc.resolve(from); err != nil {
			return fromID, toID, nil, err
		}
		if toID, err = doc.resolve(to); err != nil {
			return fromID, toID, nil, err
		}
		for id, steps := toID, 0; id != fromID; steps++ {
			i, ok := doc.snapshotIndex(id)
			if !ok {
				return fromID, toID, nil, fmt.Errorf("%w: %s", ErrSnapshotNotFound, id)
			}
			// As in Ancestry, more steps than snapshots means the parents
			// form a cycle.
			if steps >= len(doc.snapshots) {
				return fromID, toID, nil, fmt.Errorf("%w: snapshot parents form a cycle at %s", ErrFormat, id)
			}
			s := doc.snapshots[i]
			if s.parent == nil {
				return fromID, toID, nil, ErrNotAncestor
			}
			for _, p := range s.pruned {
				logs = append(logs, diffLog{id: p, pruned: true})
			}
			logs = append(logs, diffLog{id: id})
			id = *s.parent
		}
	}
	if len(logs) == 0 {
		return fromID, toID, nil, ErrNotAncestor
	}
	return fromID, toID, logs, nil
}

// resolve returns the snapshot v selects in the document, as Resolve does.
func (d *repoDoc) resolve(v Version) (SnapshotID, error) {
	return v.resolveIn(d.branches, d.tags, func(id SnapshotID) bool { _, ok := d.snapshotIndex(id); return ok })
}

// diffBuilder gathers the node ids and chunks of transaction logs, as
// upstream's DiffBuilder.
type diffBuilder struct {
	newGroups, newArrays         map[NodeID]bool
	deletedGroups, deletedArrays map[NodeID]bool
	updatedGroups, updatedArrays map[NodeID]bool
	chunks                       map[NodeID]map[string][]uint32
	moves                        []Move
}

func newDiffBuilder() *diffBuilder {
	return &diffBuilder{
		newGroups: map[NodeID]bool{}, newArrays: map[NodeID]bool{},
		deletedGroups: map[NodeID]bool{}, deletedArrays: map[NodeID]bool{},
		updatedGroups: map[NodeID]bool{}, updatedArrays: map[NodeID]bool{},
		chunks: map[NodeID]map[string][]uint32{},
	}
}

func (b *diffBuilder) add(tx *txLog) {
	for _, l := range []struct {
		set map[NodeID]bool
		ids []NodeID
	}{
		{b.newGroups, tx.newGroups}, {b.newArrays, tx.newArrays},
		{b.deletedGroups, tx.deletedGroups}, {b.deletedArrays, tx.deletedArrays},
		{b.updatedGroups, tx.updatedGroups}, {b.updatedArrays, tx.updatedArrays},
	} {
		for _, id := range l.ids {
			l.set[id] = true
		}
	}
	for id, coords := range tx.updatedChunks {
		set := b.chunks[id]
		if set == nil {
			set = map[string][]uint32{}
			b.chunks[id] = set
		}
		for _, c := range coords {
			set[coordsKey(c)] = c
		}
	}
	b.moves = append(b.moves, tx.moved...)
}

// diff names the nodes by their paths, leaving out those paths lacks.
func (b *diffBuilder) diff(paths map[NodeID]string) Diff {
	names := func(set map[NodeID]bool) []string {
		var out []string
		for id := range set {
			if p, ok := paths[id]; ok {
				out = append(out, p)
			}
		}
		slices.Sort(out)
		return slices.Compact(out)
	}
	d := Diff{
		NewGroups:     names(b.newGroups),
		NewArrays:     names(b.newArrays),
		DeletedGroups: names(b.deletedGroups),
		DeletedArrays: names(b.deletedArrays),
		UpdatedGroups: names(b.updatedGroups),
		UpdatedArrays: names(b.updatedArrays),
		MovedNodes:    b.moves,
	}
	// Upstream keeps one of two arrays that share a path, whichever its
	// hash map gives last; both are kept here.
	merged := map[string]map[string][]uint32{}
	for id, set := range b.chunks {
		p, ok := paths[id]
		if !ok {
			continue
		}
		if merged[p] == nil {
			merged[p] = map[string][]uint32{}
		}
		maps.Copy(merged[p], set)
	}
	for p, set := range merged {
		if d.UpdatedChunks == nil {
			d.UpdatedChunks = map[string][][]uint32{}
		}
		coords := slices.Collect(maps.Values(set))
		slices.SortFunc(coords, compareCoords)
		d.UpdatedChunks[p] = coords
	}
	return d
}

package icechunk

import (
	"context"
	"fmt"

	"github.com/solomonsealed/icechunk-go/internal/fbs"
)

// ChunkStorageStats is the storage the chunks of a repository take, by
// kind, as upstream's ChunkStorageStats.
type ChunkStorageStats struct {
	// NativeBytes is the size of the native chunks, the chunk objects of
	// the repository, each counted once however many manifests refer to
	// it.
	NativeBytes uint64
	// VirtualBytes is the size of the virtual chunks, byte ranges of
	// objects outside the repository, each range counted once.
	VirtualBytes uint64
	// InlinedBytes is the size of the chunks stored in manifests, counted
	// once in each manifest that holds them.
	InlinedBytes uint64
}

// NonVirtualBytes is the size of the chunks stored in the repository itself:
// native and inline ones.
func (s ChunkStorageStats) NonVirtualBytes() uint64 { return s.NativeBytes + s.InlinedBytes }

// TotalBytes is the size of every chunk, virtual ones included.
func (s ChunkStorageStats) TotalBytes() uint64 { return s.NonVirtualBytes() + s.VirtualBytes }

// ChunkStorageStats returns the storage taken by the chunks of every
// snapshot reachable from a branch or tag, as upstream's
// Repository.chunk_storage_stats. It reads each of their manifests once and
// no chunk. Snapshots that no ref reaches, such as those of a reset branch,
// are left out.
//
// As upstream, the chunk ids, and the locations and ranges of virtual
// chunks, already counted are held in memory, and a spec v1 repository's
// refs are listed, which needs a storage.Lister.
func (r *Repository) ChunkStorageStats(ctx context.Context) (ChunkStorageStats, error) {
	var stats ChunkStorageStats
	snapshots, err := r.reachableSnapshots(ctx)
	if err != nil {
		return stats, err
	}
	type virtualRange struct {
		location       string
		offset, length uint64
	}
	manifests := map[ManifestID]bool{}
	native := map[ChunkID]bool{}
	virtual := map[virtualRange]bool{}
	for _, id := range snapshots {
		snap, err := r.Snapshot(ctx, id)
		if err != nil {
			return stats, err
		}
		files, err := snap.ManifestFiles()
		if err != nil {
			return stats, err
		}
		for _, f := range files {
			if manifests[f.ID] {
				continue
			}
			manifests[f.ID] = true
			m, err := r.manifest(ctx, f.ID)
			if err != nil {
				return stats, err
			}
			err = m.forEachRef(func(ref *ChunkRef) {
				switch ref.Kind {
				case NativeChunk:
					if !native[ref.ID] {
						native[ref.ID] = true
						stats.NativeBytes += ref.Length
					}
				case VirtualChunk:
					if k := (virtualRange{ref.Location, ref.Offset, ref.Length}); !virtual[k] {
						virtual[k] = true
						stats.VirtualBytes += ref.Length
					}
				case InlineChunk:
					stats.InlinedBytes += uint64(len(ref.Inline))
				}
			})
			if err != nil {
				return stats, fmt.Errorf("icechunk: manifest %s: %w", f.ID, err)
			}
		}
	}
	return stats, nil
}

// reachableSnapshots lists the snapshots that the branches and tags reach,
// each once.
func (r *Repository) reachableSnapshots(ctx context.Context) ([]SnapshotID, error) {
	var roots []SnapshotID
	var parent func(SnapshotID) (*SnapshotID, error)
	if r.spec >= 2 {
		info, _, err := r.repoInfo(ctx)
		if err != nil {
			return nil, err
		}
		for _, name := range info.BranchNames() {
			roots = append(roots, info.Branches[name])
		}
		for _, name := range info.TagNames() {
			roots = append(roots, info.Tags[name])
		}
		parent = func(id SnapshotID) (*SnapshotID, error) {
			si, ok := info.snapshot(id)
			if !ok {
				return nil, fmt.Errorf("%w: %s", ErrSnapshotNotFound, id)
			}
			return si.ParentID, nil
		}
	} else {
		for _, kind := range []struct {
			list   func(context.Context) ([]string, error)
			lookup func(context.Context, string) (SnapshotID, error)
		}{{r.ListBranches, r.LookupBranch}, {r.ListTags, r.LookupTag}} {
			names, err := kind.list(ctx)
			if err != nil {
				return nil, err
			}
			for _, name := range names {
				id, err := kind.lookup(ctx, name)
				if err != nil {
					return nil, err
				}
				roots = append(roots, id)
			}
		}
		parent = func(id SnapshotID) (*SnapshotID, error) {
			snap, err := r.Snapshot(ctx, id)
			if err != nil {
				return nil, err
			}
			p, ok := snap.ParentID()
			if !ok {
				return nil, nil
			}
			return &p, nil
		}
	}
	seen := map[SnapshotID]bool{}
	var out []SnapshotID
	for _, root := range roots {
		// The rest of an ancestry already seen came with it.
		for id := &root; id != nil && !seen[*id]; {
			seen[*id] = true
			out = append(out, *id)
			p, err := parent(*id)
			if err != nil {
				return nil, err
			}
			id = p
		}
	}
	return out, nil
}

// forEachRef calls fn for every chunk ref of the manifest, of every array.
func (m *Manifest) forEachRef(fn func(ref *ChunkRef)) (err error) {
	defer recoverFormat(&err)
	var am fbs.ArrayManifest
	for i := 0; i < vecLen(m.root.ArraysLength(), m.buf); i++ {
		m.root.Arrays(&am, i)
		var node NodeID
		copy(node[:], am.NodeId(nil).Bytes())
		err := m.forEach(node, func(_ []uint32, ref *ChunkRef) error {
			fn(ref)
			return nil
		})
		if err != nil {
			return err
		}
	}
	return nil
}

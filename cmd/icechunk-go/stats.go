package main

import (
	"context"
	"encoding/json"
	"fmt"
	"io"
	"slices"
	"strings"
	"text/tabwriter"

	icechunk "github.com/solomonsealed/icechunk-go"
)

// chunkCounts counts chunk refs and their bytes by kind, with the field
// names of upstream's inspect_manifest and chunk_storage_stats.
type chunkCounts struct {
	NumChunkRefs int    `json:"num_chunk_refs"`
	NumInline    int    `json:"num_inline"`
	NumNative    int    `json:"num_native"`
	NumVirtual   int    `json:"num_virtual"`
	InlinedBytes uint64 `json:"inlined_bytes"`
	NativeBytes  uint64 `json:"native_bytes"`
	VirtualBytes uint64 `json:"virtual_bytes"`
}

func (c *chunkCounts) add(ref *icechunk.ChunkRef) {
	c.NumChunkRefs++
	switch ref.Kind {
	case icechunk.InlineChunk:
		c.NumInline++
		c.InlinedBytes += ref.Size()
	case icechunk.NativeChunk:
		c.NumNative++
		c.NativeBytes += ref.Size()
	case icechunk.VirtualChunk:
		c.NumVirtual++
		c.VirtualBytes += ref.Size()
	}
}

func (c *chunkCounts) sum(o chunkCounts) {
	c.NumChunkRefs += o.NumChunkRefs
	c.NumInline += o.NumInline
	c.NumNative += o.NumNative
	c.NumVirtual += o.NumVirtual
	c.InlinedBytes += o.InlinedBytes
	c.NativeBytes += o.NativeBytes
	c.VirtualBytes += o.VirtualBytes
}

// arrayStats is what an array of a snapshot stores: its manifests and
// their size, and its chunk refs.
type arrayStats struct {
	Path              string `json:"path"`
	NumManifests      int    `json:"num_manifests"`
	ManifestSizeBytes uint64 `json:"manifest_size_bytes"`
	chunkCounts
}

// locationStats counts the virtual chunks under one URL prefix.
type locationStats struct {
	Prefix       string `json:"prefix"`
	NumChunkRefs int    `json:"num_chunk_refs"`
	VirtualBytes uint64 `json:"virtual_bytes"`
}

// snapshotStats summarizes the arrays of a snapshot at or below a path.
type snapshotStats struct {
	SnapshotID string       `json:"snapshot_id"`
	Arrays     []arrayStats `json:"arrays"`
	// Total counts each manifest once, however many of the arrays share it.
	Total struct {
		NumArrays         int    `json:"num_arrays"`
		NumManifests      int    `json:"num_manifests"`
		ManifestSizeBytes uint64 `json:"manifest_size_bytes"`
		chunkCounts
	} `json:"total"`
	// VirtualLocations groups the virtual chunks by the URL of their
	// object's directory ("s3://bucket/data/" for "s3://bucket/data/x.nc").
	VirtualLocations []locationStats `json:"virtual_locations"`
}

// statsOf reads the manifests of the arrays at or below path, one at a
// time, and no chunk.
func statsOf(ctx context.Context, s *icechunk.Session, path string) (*snapshotStats, error) {
	path = "/" + strings.Trim(path, "/")
	nodes, err := s.Nodes()
	if err != nil {
		return nil, err
	}
	files, err := s.Snapshot().ManifestFiles()
	if err != nil {
		return nil, err
	}
	sizes := map[icechunk.ManifestID]uint64{}
	for _, f := range files {
		sizes[f.ID] = f.SizeBytes
	}
	out := &snapshotStats{SnapshotID: s.SnapshotID().String(), Arrays: []arrayStats{}, VirtualLocations: []locationStats{}}
	manifests := map[icechunk.ManifestID]bool{}
	locations := map[string]*locationStats{}
	under := strings.TrimSuffix(path, "/") + "/"
	for _, n := range nodes {
		if n.Type != icechunk.ArrayNode || n.Path != path && !strings.HasPrefix(n.Path, under) {
			continue
		}
		a := arrayStats{Path: n.Path}
		seen := map[icechunk.ManifestID]bool{}
		for _, m := range n.Array.Manifests {
			if seen[m.ID] {
				continue
			}
			seen[m.ID] = true
			a.NumManifests++
			a.ManifestSizeBytes += sizes[m.ID]
			if !manifests[m.ID] {
				manifests[m.ID] = true
				out.Total.NumManifests++
				out.Total.ManifestSizeBytes += sizes[m.ID]
			}
		}
		for e, err := range s.ChunkRefs(ctx, n.Path) {
			if err != nil {
				return nil, err
			}
			a.add(e.Ref)
			if e.Ref.Kind == icechunk.VirtualChunk {
				prefix := e.Ref.Location[:strings.LastIndexByte(e.Ref.Location, '/')+1]
				l := locations[prefix]
				if l == nil {
					l = &locationStats{Prefix: prefix}
					locations[prefix] = l
				}
				l.NumChunkRefs++
				l.VirtualBytes += e.Ref.Size()
			}
		}
		out.Arrays = append(out.Arrays, a)
		out.Total.NumArrays++
		out.Total.sum(a.chunkCounts)
	}
	for _, l := range locations {
		out.VirtualLocations = append(out.VirtualLocations, *l)
	}
	slices.SortFunc(out.VirtualLocations, func(a, b locationStats) int { return strings.Compare(a.Prefix, b.Prefix) })
	return out, nil
}

// printStats prints the stats of a snapshot as a table, or as JSON.
func printStats(w io.Writer, st *snapshotStats, asJSON bool) error {
	if asJSON {
		return json.NewEncoder(w).Encode(st)
	}
	fmt.Fprintf(w, "snapshot %s\n", st.SnapshotID)
	tw := tabwriter.NewWriter(w, 0, 0, 2, ' ', 0)
	fmt.Fprintln(tw, "array\tmanifests\tmanifest bytes\tchunk refs\tinline\tinline bytes\tnative\tnative bytes\tvirtual\tvirtual bytes")
	row := func(name string, manifests int, size uint64, c chunkCounts) {
		fmt.Fprintf(tw, "%s\t%d\t%d\t%d\t%d\t%d\t%d\t%d\t%d\t%d\n", name, manifests, size,
			c.NumChunkRefs, c.NumInline, c.InlinedBytes, c.NumNative, c.NativeBytes, c.NumVirtual, c.VirtualBytes)
	}
	for _, a := range st.Arrays {
		row(a.Path, a.NumManifests, a.ManifestSizeBytes, a.chunkCounts)
	}
	row(fmt.Sprintf("total (%d arrays)", st.Total.NumArrays), st.Total.NumManifests, st.Total.ManifestSizeBytes, st.Total.chunkCounts)
	if err := tw.Flush(); err != nil {
		return err
	}
	if len(st.VirtualLocations) > 0 {
		fmt.Fprintln(w, "virtual chunk locations:")
		tw = tabwriter.NewWriter(w, 0, 0, 2, ' ', 0)
		fmt.Fprintln(tw, "  prefix\tchunk refs\tbytes")
		for _, l := range st.VirtualLocations {
			fmt.Fprintf(tw, "  %s\t%d\t%d\n", l.Prefix, l.NumChunkRefs, l.VirtualBytes)
		}
		return tw.Flush()
	}
	return nil
}

// printStorageStats prints a repository's chunk storage, as
// chunk_storage_stats gives it.
func printStorageStats(w io.Writer, st icechunk.ChunkStorageStats, asJSON bool) error {
	if asJSON {
		return json.NewEncoder(w).Encode(map[string]uint64{
			"native_bytes": st.NativeBytes, "virtual_bytes": st.VirtualBytes, "inlined_bytes": st.InlinedBytes,
			"non_virtual_bytes": st.NonVirtualBytes(), "total_bytes": st.TotalBytes(),
		})
	}
	tw := tabwriter.NewWriter(w, 0, 0, 2, ' ', 0)
	for _, l := range []struct {
		name string
		n    uint64
	}{
		{"native_bytes", st.NativeBytes}, {"virtual_bytes", st.VirtualBytes}, {"inlined_bytes", st.InlinedBytes},
		{"non_virtual_bytes", st.NonVirtualBytes()}, {"total_bytes", st.TotalBytes()},
	} {
		fmt.Fprintf(tw, "%s\t%d\n", l.name, l.n)
	}
	return tw.Flush()
}

// chunkJSON describes a chunk ref for chunks -json.
type chunkJSON struct {
	Coords       []uint32 `json:"coords"`
	Kind         string   `json:"kind"`
	ChunkID      string   `json:"chunk_id,omitempty"`
	Location     string   `json:"location,omitempty"`
	Offset       uint64   `json:"offset"`
	Length       uint64   `json:"length"`
	ETag         string   `json:"etag,omitempty"`
	LastModified string   `json:"last_modified,omitempty"`
}

func chunkEntryJSON(e icechunk.ChunkEntry) chunkJSON {
	c := chunkJSON{Coords: e.Coords, Kind: e.Ref.Kind.String(), Offset: e.Ref.Offset, Length: e.Ref.Size()}
	switch e.Ref.Kind {
	case icechunk.NativeChunk:
		c.ChunkID = e.Ref.ID.String()
	case icechunk.VirtualChunk:
		c.Location, c.ETag = e.Ref.Location, e.Ref.ETag
		if !e.Ref.LastModified.IsZero() {
			c.LastModified = e.Ref.LastModified.UTC().Format("2006-01-02T15:04:05Z")
		}
	}
	return c
}

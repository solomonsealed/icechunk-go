package main

import (
	"bytes"
	"compress/gzip"
	"context"
	"encoding/json"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"sync"
	"testing"

	icechunk "github.com/solomonsealed/icechunk-go"
	"github.com/solomonsealed/icechunk-go/storage"
)

// oracleStats is what testdata/oracle records of a fixture, as
// icechunk-python reads it, that stats counts: per snapshot, its manifest
// files and arrays; per manifest, the chunk refs of each array, counted as
// Repository.inspect_manifest counts them; per array, its chunk refs.
type oracleStats struct {
	Meta struct {
		Path string `json:"path"`
	} `json:"_meta"`
	Repo struct {
		Branches map[string]string `json:"branches"`
	} `json:"repo"`
	Manifests map[string]struct {
		Arrays []struct {
			NodeID     string `json:"node_id"`
			NumInline  int    `json:"num_inline"`
			NumNative  int    `json:"num_native"`
			NumVirtual int    `json:"num_virtual"`
		} `json:"arrays"`
	} `json:"manifests"`
	Snapshots map[string]struct {
		Manifests []struct {
			ID        string `json:"id"`
			SizeBytes uint64 `json:"size_bytes"`
		} `json:"manifests"`
		Nodes []struct {
			Path         string `json:"path"`
			ID           string `json:"id"`
			Type         string `json:"type"`
			Content      string `json:"content"`
			ManifestRefs []struct {
				ID string `json:"id"`
			} `json:"manifest_refs"`
		} `json:"nodes"`
	} `json:"snapshots"`
	Arrays map[string]struct {
		Refs [][]any `json:"refs"` // coords, kind, id or location, offset, length, digest
	} `json:"arrays"`
}

// The stats of the main branch of every fixture agree with what
// icechunk-python reads: manifests and their sizes, chunk refs by kind as
// inspect_manifest counts them, and their bytes.
func TestStatsAsPython(t *testing.T) {
	files, _ := filepath.Glob("../../testdata/oracle/*.json.gz")
	if len(files) == 0 {
		t.Skip("no oracle files")
	}
	for _, file := range files {
		var o oracleStats
		f, err := os.Open(file)
		if err != nil {
			t.Fatal(err)
		}
		zr, err := gzip.NewReader(f)
		if err == nil {
			err = json.NewDecoder(zr).Decode(&o)
		}
		f.Close()
		if err != nil {
			t.Fatal(err)
		}
		t.Run(strings.TrimSuffix(filepath.Base(file), ".json.gz"), func(t *testing.T) {
			ctx := context.Background()
			repo, err := icechunk.Open(ctx, storage.NewLocal("../../"+o.Meta.Path), nil)
			if err != nil {
				t.Fatal(err)
			}
			sid := o.Repo.Branches["main"]
			got, err := statsOf(ctx, session(ctx, repo, sid), "/")
			if err != nil {
				t.Fatal(err)
			}
			snap := o.Snapshots[sid]
			sizes := map[string]uint64{}
			for _, m := range snap.Manifests {
				sizes[m.ID] = m.SizeBytes
			}
			var want []arrayStats
			var total uint64
			for _, n := range snap.Nodes {
				if n.Type != "array" {
					continue
				}
				a := arrayStats{Path: n.Path}
				for _, mr := range n.ManifestRefs {
					a.NumManifests++
					a.ManifestSizeBytes += sizes[mr.ID]
					for _, c := range o.Manifests[mr.ID].Arrays {
						if c.NodeID == n.ID {
							a.NumInline += c.NumInline
							a.NumNative += c.NumNative
							a.NumVirtual += c.NumVirtual
						}
					}
				}
				a.NumChunkRefs = a.NumInline + a.NumNative + a.NumVirtual
				for _, r := range o.Arrays[n.Content].Refs {
					length := uint64(r[4].(float64))
					switch r[1] {
					case "inline":
						a.InlinedBytes += length
					case "native":
						a.NativeBytes += length
					case "virtual":
						a.VirtualBytes += length
					}
				}
				want = append(want, a)
			}
			for _, m := range snap.Manifests {
				total += m.SizeBytes
			}
			slices.SortFunc(want, func(a, b arrayStats) int { return strings.Compare(a.Path, b.Path) })
			if !slices.Equal(got.Arrays, want) {
				t.Errorf("arrays:\n got %+v\nwant %+v", got.Arrays, want)
			}
			if got.Total.NumManifests != len(snap.Manifests) || got.Total.ManifestSizeBytes != total {
				t.Errorf("total: %d manifests, %d bytes; the snapshot lists %d, %d bytes",
					got.Total.NumManifests, got.Total.ManifestSizeBytes, len(snap.Manifests), total)
			}
		})
	}
}

// countingManifests counts reads of manifests and chunks.
type countingManifests struct {
	*storage.Local
	mu                sync.Mutex
	manifests, chunks int
}

func (c *countingManifests) Get(ctx context.Context, key string, opts *storage.GetOptions) ([]byte, error) {
	c.mu.Lock()
	switch {
	case strings.HasPrefix(key, "manifests/"):
		c.manifests++
	case strings.HasPrefix(key, "chunks/"):
		c.chunks++
	}
	c.mu.Unlock()
	return c.Local.Get(ctx, key, opts)
}

// stats reads the manifests of the arrays under its path, and no chunk.
func TestStatsReadsManifestsOnly(t *testing.T) {
	ctx := context.Background()
	st := &countingManifests{Local: storage.NewLocal("../../testdata/upstream/split-repo-v2")}
	repo, err := icechunk.Open(ctx, st, &icechunk.Options{CacheBytes: -1})
	if err != nil {
		t.Fatal(err)
	}
	s := session(ctx, repo, "main")
	got, err := statsOf(ctx, s, "group1/split")
	if err != nil {
		t.Fatal(err)
	}
	n, err := s.Node("/group1/split")
	if err != nil {
		t.Fatal(err)
	}
	if len(got.Arrays) != 1 || got.Arrays[0].NumManifests != len(n.Array.Manifests) || st.manifests != len(n.Array.Manifests) || st.chunks != 0 {
		t.Errorf("%+v: read %d manifests of %d, and %d chunks", got.Arrays, st.manifests, len(n.Array.Manifests), st.chunks)
	}
	var out bytes.Buffer
	if err := printStats(&out, got, false); err != nil {
		t.Fatal(err)
	}
	if !strings.Contains(out.String(), "/group1/split") || !strings.Contains(out.String(), "total (1 arrays)") {
		t.Errorf("output:\n%s", out.String())
	}
}

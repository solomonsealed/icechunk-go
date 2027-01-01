package storage_test

import (
	"context"
	"fmt"
	"math/rand/v2"
	"os"
	"path"
	"path/filepath"
	"slices"
	"strings"
	"testing"

	"github.com/solomonsealed/icechunk-go/storage"
)

// Local.List returns the keys that start with a prefix, wherever in a name
// the prefix ends. Links are keys like files, also those to a directory.
func TestLocalListPrefixes(t *testing.T) {
	ctx := context.Background()
	names := []string{"a", "ab", "a.b", "a b", "a-b", "a%2Fb", "é", ".a", "refs", "branch.main", "ref.json"}
	for seed := range uint64(20) {
		rng := rand.New(rand.NewPCG(seed, 0))
		root := t.TempDir()
		var keys []string
		var fill func(dir string, depth int)
		fill = func(dir string, depth int) {
			for _, i := range rng.Perm(len(names))[:rng.IntN(5)] {
				key := path.Join(dir, names[i])
				p := filepath.Join(root, filepath.FromSlash(key))
				var err error
				switch kind := rng.IntN(8); {
				case kind < 4 && depth < 4:
					if err = os.Mkdir(p, 0o755); err == nil {
						fill(key, depth+1)
					}
				case kind < 6:
					keys = append(keys, key)
					err = os.WriteFile(p, nil, 0o644)
				default: // to a directory above it, to a neighbour or to nothing
					keys = append(keys, key)
					err = os.Symlink([]string{"..", names[rng.IntN(len(names))], "nothing"}[rng.IntN(3)], p)
				}
				if err != nil {
					t.Fatal(err)
				}
			}
		}
		fill("", 0)
		slices.Sort(keys)
		prefixes := map[string]bool{"": true, "/": true, ".": true, "./": true, "../": true, "missing": true}
		for _, key := range keys {
			for i := range len(key) + 1 {
				prefixes[key[:i]], prefixes[key[:i]+"/"], prefixes[key[:i]+"b"] = true, true, true
			}
		}
		st := storage.NewLocal(root)
		for prefix := range prefixes {
			var want []string
			for _, key := range keys {
				if strings.HasPrefix(key, prefix) {
					want = append(want, key)
				}
			}
			if got, err := st.List(ctx, prefix); err != nil || !slices.Equal(got, want) {
				t.Fatalf("tree %d with the keys %q: List(%q) = %q, %v, want %q", seed, keys, prefix, got, err, want)
			}
		}
	}
}

// Listing the refs of a repository costs the same however many chunks it has.
func TestLocalListSkipsOtherDirectories(t *testing.T) {
	allocs := func(chunks int) float64 {
		root := t.TempDir()
		for _, dir := range []string{"refs/branch.main", "refs/tag.v1", "chunks"} {
			if err := os.MkdirAll(filepath.Join(root, dir), 0o755); err != nil {
				t.Fatal(err)
			}
		}
		files := []string{"refs/branch.main/ref.json", "refs/tag.v1/ref.json"}
		for i := range chunks {
			files = append(files, fmt.Sprintf("chunks/%d", i))
		}
		for _, name := range files {
			if err := os.WriteFile(filepath.Join(root, name), nil, 0o644); err != nil {
				t.Fatal(err)
			}
		}
		st := storage.NewLocal(root)
		return testing.AllocsPerRun(5, func() {
			if keys, err := st.List(context.Background(), "refs/branch."); err != nil || !slices.Equal(keys, files[:1]) {
				t.Fatal(keys, err)
			}
		})
	}
	if few, many := allocs(1), allocs(500); many > few+10 {
		t.Errorf("listing refs/branch. takes %.0f allocations beside one chunk and %.0f beside 500", few, many)
	}
}

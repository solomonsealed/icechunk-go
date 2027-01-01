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

// The root of local storage may be a link to a directory, or "" for the current
// one. Listing found nothing then, while reading by key worked (#177).
func TestLocalListFollowsRoot(t *testing.T) {
	dir := t.TempDir()
	t.Chdir(dir)
	for _, d := range []string{"repo/refs", "other"} {
		if err := os.MkdirAll(d, 0o755); err != nil {
			t.Fatal(err)
		}
	}
	for _, f := range []string{"repo/refs/a", "repo/b"} {
		if err := os.WriteFile(f, []byte(f), 0o644); err != nil {
			t.Fatal(err)
		}
	}
	for link, to := range map[string]string{"relative": "repo", "other/up": "../repo", "absolute": filepath.Join(dir, "repo"), "twice": "other/up", "dangling": "nothing", "repo/refs/link": "../../other"} {
		if err := os.Symlink(to, link); err != nil {
			t.Fatal(err)
		}
	}
	want := []string{"b", "refs/a", "refs/link"} // a link below the root is a key
	for _, root := range []string{"repo", "relative", "./relative", "relative/", "other/up", "absolute", "twice", filepath.Join(dir, "twice")} {
		if got, err := storage.NewLocal(root).List(t.Context(), ""); err != nil || !slices.Equal(got, want) {
			t.Errorf("below %s: %q, %v, want %q", root, got, err, want)
		}
		if got, err := storage.NewLocal(root).List(t.Context(), "refs/a"); err != nil || !slices.Equal(got, want[1:2]) {
			t.Errorf("below %s: List(refs/a) = %q, %v", root, got, err)
		}
	}
	for _, root := range []string{"missing", "dangling"} {
		if got, err := storage.NewLocal(root).List(t.Context(), ""); err != nil || len(got) != 0 {
			t.Errorf("below %s: %q, %v, want nothing", root, got, err)
		}
	}
	t.Chdir("relative")
	if got, err := storage.NewLocal("").List(t.Context(), ""); err != nil || !slices.Equal(got, want) {
		t.Errorf("in the current directory: %q, %v, want %q", got, err, want)
	}
}

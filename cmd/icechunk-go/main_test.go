package main

import (
	"bytes"
	"context"
	"strings"
	"sync"
	"testing"

	icechunk "github.com/solomonsealed/icechunk-go"
	"github.com/solomonsealed/icechunk-go/storage"
)

// countingLocal is local storage that counts reads by key.
type countingLocal struct {
	*storage.Local
	mu    sync.Mutex
	reads map[string]int
}

func (c *countingLocal) Get(ctx context.Context, key string, opts *storage.GetOptions) ([]byte, error) {
	c.mu.Lock()
	c.reads[key]++
	c.mu.Unlock()
	return c.Local.Get(ctx, key, opts)
}

// info shows a spec v2 repository from one read of its repo info file.
func TestInfoReadsRepoInfoOnce(t *testing.T) {
	ctx := context.Background()
	st := &countingLocal{Local: storage.NewLocal("../../testdata/upstream/test-repo-v2"), reads: map[string]int{}}
	repo, err := icechunk.Open(ctx, st, nil)
	if err != nil {
		t.Fatal(err)
	}
	clear(st.reads)
	var out bytes.Buffer
	info(ctx, &out, repo)
	if n := st.reads["repo"]; n != 1 {
		t.Errorf("info read the repo info file %d times, want 1", n)
	}
	for _, want := range []string{
		"  main                     2768FV3XW5ZXYM84XNNG\n",
		"  my-branch                H7T8YA6KR5TH32F3PS10\n",
		"  it also works!           H7T8YA6KR5TH32F3PS10\n",
		"  it works!                QTP2RTYS5YQW8RPSQ93G\n",
		`"inline_chunk_threshold_bytes": 12`,
	} {
		if !strings.Contains(out.String(), want) {
			t.Errorf("info output lacks %q:\n%s", want, out.String())
		}
	}
}

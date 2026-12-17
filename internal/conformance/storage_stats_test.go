package conformance

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"testing"

	icechunk "github.com/solomonsealed/icechunk-go"
	"github.com/solomonsealed/icechunk-go/storage"
)

// TestPythonChunkStorageStats: Repository.ChunkStorageStats gives what
// icechunk-python's Repository.chunk_storage_stats gives on every fixture,
// or fails where it fails. testdata/oracle/storage_stats.py records the
// numbers in testdata/oracle/chunk_storage_stats.json; with ICECHUNK_PYTHON
// set, they are recorded afresh.
func TestPythonChunkStorageStats(t *testing.T) {
	file := testdata + "/oracle/chunk_storage_stats.json"
	if py := os.Getenv("ICECHUNK_PYTHON"); py != "" {
		file = filepath.Join(t.TempDir(), "chunk_storage_stats.json")
		cmd := exec.Command(py, "testdata/oracle/storage_stats.py", "--out", file)
		cmd.Dir = repoRoot // so a relative ICECHUNK_PYTHON resolves from the module root
		var stderr bytes.Buffer
		cmd.Stderr = &stderr
		if err := cmd.Run(); err != nil {
			t.Fatalf("recording with %s: %v\n%s", py, err, tail(stderr.String(), 4000))
		}
	}
	recorded, err := readStorageStats(file)
	if err != nil {
		t.Fatal(err)
	}
	for _, name := range sortedKeys(recorded) {
		if strings.HasPrefix(name, "_") {
			continue
		}
		var fx struct {
			Path  string          `json:"path"`
			Stats json.RawMessage `json:"stats"`
		}
		if err := json.Unmarshal(recorded[name], &fx); err != nil {
			t.Fatal(err)
		}
		t.Run(name, func(t *testing.T) {
			ctx := context.Background()
			repo, err := icechunk.Open(ctx, storage.NewLocal(filepath.Join(repoRoot, fx.Path)), nil)
			if err != nil {
				t.Fatal(err)
			}
			got, err := repo.ChunkStorageStats(ctx)
			var failure string
			if json.Unmarshal(fx.Stats, &failure) == nil {
				switch {
				case err == nil:
					t.Errorf("icechunk-python fails (%s), go gives %+v", failure, got)
				case failure == "error:RefNotFoundError" && !errors.Is(err, icechunk.ErrRefNotFound):
					t.Errorf("err = %v, want ErrRefNotFound (python %s)", err, failure)
				}
				return
			}
			if err != nil {
				t.Fatal(err)
			}
			var want map[string]any
			json.Unmarshal(fx.Stats, &want)
			expectSame(t, "chunk storage stats", want, map[string]any{
				"native_bytes":  got.NativeBytes,
				"virtual_bytes": got.VirtualBytes,
				"inlined_bytes": got.InlinedBytes,
			})
		})
	}
}

// readStorageStats reads the chunk storage stats storage_stats.py recorded
// in file, which must cover oracleFixtures.
func readStorageStats(file string) (map[string]json.RawMessage, error) {
	const record = "python testdata/oracle/storage_stats.py"
	var recorded map[string]json.RawMessage
	raw, err := os.ReadFile(file)
	if err == nil {
		err = json.Unmarshal(raw, &recorded)
	}
	if err != nil {
		return nil, recordingError(file, "chunk storage stats", err, record)
	}
	var errs []error
	for _, name := range oracleFixtures {
		if _, ok := recorded[name]; !ok {
			errs = append(errs, recordingError(file, "chunk storage stats of "+name, errors.New("not recorded"), record))
		}
	}
	return recorded, errors.Join(errs...)
}

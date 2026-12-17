package conformance

// Recorded answers.
//
// Without ICECHUNK_PYTHON, the comparisons with icechunk-python replay
// answers recorded from it, and need every one of them:
//
//   - testdata/generated/expected.json: the arrays of the repositories in
//     generatedArrays (testdata/generate.py);
//   - testdata/oracle/<fixture>.json.gz for every fixture in oracleFixtures,
//     and for no other (testdata/oracle/oracle.py);
//   - testdata/oracle/chunk_storage_stats.json, for every fixture in
//     oracleFixtures (testdata/oracle/storage_stats.py);
//   - testdata/writer/expected/<scenario>.json for every scenario in
//     testdata/writer/scenarios.json, and testdata/writer/initial/<scenario>
//     for every scenario that starts from a repository icechunk-python made
//     (testdata/writer/scenario.py record).
//
// A missing or unreadable one fails TestRecordings and the tests that replay
// it, with its path, what it records, the error and the command that
// records it again, rather than letting them pass with less coverage. With
// ICECHUNK_PYTHON set, the oracle and the storage stats are recorded afresh
// and must cover the same fixtures.
//
// Optional, because they need icechunk-python or an S3 endpoint while they
// run: TestWriterScenariosLive (ICECHUNK_PYTHON), TestWriteForPython
// (ICECHUNK_GO_WRITE_DIR, for testdata/check_go_writer.py) and TestWriteToS3
// (ICECHUNK_S3_ENDPOINT). The icechunk-python CI job runs them.

import (
	"errors"
	"fmt"
	"io/fs"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"testing"
)

// oracleFixtures are the fixtures testdata/oracle/oracle.py records (its
// FIXTURES).
var oracleFixtures = []string{
	"codecs-v1", "codecs-v2",
	"expire-repo-v1-by-2.0.5", "expire-repo-v2-by-working-copy",
	"features-v1", "features-v2",
	"split-repo-v1", "split-repo-v2", "split-repo-v2-migrated",
	"test-repo-v1", "test-repo-v2", "test-repo-v2-migrated",
	"virtual-v1", "virtual-v2",
}

// generatedArrays are the repositories whose arrays
// testdata/generated/expected.json records: those testdata/generate.py
// writes, but for features-v1 and features-v2, which only the oracle covers.
var generatedArrays = []string{"codecs-v1", "codecs-v2", "virtual-v1", "virtual-v2"}

// recordingError describes a required recording that is missing or does not
// read: its path, what it records, why, and the command that records it
// again, run from the module root in the environment of
// testdata/requirements.txt.
func recordingError(path, what string, err error, record string) error {
	return fmt.Errorf("%s (%s): %w; record it with testdata/requirements.txt installed: %s",
		strings.TrimPrefix(path, repoRoot+"/"), what, err, record)
}

// TestRecordings: every recording the offline tests replay is there and
// reads.
func TestRecordings(t *testing.T) {
	_, generated := readExpected(testdata)
	_, oracle := readOracles(testdata + "/oracle")
	_, stats := readStorageStats(testdata + "/oracle/chunk_storage_stats.json")
	if err := errors.Join(generated, oracle, stats, checkWriterRecordings(writerTestdata)); err != nil {
		t.Fatal(err)
	}
}

// TestRecordingsMissing: the checks fail on a checkout that lost recordings,
// with a line for each that names the file, what it records, the error and
// the command that records it.
func TestRecordingsMissing(t *testing.T) {
	write := func(t *testing.T, path, content string) {
		t.Helper()
		if err := os.MkdirAll(filepath.Dir(path), 0o755); err != nil {
			t.Fatal(err)
		}
		if err := os.WriteFile(path, []byte(content), 0o644); err != nil {
			t.Fatal(err)
		}
	}
	// expect requires err to have one line per entry of want, each starting
	// with the entry's first string and ending with its second.
	expect := func(t *testing.T, err error, want ...[2]string) {
		t.Helper()
		if err == nil {
			t.Fatalf("no error, want %d", len(want))
		}
		lines := strings.Split(err.Error(), "\n")
		if len(lines) != len(want) {
			t.Errorf("%d errors, want %d:\n%v", len(lines), len(want), err)
		}
		for _, w := range want {
			if !slices.ContainsFunc(lines, func(l string) bool { return strings.HasPrefix(l, w[0]) && strings.HasSuffix(l, w[1]) }) {
				t.Errorf("no error %q … %q in:\n%v", w[0], w[1], err)
			}
		}
	}
	const install = "; record it with testdata/requirements.txt installed: "

	t.Run("empty oracle directory", func(t *testing.T) {
		dir := t.TempDir()
		oracles, err := readOracles(dir)
		if len(oracles) != 0 || !errors.Is(err, fs.ErrNotExist) {
			t.Fatalf("read %d oracle files, err = %v; want none and fs.ErrNotExist", len(oracles), err)
		}
		var want [][2]string
		for _, name := range oracleFixtures {
			want = append(want, [2]string{
				filepath.Join(dir, name+".json.gz") + " (oracle of " + name + "): open ",
				install + "python testdata/oracle/oracle.py " + name,
			})
		}
		expect(t, err, want...)

		// A fixture the tests do not know fails too.
		write(t, filepath.Join(dir, "unknown.json.gz"), "")
		_, err = readOracles(dir)
		expect(t, err, append(want, [2]string{
			filepath.Join(dir, "unknown.json.gz") + ": fixture unknown is not in oracleFixtures; add it there, or remove the file", "",
		})...)
	})

	t.Run("missing scenario result", func(t *testing.T) {
		dir := t.TempDir()
		write(t, filepath.Join(dir, "scenarios.json"), `{
			"kept": {"steps": []},
			"lost": {"steps": []},
			"garbled": {"steps": []},
			"configured": {"config": {"inline_chunk_threshold_bytes": 0}, "steps": []}
		}`)
		for name, content := range map[string]string{
			"kept":       `{"outcomes": [], "canonical": {}}`,
			"garbled":    `{"outcomes": [`,
			"configured": `{"outcomes": [], "canonical": {}}`,
		} {
			write(t, filepath.Join(dir, "expected", name+".json"), content)
		}
		err := checkWriterRecordings(dir)
		if !errors.Is(err, fs.ErrNotExist) {
			t.Errorf("err = %v, want fs.ErrNotExist", err)
		}
		expect(t, err,
			[2]string{
				filepath.Join(dir, "expected", "lost.json") + " (scenario lost): open ",
				install + "python testdata/writer/scenario.py record lost",
			},
			[2]string{
				filepath.Join(dir, "expected", "garbled.json") + " (scenario garbled): unexpected EOF",
				install + "python testdata/writer/scenario.py record garbled",
			},
			[2]string{
				filepath.Join(dir, "initial", "configured") + " (initial repository of scenario configured): ",
				install + "python testdata/writer/scenario.py record configured",
			})
	})

	t.Run("invalid generated answers", func(t *testing.T) {
		root := t.TempDir()
		file := filepath.Join(root, "generated", "expected.json")
		regenerate := install + "python testdata/generate.py && python testdata/oracle/oracle.py && python testdata/oracle/storage_stats.py"
		_, err := readExpected(root)
		if !errors.Is(err, fs.ErrNotExist) {
			t.Errorf("err = %v, want fs.ErrNotExist", err)
		}
		expect(t, err, [2]string{file + " (generated arrays): open ", regenerate})

		write(t, file, `{"_meta": {}, "codecs-v2": "garbled"}`)
		_, err = readExpected(root)
		expect(t, err, [2]string{file + " (generated arrays): codecs-v2: json: cannot unmarshal string", regenerate})

		write(t, file, `{"_meta": {}, "codecs-v2": {"main": {"a": {}}}, "virtual-v1": {"main": {}}}`)
		_, err = readExpected(root)
		var want [][2]string
		for _, name := range []string{"codecs-v1", "virtual-v1", "virtual-v2"} {
			want = append(want, [2]string{
				file + " (generated arrays of " + name + "): not recorded",
				install + "python testdata/generate.py " + name + " && python testdata/oracle/oracle.py " + name +
					" && python testdata/oracle/storage_stats.py",
			})
		}
		expect(t, err, want...)
	})

	t.Run("incomplete storage stats", func(t *testing.T) {
		file := filepath.Join(t.TempDir(), "chunk_storage_stats.json")
		_, err := readStorageStats(file)
		expect(t, err, [2]string{file + " (chunk storage stats): open ", install + "python testdata/oracle/storage_stats.py"})

		write(t, file, `{"_meta": {}, "codecs-v1": {}}`)
		_, err = readStorageStats(file)
		var want [][2]string
		for _, name := range oracleFixtures[1:] {
			want = append(want, [2]string{
				file + " (chunk storage stats of " + name + "): not recorded",
				install + "python testdata/oracle/storage_stats.py",
			})
		}
		expect(t, err, want...)
	})
}

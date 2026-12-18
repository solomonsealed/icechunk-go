// Package bench holds benchmarks of the main workloads, so that a change
// that adds requests, transferred bytes or allocations shows from one
// release to the next. It has no code of its own.
//
//   - BenchmarkOpen: open a repository and resolve a branch or a tag, as
//     its history and its refs grow.
//   - BenchmarkReadShard: read a small region of a large shard, cold (a
//     new repository on HTTP storage with added latency) and warm.
//   - BenchmarkCommitOneChunk: change one chunk of 10,000 under several
//     manifest split sizes, and what the commit rewrites.
//   - BenchmarkFirstChunks: enumerate the first 100 of about a million
//     chunk references, and stop.
//   - BenchmarkConcurrentCommits: commit from several sessions at once,
//     with disjoint and overlapping writes.
//   - BenchmarkReadRegion: read a region into Go values: an NDArray, a new
//     slice, a slice reused across reads, or one decoded chunk at a time.
//     The stream consumes the entire selection and releases each chunk before
//     continuing. B/op and allocs/op measure cumulative allocations per read.
//
// Besides time and allocations, they report the storage requests and bytes
// per operation: reqs/op and get-B/op for reads; chunk-B/op, manifest-B/op
// and meta-B/op (snapshots, transaction logs, the repo info file and its
// backup) for writes; rebases/op and conflicts/op for concurrent commits.
// Storage is in memory, except for the cold reads.
//
// Run them, and record the result with the commit it was measured at:
//
//	go test -run '^$' -bench . -count 10 ./internal/bench | tee bench-$(git describe --always --dirty).txt
//
// Then compare two records with benchstat
// (golang.org/x/perf/cmd/benchstat), on the same machine:
//
//	benchstat bench-v0.1.0.txt bench-$(git describe --always --dirty).txt
package bench

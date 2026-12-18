# Contributing to icechunk-go

Clone the repository and use the Go version declared in [go.mod](go.mod) or newer.
Start with [ExampleSession_Commit](example_test.go) and the
[icezarr examples](icezarr/example_test.go) to see how sessions and arrays fit
together. Run the examples on their own with `GOWORK=off go test -run '^Example' . ./icezarr`.

## Check your change

- **Offline Go checks.** Run `./scripts/check` from a clean checkout. This is
  the Linux CI check for formatting, module tidiness, vet, race tests and replay
  of the recorded icechunk-python results. It disables `go.work` and live
  comparisons. Its dependency guard keeps zarr-go out of the root package's
  import graph so readers of Icechunk history and encoded chunks can build without
  the Zarr codecs. Keep Zarr integration in `icezarr`.
- **Live Python comparison.** Follow [the README's test instructions](README.md#how-it-is-built-and-tested)
  to install the pinned Python environment and set `ICECHUNK_PYTHON`. Use
  `ICECHUNK_STRICT=1` as CI does to fail on known discrepancies too. Record any
  fixture or oracle changes and how you produced them.
- **JavaScript and WebAssembly.** For Worker or portability changes, run the
  `js/wasm` tests under Node as shown in [CI](.github/workflows/ci.yml). For
  changes that need an R2 binding, use the README's separate workerd command.
  CI also lists the checks and test environments for the nested modules.
- **Nested modules.** `storage/gcsstore`, `storage/azurestore` and
  `examples/exergy-zarr` build against this checkout through a `replace`.
  If one starts using an API that is newer than the icechunk-go version its
  `go.mod` requires, raise that requirement to a published version or a
  pushed commit. Then check the module with `scripts/check-required-version DIR`,
  which builds a copy of it without the `replace`, as CI does.

For session or storage changes, cover cancellation, partial writes and concurrent
updates. A successful commit publishes the snapshot when it moves the branch
tip. A reader opening the branch can then see it, while an existing read session
keeps its snapshot. A failed write or refused commit can leave uploaded objects
unreferenced. An interrupted read can be retried with a fresh context. If a commit
returns an error after a request may have reached storage, refresh the repository
and check branch history for the intended commit before retrying. A rebasing
commit can reapply disjoint changes, and `Repository.Transaction` calls its
callback only once. Describe how the change affects those guarantees.

For adapter changes, check key presence and typed range errors with the
[MemoryStore comparison from #52](https://github.com/solomonsealed/icechunk-go/issues/52).
Also check that cancellation and storage failures keep their own errors.

```sh
GOWORK=off go test -run '^TestStore(LikeMemoryStore|GetPreservesReadErrors)$' ./icezarr
```

## Open a pull request

Base independent PRs on current `main`. If a change depends on another PR, base
it on that PR's head and target the parent branch. Link the parent and record the
merge order. After the parent lands, recheck the base, incremental diff and
tests before retargeting. For a change spanning repositories, link the provider
PR and test the consumer with a fetchable module version and `GOWORK=off`.

## Check a release candidate

Record the candidate commit, Go version, tested platforms, dependency changes,
migration notes, compatibility results and a downstream test result. Give the
reason if a downstream test does not apply. See
[#46](https://github.com/solomonsealed/icechunk-go/issues/46) for the Zarr
dependency transition.

To smoke test the GeoZarr adapter, use a disposable checkout of
[geozarr-go](https://github.com/solomonsealed/geozarr-go) and substitute the
candidate tag or pushed commit SHA below. Record the GeoZarr revision and the
selected module versions with the test result.

```sh
candidate=YOUR_TAG_OR_PUSHED_COMMIT_SHA
GOWORK=off go get "github.com/solomonsealed/icechunk-go@$candidate"
GOWORK=off go list -m github.com/solomonsealed/icechunk-go github.com/solomonsealed/zarr-go
GOWORK=off go test ./icechunksrc
```

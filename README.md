# icechunk-go

A pure-Go implementation of [Icechunk](https://icechunk.io), reader and
writer, using [zarr-go](https://github.com/solomonsealed/zarr-go) for
Zarr arrays. It runs natively, and in Cloudflare Workers
(`GOOS=js GOARCH=wasm`, ~2.8 MB gzipped).

Go and icechunk-python/Rust can work on the same repositories: the Go writer
produces files upstream reads and verifies, and it commits on top of
upstream-written history (both directions are tested). Repository
maintenance (garbage collection, expiration, configuration other than
manifest splitting, migrations from spec v1) stays with the official
library; see
[`examples/python-writer`](examples/python-writer).

See [CONTRIBUTING.md](CONTRIBUTING.md) for local checks and pull requests.

## Quick start

```sh
go get github.com/solomonsealed/icechunk-go
```

icechunk-go needs Go 1.26 or later. The snippets below leave out error
handling. Runnable versions with it are examples in the package
documentation ([`example_test.go`](example_test.go) and
[`icezarr/example_test.go`](icezarr/example_test.go)), and `go test` runs
them.

Write an array and commit it:

```go
import (
	icechunk "github.com/solomonsealed/icechunk-go"
	"github.com/solomonsealed/icechunk-go/icezarr"
	"github.com/solomonsealed/icechunk-go/storage"
	zarr "github.com/solomonsealed/zarr-go"
)

repo, err := icechunk.Create(ctx, storage.NewLocal("./weather"), nil)
s, err := repo.WritableSession(ctx, "main")
temp, err := icezarr.CreateArray(ctx, s, "temperature", zarr.ArraySpec{
	Shape: []uint64{365, 90, 180}, ChunkShape: []uint64{1, 90, 180}, // a chunk a day
	DataType: "float32", FillValue: math.NaN(),
	DimensionNames: []string{"time", "lat", "lon"},
	Attributes: map[string]any{"units": "degC"},
}, nil)                                                    // default codecs: bytes + zstd
day, err := zarr.FromSlice([]uint64{1, 90, 180}, values)   // values []float32
err = temp.Write(ctx, []uint64{0, 0, 0}, day)
id, err := s.Commit(ctx, "add day 0", nil)
```

Read a region into Go values:

```go
repo, err := icechunk.Open(ctx, storage.NewLocal("./weather"), nil)
s, err := repo.ReadonlySession(ctx, icechunk.AtBranch("main")) // or AtTag, AtSnapshot, AtRef
temp, err := icezarr.OpenArray(ctx, s, "temperature", nil)
region, err := temp.Read(ctx, []uint64{0, 0, 0}, []uint64{1, 90, 180}) // start, count
values, err := zarr.Convert[float32](region)                           // row-major
```

Or work on a session with zarr-go's own API (groups, `Append`, `Resize`,
`SetAttributes`) through an [`icezarr`](icezarr) store:

```go
s, err := repo.WritableSession(ctx, "main")
temp, err := zarr.OpenArray(ctx, icezarr.NewStore(s), "temperature", nil)
err = temp.Append(ctx, day, 0)                       // grows time, writes the day
err = temp.SetAttributes(ctx, map[string]any{"units": "degC", "updated": today})
id, err := s.Commit(ctx, "add a day", nil)
```

Other Zarr libraries can use `Session.Store()` in the same way. It is the
session as a Zarr v3 key/value store with upstream's keys (`Get`,
`GetRange`, `Set`, `SetIfNotExists`, `Delete`, `Size`, `ListDir`,
`WalkKeys`), which `icezarr` adapts for zarr-go. `Session.ArrayHandle`
reads and writes the encoded chunks of one array, bound to its node, as
`icezarr.OpenArray` does. The `icechunk` package itself does not depend
on zarr-go: programs that only need Icechunk, such as ones that read
history or copy encoded chunks, do not build zarr-go's codecs in.
[`examples/exergy-zarr`](examples/exergy-zarr) adapts `Session.Store()`
for another Go library,
[exergy-dev/zarr-go](https://pkg.go.dev/github.com/exergy-dev/zarr-go), in
a module of its own. Its tests cover what such an adapter translates
(missing keys, byte ranges, listing, creates, deletes) and compare its
reads with `icezarr.OpenArray`'s.

[`examples/go-writer`](examples/go-writer) is a complete program that
appends a day of data per run, to a local directory or an R2 bucket. It is
the Go counterpart of [`examples/python-writer`](examples/python-writer),
and either can append to a repository the other wrote.

## Compatibility

| | |
|---|---|
| Icechunk | The format and behaviour of icechunk 2.4.2 (`icechunk.CompatibleVersion`). Reads spec 1, 2 and 2.1 repositories and writes spec 2. |
| Tested against | icechunk-python 2.4.2 with zarr-python 3.4.2, numcodecs 0.17.1, numpy 2.5.5 and zarr-template 0.2.0 ([`testdata/requirements.txt`](testdata/requirements.txt)) |
| Zarr | v3, through [zarr-go](https://github.com/solomonsealed/zarr-go) at the version in [`go.mod`](go.mod) |
| Go | 1.26 or later |
| Platforms | Linux and macOS (tested in CI), Windows (built in CI), and `js/wasm` for Cloudflare Workers (tested under Node and in workerd) |

| Operation | Spec 1 | Spec 2 |
|---|---|---|
| Read snapshots, arrays, refs and history | Yes | Yes |
| Read the repo info file and the ops log | n/a | Yes |
| Commit, with or without rebase | No: upgrade with icechunk-python | Yes |
| Create, reset and delete branches and tags | No | Yes |
| Set manifest splitting rules and rewrite manifests | No | Yes |
| Honour feature flags and repository status | n/a | Yes; set them with icechunk-python |
| Amend commits, move nodes, garbage collection, expiration, other configuration | No | No: use icechunk-python |

[Limitations](#limitations) has the details.

## Features

- **Spec versions 1, 2 and 2.1**, including repositories migrated from v1 to
  v2, manifest splitting, expired repositories, and the v1 `refs/` layout.
  icechunk-python 0.2.0 to 1.1.2 stored nodes in an order in which upstream
  does not find all of those with names such as `a-b` or `t.2m`. This library
  finds them.
- **Inline, native and virtual chunks.** This includes dictionary-compressed
  virtual chunk locations, and ETag / last-modified checksums enforced as
  conditional reads.
- **Branches, tags (deleted tags hidden), snapshot ids, ancestry, commit and
  repository metadata** (MessagePack in v1, FlexBuffers in v2), plus repo
  config, status and the whole ops log (`Repository.OpsLog` follows it into
  older repo info files). `Repository.Diff` lists what the commits from a
  snapshot to a later one did (nodes created, deleted, updated and moved,
  and chunks written), from their transaction logs, as upstream's
  `Repository.diff`. As upstream, spec v2 opens only snapshots the repo
  info lists: not those of expired history, nor the ones icechunk 2.3 writes
  for forked sessions until they are merged. Spec v1 refs are found under the percent-encoded
  keys upstream stores them at, and `zarr.json` attributes keep integers
  exact, as in Python.
- **Zarr v3 arrays**: region reads into N-d results, typed accessors and a
  Zarr key/value view (`Store`) using upstream's key layout. Besides
  upstream's listings, `Store.WalkKeys` yields keys by string prefix as it
  finds them, reading only the manifests that can hold matching chunks, so
  a caller can stop early with bounded memory. `Session.FS`, also a Go
  addition, makes a read-only session's snapshot an `io/fs` file system of
  those keys, for `fs.WalkDir`, `http.FileServerFS` or zarr-go's
  `FSStore`; its files read chunks by range, and read ahead in a chunk that
  is read in order. `icezarr.NewStore` makes a
  session a zarr-go store, as icechunk-python's `session.store` is a
  zarr-python store, so zarr-go's own `OpenArray`, `CreateArray`, groups,
  `Append`, `Resize` and `SetAttributes` work on a repository. Creating a
  node with `Overwrite` clears the path as zarr-python does on
  `session.store`, through `Store.DeleteDir`.
  Arrays come from [zarr-go](https://github.com/solomonsealed/zarr-go): every
  zarr-python data type and codec (plus the zarr-extensions types such as
  bfloat16 and float8), sharding with partial reads and writes, regular and
  rectilinear grids, NumPy-style selections (`Array.Get`,
  `GetCoordinates`, `GetMask`, `GetBlocks` and their `Set` counterparts),
  and regions read into and written from Go slices (`zarr.ReadInto`,
  `ReadSlice`, `WriteFrom`). `zarr.RegisterCodec` adds codecs. Metadata
  older zarr-python releases stored is read as zarr-python 3.4.2 reads it
  (chunk sizes of 0 as 1, float rectilinear edges as integers), and a
  repair that moves chunks is stored before the first chunk write, as
  zarr-python does through upstream's store.
- **Storage backends**: local files and memory (`storage`); plain HTTP(S) and
  S3-compatible APIs with SigV4 for AWS, R2, MinIO, GCS interop and Tigris
  (`storage/httpstore`); R2 bindings and the Workers `fetch` API
  (`cfworker`); Google Cloud Storage through Google's SDK, with service
  accounts, workload identity and the other native credentials of
  upstream's `gcs_storage` ([`storage/gcsstore`](storage/gcsstore)); and
  Azure Blob Storage through Microsoft's SDK, with Microsoft Entra ID,
  access keys and SAS tokens ([`storage/azurestore`](storage/azurestore)).
  The cloud SDKs live in their own modules. `storage.WithPrefix` roots any of
  them at a prefix, keeping what it can do (writes, copies, modification
  times).
- **Lookups that ask whether anything has changed**, as icechunk-python's do.
  Each lookup of a branch, a tag or a snapshot id asks the store for the repo
  info file of a spec v2 repository, which lists every snapshot, and so shows
  the latest commit. S3-compatible stores, R2, GCS, Azure and web servers with
  ETags send the file only if it has changed since the last lookup
  (`If-None-Match`), and only then is it decoded again. `Options.RepoInfoTTL`
  saves the requests as well, for programs that can do with an older state.
- **Request attribution**, as in icechunk 2.3: every request names itself in
  its `User-Agent` header, with the array path and chunk coordinates it is
  for and the optional `Options.Attribution` labels (client, workload,
  principal), e.g. `weatherlib/0.9 icechunk/2.4.2 (workload=nightly;
  array=g/temperature; chunk=0/1/2)`. The product token is upstream's, at
  the release this module is aligned with (`icechunk.CompatibleVersion`).
- **A size limit for metadata files**, off by default as upstream has none:
  with `Options.MaxMetadataSize`, a repo info file, snapshot, manifest or
  transaction log that decompresses to more than the limit is refused with
  `ErrMetadataTooLarge`, and one that is itself larger is not downloaded to
  its end. zstd can expand a file more than 30,000 times, so
  set it where repositories are not trusted or memory is short (the example
  Worker sets 64 MiB). As upstream, a dictionary-compressed virtual chunk
  location of more than 1,024 bytes is refused. The FlexBuffers in those
  files (the repository config, and snapshot and repository metadata) can
  point many times at one vector or map, and so decode to far more than
  they hold. Here one that decodes to more than its own size is refused with
  `ErrFormat`, limit or not. Shared keys and strings count once, so the
  FlexBuffers that upstream writes are read. The limit therefore bounds what
  they decode to as well.
- **An HTTP service** (`serve`): JSON API plus a read-only Zarr store, so
  zarr-python, zarrita.js and similar clients can read a repository through a
  Worker, and optional token-protected endpoints that create and write arrays
  (a write without the token is answered before its body is read).
  A `GET` reads a spec v2 repository's repo info file once, whether its ref
  is a branch, a tag or a snapshot id, and `HEAD` on a Zarr key answers from
  the snapshot and manifests without fetching the chunk (a virtual chunk's
  source is checked with a one-byte read, so `HEAD` fails as `GET` would once
  it has changed).

### Writing (spec v2)

- `Create` a repository (`CreateWithConfig` to set its manifest splitting),
  open a `WritableSession` on a branch, create groups
  and arrays (from a `zarr.ArraySpec` or a raw `zarr.json`), write chunks,
  virtual references and deletions, then `Commit` with metadata. Reads in a
  writable session see its uncommitted changes. A `zarr.json` is accepted
  or refused (`ErrInvalidMetadata`) as upstream's store does, and its chunk
  grid counted the same way; one that is not UTF-8, which upstream can store
  and zarr-python then cannot read, is refused too. As upstream, a repository
  whose status is not online refuses `WritableSession` before anything is
  written, and the commits of sessions opened earlier, with
  `ErrRepositoryNotOnline` giving the status's reason.
- Commits follow upstream's protocol: chunks, manifests, transaction log and
  snapshot are written first, then the repo info file is replaced with a
  conditional write (after backing it up to `overwritten/`), retrying when
  another writer got there first, as many times as the repository's
  `repo_update_retries` config allows (upstream's defaults: 100 tries, the
  first 5 retries immediate, then backing off from 50 ms up to 30 s). With
  `CommitOptions{Rebase: true}` a
  commit whose branch moved is re-applied on the new tip unless the
  intervening transaction logs touched the same nodes or chunks. It writes
  only those manifests again that take chunks from ones that the other commits
  changed. Like
  upstream, such commits record the rebases they took in their metadata
  (`"__icechunk": {"rebase_attempts": n}`).
- Commit metadata is stored as JSON values (upstream parses it as JSON):
  structs become objects and `[]byte` a base64 string. Writes are refused
  when the local clock is more than 10 minutes off the object store's, as
  upstream does, since future timestamps would block other writers.
- Every string has to be UTF-8, as upstream's are: commit messages and
  metadata, the names of branches and tags, the paths and `zarr.json` of
  nodes and the attributes given to `CreateGroup`, the locations and ETags of
  virtual chunks and the patterns of split rules. Any other is refused with
  `ErrNotUTF8` before anything is stored. icechunk-python opens no metadata
  file with such a message, name or path, so a single commit message would
  shut it out of the repository. Strings that are UTF-8 are stored as they
  are, also empty ones and those with control characters. Only a key inside a
  metadata value cannot hold a zero byte, which ends keys in FlexBuffers.
- Branches and tags: create, reset and delete, honouring the repository's
  status and feature flags. The ops log and everything else in the repo info
  file are carried over byte-for-byte. `ResetBranchFrom` resets a branch
  only if it is still at a given snapshot, as upstream's `reset_branch` with
  `from_snapshot_id`, and otherwise fails with a `*ConflictError`.
- Feature flags, as in icechunk 2.4: an operation the repository has
  switched off is refused as upstream refuses it, with a
  `*FeatureDisabledError` naming the flag (`errors.Is(err,
  ErrFeatureDisabled)`). `commit` refuses writable sessions and the commits
  of sessions opened earlier. `create_new_nodes`, `delete_nodes`,
  `update_chunks`, `update_array_metadata` and `update_group_metadata`
  refuse the commits that hold such changes, before anything is uploaded
  and again when the repo info file is updated. Chunks of an array the
  commit creates need only `create_new_nodes`, and resizing an array to
  fewer chunks needs `update_chunks` too. `rebase` refuses the commits that
  have to rebase, and `create_branch`, `reset_branch`, `delete_branch`,
  `create_tag` and `delete_tag` their operations. `update_config` refuses
  `SetManifestSplitting`, and `rewrite_manifests` `RewriteManifests`.
  Flags are set with icechunk-python (`Repository.set_feature_flag`).
- Manifest splitting, as upstream. `CreateWithConfig` stores splitting
  rules in a new repository and `SetManifestSplitting` replaces those of an
  existing one, keeping its other settings and logging a `ConfigChanged`
  update (upstream's `save_config`). Rules are typed after upstream's
  conditions (`AnyArray`, `PathMatches`, `NameMatches`, `And`, `Or`;
  `AnyDim`, `Axis`, `DimensionName`) and stored as icechunk-python stores
  them, FlexBuffer types included. Every rule matching an array applies,
  each dimension taking its split size from the first of them with a
  condition matching it.
  A commit writes a manifest for each split it changes, with the bounding
  box of its chunks as extents, and keeps the others; an array's manifests
  are re-split by the current rules whenever it changes. `RewriteManifests`
  (upstream's `rewrite_manifests`) re-splits every array in one commit
  that writes no chunk. Sessions keep the rules of the repository when they
  were opened, as upstream's do.
- `zarr.Array.Write` and `Set` write regions and selections (partly covered
  chunks are read-modified-written; chunks holding only the fill value are
  deleted, as zarr-python does; in shards only the touched inner chunks are
  re-encoded), with encoders for every codec.
- Writable storage (`storage.Writer`): memory, local files (atomic renames,
  conditional writes serialized with a file lock), S3-compatible APIs
  (`If-Match` / `If-None-Match`), R2 bindings and fetch-based S3 in Workers.
- Writes apply the repository's storage settings as upstream does: those
  persisted in its config, overridden by `Options.StorageSettings`. That
  means storage classes (`storage_class`, `metadata_storage_class`,
  `chunks_storage_class`), and with `unsafe_use_metadata` (the default
  except for repositories upstream created on local files) the object
  metadata upstream stamps: `icspecver`, `icclient`, `icfiletype` and
  `iccompalg` on snapshots, manifests, transaction logs and the repo info
  file. Like file headers, `icclient` names upstream's client at the
  release this module is aligned with (`ic-2.4.2`). A conditional write of the repo info file carries a write id
  (`icechunkwriteid`): when it fails with a failed condition or a lost
  response, the store reads the object back, and the write succeeded if
  the object holds that id. Repo info backups are server-side copies where
  the store supports them (S3 `CopyObject`, conditional on the version
  read), keeping the original's metadata.
- Requests the store throttles are retried, as upstream's S3 client does:
  HTTP 408, 429 (R2's answer to concurrent writes to one key),
  499 and 5xx, `CopyObject` errors with a throttling code in a 200
  response, and the R2 binding's errors 10001, 10043 and 10058. Retries
  follow the repository's `storage.retries`, persisted and overridden by
  `Options.StorageSettings.Retries` (upstream's defaults: 10 tries, waiting
  a random fraction of 100 ms, doubled at each retry up to 3 min). Each try
  is signed anew, and a retried repo info write that had in fact landed is
  recognised by its write id. Once the tries run out, the error wraps
  `storage.ErrThrottled`. Storages used without a repository retry with
  upstream's defaults, or as `storage.WithRetries` sets on the context.

## More usage

Opening a repository on S3, with a source for its virtual chunks and
labels for the bucket owner's access logs:

```go
import (
	icechunk "github.com/solomonsealed/icechunk-go"
	"github.com/solomonsealed/icechunk-go/icezarr"
	"github.com/solomonsealed/icechunk-go/storage"
	"github.com/solomonsealed/icechunk-go/storage/httpstore"
	zarr "github.com/solomonsealed/zarr-go"
)

st := httpstore.NewS3(storage.S3Config{
	Bucket: "my-bucket", Prefix: "repos/weather", Region: "us-east-1",
	AccessKeyID: os.Getenv("AWS_ACCESS_KEY_ID"), SecretAccessKey: os.Getenv("AWS_SECRET_ACCESS_KEY"),
}, nil)
repo, err := icechunk.Open(ctx, st, &icechunk.Options{
	// Virtual chunks are only read from explicitly mapped locations.
	VirtualChunkContainers: map[string]storage.Storage{
		"s3://source-bucket/": httpstore.NewS3(storage.S3Config{Bucket: "source-bucket", Anonymous: true}, nil),
	},
	// Optional labels for the bucket owner's access logs (User-Agent).
	Attribution: icechunk.Attribution{Client: "weatherlib/0.9", Workload: "nightly-ingest"},
})
session, err := repo.ReadonlySession(ctx, icechunk.AtBranch("main")) // or AtTag, AtSnapshot, AtRef

arr, err := icezarr.OpenArray(ctx, session, "temperature", nil)
nd, err := arr.Read(ctx, []uint64{0, 0, 0}, []uint64{1, 90, 180}) // start, count
temps, err := zarr.Convert[float32](nd)                          // or nd.Values(), nd.Float64s()

for si, err := range repo.Ancestry(ctx, icechunk.AtBranch("main")) { /* commits */ }
d, err := repo.Diff(ctx, icechunk.AtTag("v1"), icechunk.AtBranch("main"))  // d.UpdatedChunks["/temperature"]
raw, err := session.Store().Get(ctx, "temperature/c/0/0/0")      // Zarr key/value view
for key, err := range session.Store().WalkKeys(ctx, "temperature/c/0/") { /* keys as found */ }
fsys, err := session.FS(ctx)                                       // io/fs view, e.g. http.FileServerFS(fsys)
```

Committing when another writer may have moved the branch, then tagging
the commit:

```go
id, err := s.Commit(ctx, "add day 0", &icechunk.CommitOptions{Rebase: true}) // re-apply on the new tip
err = repo.CreateTag(ctx, "v1", id)
```

Or let `Repository.Transaction` open the session, run a function and
commit, as upstream's `Repository.transaction` does. Nothing is committed
if the function fails, and it is called once, even when the commit
rebases:

```go
id, err := repo.Transaction(ctx, "main", "add day 1", func(s *icechunk.Session) error {
	return appendDay(ctx, s) // the writes; an error commits nothing
}, &icechunk.CommitOptions{Rebase: true})
```

Arrays opened through an `icezarr` store are bound to their path, as
zarr-python's are; those from `icezarr.OpenArray` and `icezarr.CreateArray`
are bound to their node and fail once it is replaced. Two sessions appending along one axis at once pick the same
offset, so the second commit conflicts, even with `Rebase`: open a new
session and append again.

Manifest splitting, so that no manifest holds more than 64 × 64 chunks of
an array with dimensions named lat and lon:

```go
cfg := &icechunk.RepositoryConfig{ManifestSplitting: []icechunk.SplitRule{{
	Arrays: icechunk.AnyArray(),
	Dims: []icechunk.DimSplit{
		{Dim: icechunk.DimensionName("^lat$"), NumChunks: 64},
		{Dim: icechunk.DimensionName("^lon$"), NumChunks: 64},
	},
}}}
repo, err := icechunk.CreateWithConfig(ctx, st, nil, cfg)
err = repo.SetManifestSplitting(ctx, newRules)                // later: change the rules,
id, err := repo.RewriteManifests(ctx, "main", "re-split", nil) // and re-split every array now
```

Splitting bounds what each commit rewrites. Committing the 10,000 chunks of
a 100 × 100 chunk grid one at a time writes 1.05 GB of manifests unsplit
(the last one 211 KB, about 21 bytes per chunk reference), 287 MB with
64 × 64 splits and 26 MB with 16 × 16 splits, whose manifests stay under
5.5 KB. Commits, listings of chunks, `Diff` and `ChunkStorageStats` make up to
`Options.Concurrency` (16) requests at a time for manifests and other metadata
files.

`Repository` is safe for concurrent use and meant to be long-lived. It caches
decoded snapshots and manifests (256 MiB by default), also those that it wrote
in commits. Manifests are searched in place in their flatbuffer, and a commit
copies the references that stay from there to the new ones. They are never
expanded into per-ref Go structs, which avoids the memory blowup that per-ref
objects cause on large manifests.

## Cloudflare Workers

[`examples/worker`](examples/worker) is a complete Worker in Go that serves a
repository from an R2 bucket. It has been run under `wrangler dev` (workerd
plus local R2), where zarr-python, reading every fixture array through it,
matched icechunk-python reading the same repository directly. Warm requests
take a few milliseconds. To use the reader in your own Worker:

```go
cfworker.Serve(func(ctx context.Context, r *cfworker.Request) (*cfworker.Response, error) {
	st := cfworker.NewR2(r.Env.Binding("REPO_BUCKET"), "my-repo") // or NewHTTP, NewS3 (fetch-based)
	...
})
```

The same Worker can also write (`WRITE_TOKEN`, `CREATE_IF_MISSING`): in
`wrangler dev` it created a repository in R2 and committed concurrent writes
from parallel requests, and icechunk-python read the result. Read the
[Worker README](examples/worker/README.md) for the one rule Go handlers in
Workers must follow: never wait on I/O another request started.

## CLI

```sh
go install github.com/solomonsealed/icechunk-go/cmd/icechunk-go@latest
icechunk-go info  s3://bucket/prefix
icechunk-go log   -ref main ./repo
icechunk-go ls    ./repo
icechunk-go read  -slice "0, 10:20, :" ./repo temperature
icechunk-go cat   ./repo temperature/zarr.json
icechunk-go serve -addr :8080 ./repo        # same API as the Worker (-write-token T enables writes)
icechunk-go create ./new-repo
icechunk-go branch ./repo dev main          # -delete to delete
icechunk-go tag    ./repo v1 main
icechunk-go stats  ./repo [group]           # manifests and chunk refs per array (-json for scripts)
icechunk-go stats  -all ./repo              # chunk storage of every snapshot a branch or tag reaches
icechunk-go chunks -json ./repo temperature # one chunk ref a line
```

`stats` reads manifests only, never chunks. Per array it
gives the manifests and their bytes, and the chunk refs and their bytes
by kind (inline, native, virtual), then the totals and the virtual chunks
grouped by the directory of their objects; `-json` uses the field names
of upstream's `inspect_manifest` and `chunk_storage_stats`. `stats -all` is
upstream's `Repository.chunk_storage_stats` (`Repository.ChunkStorageStats`
in Go): native chunks counted once however many snapshots share them,
virtual ones once per byte range, inline ones once per manifest.

## Limitations

- The writer handles spec v2 only (upgrade v1 repositories with
  icechunk-python). It does not compress virtual chunk locations, amend
  commits, move nodes, change status, feature flags or configuration other
  than manifest splitting, or run garbage collection and expiration.
  It refuses a virtual reference whose offset plus length is more than
  2^63-1 (upstream stores it unless it is empty), and reading the chunk of
  one in a manifest fails with `ErrFormat`.
  Virtual references are not checked against the repository's configured
  virtual chunk containers.
- Reads do not consult those containers either:
  `Options.VirtualChunkContainers` alone decides what is read. A prefix there
  also serves locations upstream refuses, such as those under a parent of a
  configured container's `url_prefix` (upstream requires authorizing exactly
  that `url_prefix`).
- Of the repository config, only manifest splitting can be set. Unlike
  upstream's `create`, `CreateWithConfig` does not store the storage's
  default settings with the rules. Split rule patterns are
  matched with Go's `regexp` and upstream's with Rust's `regex`: keep to
  the syntax both accept. Rules with a split size of 0, which upstream
  stores but cannot commit with, are refused.
- Rebase conflict detection is coarse: any commit that touched the same
  chunk, or changed or deleted the same node, conflicts. Deleting a node
  also conflicts with a commit that created a node below it, whichever
  commits first. icechunk-python 2.4.2 rebases both and leaves the new node
  without its parent.
- Metadata files are not verified as upstream verifies them, with the
  flatbuffers verifier, when it loads one. Here a file is refused when it is
  loaded (`ErrFormat`) if any of its tables lacks a field its schema
  requires (the root table of a file of zero bytes lacks them all): the repo
  info file and transaction logs are read whole, and snapshots and manifests
  are walked for it. The walk gives up on a snapshot of more than 50,000,000
  tables and on a manifest of more than 500,000,000, the verifier's limits
  upstream. It counts only the tables that have required fields, so a file
  of more tables than upstream reads may still be read. The verifier's other
  checks are not made. An offset that points outside the file is an error
  when it is followed: at load for the tables that have required fields,
  when it is read for anything else. Alignment and the encoding of strings
  are not checked. Nor is the apparent size of a file bounded, which the
  verifier bounds at 4 GiB: offsets may point at the same string or vector,
  or at ones that overlap, so that a file can hold far more than its size.
  The nodes and the metadata of a snapshot, and the repo info file, are
  decoded with each string and vector decoded once, however many offsets
  point at it; what such a file decodes to shares the slices it holds, and
  its snapshots the maps of their metadata. Strings and vectors that overlap
  without starting at the same place are each decoded, and manifests are
  decoded once for each offset: a crafted snapshot of 139 kB still lists as
  1.2 GiB of nodes, and a crafted repo info file of 5 kB still takes 1.2 GiB
  to open. What is decoded once is still written once for each offset:
  rewriting a crafted repo info file of 18 kB takes 1.8 GiB, and one that
  would come to more than 2 GiB panics. A transaction log is refused
  (`ErrFormat`) when the chunks it lists count for more bytes than it has,
  each for what it takes in a log that stores it once, as every writer
  does: a diff holds every chunk of its logs, so that decoding a shared one
  once would not bound it. Upstream reads such a log until its verifier has
  visited 50,000,000 tables.
- As upstream's store addresses only the `default` chunk key encoding with
  separator `/`, arrays with other encodings (zarr-go's `v2` and `template`
  included) are created, but writes through `zarr.Array` to them fail, as
  zarr-python's do on upstream. Go still reads and writes their chunks by
  coordinates.
- Of the repository's storage settings, only the storage classes,
  `unsafe_use_metadata` and `retries` apply. Writes are always conditional
  (`unsafe_use_conditional_*` are ignored), never multipart, and the
  concurrency and timeout settings are not used. Requests that get no
  response at all (a reset connection, a timeout) are not retried, where
  upstream's client retries some. R2 bindings cannot
  copy objects, so repo info backups there are written anew, with the
  metadata of a repo info file.
- Concurrent writers on local files must all be icechunk-go, on one machine.
  Conditional writes are serialized with a lock file (`.icechunk-go.lock`,
  using `flock` on Unix) that icechunk-python does not take, and upstream
  warns that its own local storage is not safe for concurrent commits. As
  with upstream's, network filesystems such as NFS are not supported for
  concurrent writers (nor tested here). Use object storage for anything
  shared. Taking turns on one directory works and is tested.
- `storage.NewLocal` leaves it to the system when files reach the disk, as
  icechunk-python does. If the power fails soon after a commit, the repository
  may name files that are empty or missing. `storage.NewLocalDurable` returns
  from each write once the file and its name are on the disk. On a busy
  consumer SSD that added about 0.1 s to a commit and 4 ms for each chunk. File
  systems without a journal, such as exFAT, can still lose the file `repo`
  then, whose last version is in `overwritten/`.
- The SDK sets the `User-Agent` for requests through `storage/gcsstore`
  and `storage/azurestore`.
- Not decoded: storage transformers (Icechunk arrays are Zarr v3).
- The JSON API (`serve`) encodes NaN/±Inf as `null`. The `/zarr/` endpoint
  and `format=binary` return exact bytes.

Upstream (Earthmover) recommends binding to the Rust library over
reimplementing Icechunk. This module is an independent implementation, kept
honest by the tests below. Their README invites people implementing Icechunk support to
open an issue, which is worth doing for anything long-lived.

## How it is built and tested

- `internal/fbs` is generated by `flatc` 25.12.19 (the version upstream uses)
  from verbatim copies of upstream's `.fbs` schemas. flatc's Go backend cannot
  emit fixed-size arrays, so `gen.sh` rewrites the two object-id structs into a
  layout-identical form first.
- The tests that compare Go with upstream and icechunk-python, described
  below, live in `internal/conformance`; the rest sit next to the code they
  test. Without Python, they replay answers recorded from icechunk-python
  and fail if one is missing, naming the command that records it
  (`internal/conformance/recordings_test.go` lists them).
- `testdata/upstream`: upstream's own on-disk compatibility fixtures. The tests
  assert the same facts as upstream's `test_can_read_old.py`.
- `testdata/generated`: repositories written by icechunk-python 2.4.2 (with
  zarr-python 3.4.2; `testdata/requirements.txt` pins the environment) via
  `testdata/generate.py` (every data type and codec above, sharding,
  rectilinear grids, 2000 dictionary-compressed virtual chunks, checksums,
  spec v1 and v2, and in `features-*` deleted, reset, amended, detached and
  unicode/slash-named refs, an unregistered fork snapshot, moves, resizes,
  deletions, repo metadata, status, flags and a multi-file ops log). Go must
  reproduce the SHA-256 of every array's bytes.
- Consistency with icechunk-python: `testdata/oracle/oracle.py` records what
  icechunk-python reads from every fixture above (refs, ancestry, diffs
  between every two snapshots, repo info, snapshots, manifests, every store
  key and byte range, listings, malformed keys, sessions at snapshot files
  nothing lists, chunk refs, region and per-chunk reads, and virtual chunks
  with ETag and Last-Modified checks against a local S3 endpoint). The
  `TestPython*` tests require the Go reader and the HTTP service to read
  the same.
  Deliberate differences are listed in `acceptedDivergence`, and ones not yet
  fixed in `knownInconsistencies` (these fail with `ICECHUNK_STRICT=1`).
- Corrupted flatbuffers (thousands of random mutations) must produce errors,
  never panics or runaway allocations. Every table must be refused without
  any one of the fields its schema requires, as upstream's verifier refuses
  it, and so must a file of zero bytes, which reads as a table without
  fields. Snapshots and manifests must be refused when they are loaded,
  wherever the table is: in every one of the fixtures, and in files of
  thousands of tables. The walk that checks them must answer as one written
  with the generated accessors does, on files with any vtable given to any
  table and on thousands of random mutations, and must stop at upstream's
  limit on a file whose tables are shared. The list of required fields, and
  the tables the walk visits, are checked against the schemas. The nodes of
  a snapshot must decode to what the generated accessors read one node at a
  time, in every fixture as it is, with all the offsets of each kind
  pointing at one string, vector or table, and corrupted at random, and in
  memory proportional to the snapshot whatever its offsets share. So must
  the metadata of a snapshot and the repo info file, against the decoder
  they had before: what readers get, the document a writer rewrites and
  the file it writes back.
- `testdata/check_http.py` compares zarr-python reading through the HTTP
  service (native or the Worker) with icechunk-python reading the repository
  directly.
- Storage backends: `storage/storagetest` checks memory, local files, the
  S3 store (against a fake S3), GCS (against fake-gcs-server), Azure Blob
  Storage (against Azurite) and the R2 binding (workerd's, on Miniflare's
  local R2), each directly and behind `WithPrefix`, for the same answers
  to missing keys, ranges, conditional reads and writes, repeated reads,
  size limits, deletion, listing, copies and modification times. Memory compares
  `IfMatch` with an object's version and `IfUnmodifiedSince` with when it
  was written, as object stores do; local files have no ETag, as upstream's
  local storage has none.
- Writer: every repo info file in the fixtures survives a parse/encode round
  trip unchanged; concurrent writers (memory, local files, fake S3, R2 in
  `wrangler dev`) lose no commits; `testdata/check_go_writer.py` has
  icechunk-python verify a Go-written repository (history, metadata, refs,
  diffs from Go transaction logs, arrays in 16 codec configurations) and
  commit on top of it; `testdata/check_go_on_python.py` verifies Go commits
  on Python-written repositories (split manifests, expired history,
  sharding).
- Writer consistency with icechunk-python: `testdata/writer/scenarios.json`
  lists scenarios (arrays of every writable type and codec, partial and
  fill-value writes, zarr.json rewrites, deletions, virtual refs, refs and
  their refusals, concurrent sessions with and without rebase, a
  non-default repository config, manifest splitting rules (every
  condition, rules that apply together, rules changed with commits
  re-splitting, rewritten manifests), a read-only repository, repositories
  with each feature flag disabled (set by icechunk-python in the scenario's
  starting repository, `testdata/writer/initial`), tricky node names,
  nodes written below arrays through the store, single-change commits
  for the HTTP write endpoints, and `zarr.json`
  documents older zarr-python releases stored: the repairs zarr-python 3.4.2
  stores before writing, the chunk grids upstream refuses and the chunk key
  encodings it cannot address). `TestWriterScenarios` runs each
  with the Go writer, and again through zarr-go on an `icezarr` store as
  `scenario.py` runs it through zarr-python on `session.store`, and
  compares every step's outcome and a canonical
  description of the result (values, chunk bytes for deterministic codecs,
  inline/native placement, keys, manifest extents, history, refs, ops log)
  with icechunk-python's run of the same steps (`testdata/writer/expected`).
- The zarr-go store (`icezarr`): every array of the fixtures reads through
  zarr-go as through `icezarr.OpenArray`, whole and in part, groups and
  attributes are found as the session lists them, and values, byte ranges,
  missing keys and listings by every prefix match zarr-go's `MemoryStore`
  holding the same keys.
- Object metadata and storage classes on S3: `TestWriteToS3` and
  `testdata/check_s3_objects.py` write the same repository with Go and
  icechunk-python to an S3 endpoint (e.g. a local `moto_server`), require
  every kind of object to carry the same storage class and metadata, and
  have each commit on top of the other's repository.
- Throttling: the S3 store (against a fake S3), the R2 binding and
  fetch-based S3 (against fakes, under Node) retry what the store throttles
  and nothing else, re-signing each try, and recognise a retried
  conditional write that had landed; a commit gets past 429s on its repo
  info write, and with one try fails with `storage.ErrThrottled`, leaving
  the branch where it was. Not yet run against R2 itself.
  With `ICECHUNK_PYTHON` set, `TestWriterScenariosLive` also has
  icechunk-python read every Go-written repository, transaction logs and
  the whole ops log included, and interleaves the Go library, the HTTP
  endpoints and icechunk-python on one repository, session by session.
- Benchmarks: `internal/bench` measures the main workloads (opening a
  repository as history and tags grow, small reads from large shards cold
  and warm, a one-chunk commit under several manifest split sizes, the
  first 100 of a million chunk references, concurrent commits, region
  reads), with the requests, bytes and allocations of each. Its package
  documentation says how to run and record them and compare two records
  with `benchstat`.

`./scripts/check` runs CI's offline Go checks from any working directory:
`gofmt`, `go mod tidy -diff`, a check that the root package does not depend
on zarr-go, `go vet` and `go test -race ./...`, which replays the recorded
icechunk-python answers. It ignores any `go.work` and the variables below
that start live comparisons, and changes no files.

```sh
./scripts/check
go test ./...
python3.13 -m venv .venv && .venv/bin/pip install -r testdata/requirements.txt
python testdata/generate.py                    # regenerate fixtures (icechunk, zarr, numpy)
python testdata/oracle/oracle.py               # re-record icechunk-python's answers for TestPython*
python testdata/oracle/storage_stats.py        # and its chunk_storage_stats, for TestPythonChunkStorageStats
ICECHUNK_PYTHON=.venv/bin/python go test -run Python ./internal/conformance   # compare with a live icechunk-python
python testdata/writer/scenario.py record      # re-record icechunk-python's writer scenario runs
ICECHUNK_PYTHON=.venv/bin/python go test -run WriterScenarios ./internal/conformance   # interleave with a live icechunk-python
python testdata/check_http.py testdata/generated/codecs-v2 http://localhost:8787
ICECHUNK_GO_WRITE_DIR=/tmp/gw go test -run 'TestWriteForPython|TestWriteOnPythonRepos' ./internal/conformance
python testdata/check_go_writer.py /tmp/gw && python testdata/check_go_on_python.py /tmp/gw
python testdata/check_s3_objects.py http://localhost:5555 icechunk-check   # S3 endpoint and bucket, then:
ICECHUNK_S3_ENDPOINT=http://localhost:5555 ICECHUNK_S3_BUCKET=icechunk-check go test -run TestWriteToS3 ./internal/conformance
python testdata/check_s3_objects.py http://localhost:5555 icechunk-check
npm ci --prefix cfworker/testdata/workerd       # then run cfworker's tests in workerd, with a local R2 bucket:
GOOS=js GOARCH=wasm go test -exec "node $PWD/cfworker/testdata/workerd/exec.mjs" ./cfworker
```

[CI](.github/workflows/ci.yml) runs on every push and pull request. It runs
`scripts/check` on Linux and the same checks as separate steps on macOS,
each benchmark once on both, then the `cfworker` and
`internal/conformance` tests under Node (as Workers run them), and the
`js/wasm` and Windows builds. A separate job
compares with a live icechunk-python, with `ICECHUNK_STRICT=1`: `TestPython*`,
`TestWriterScenariosLive`, the Go-writer checks and the S3 check against
`moto_server`. Regenerating fixtures, re-recording, `check_http.py` and R2
under `wrangler dev` stay manual.
Separate jobs test `storage/gcsstore` against fake-gcs-server and
`storage/azurestore` against Azurite. Another tests the
`examples/exergy-zarr` module. Each of these jobs also builds its module
without its `replace`, against the icechunk-go version its `go.mod`
requires (`scripts/check-required-version`).
Another runs the `cfworker` tests in workerd with Miniflare's local R2.
The same storage contract also runs under Node with a paginated fake R2
binding that supports the injected write failures in the retry tests.
[wasm-size](.github/workflows/wasm-size.yml) vets the Worker example and
builds it with `examples/worker/build.sh`, recording the commit, Go version,
target, flags and raw and gzipped size of `build/app.wasm` in the run's
summary.

[Release benchmarks](.github/workflows/release-benchmarks.yml) run when a
GitHub release is published. Both tags are measured with the same Go
toolchain on one runner. The release asset contains the `benchstat`
comparison and raw samples. If the previous tag has no benchmark suite, the
report gives a baseline for the new tag. Reproduce the report from a clone
with both revisions and the Go version reported in the asset.

```sh
./scripts/release-benchmarks <revision> <previous-tag> > release-benchmarks.txt
```

## License

Apache License 2.0, as upstream; see [`LICENSE`](LICENSE). The schemas in
`internal/fbs/schema` are verbatim copies of
[Icechunk](https://github.com/earth-mover/icechunk)'s, Copyright 2024
Earthmover PBC, under the same license.

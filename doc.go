// Package icechunk reads and writes Icechunk repositories
// (https://icechunk.io): versioned, transactional storage for Zarr v3
// hierarchies, in the format of upstream Icechunk at release
// CompatibleVersion. Go and icechunk-python can work on the same
// repository.
//
// A Repository is opened with Open, or created with Create or
// CreateWithConfig, on a storage.Storage: memory and local files (package
// storage), HTTP(S) and S3-compatible object stores (storage/httpstore), or
// R2 and the fetch API in Cloudflare Workers (cfworker). It reads spec v1
// and v2 repositories and writes spec v2. A Repository is safe for
// concurrent use and meant to be long-lived, as it caches the snapshots and
// manifests it decodes.
//
// Reads go through a Session that sees one snapshot:
// Repository.ReadonlySession at a branch, a tag or a snapshot id (AtBranch,
// AtTag, AtSnapshot). Writes go through Repository.WritableSession on a
// branch, whose reads include its uncommitted changes. Session.Commit
// publishes all of a session's changes in one snapshot, or none of them.
// Repository.Transaction opens a writable session, calls a function with it
// and commits it unless the function fails.
// When another writer moved the branch first, the commit fails with
// ErrConflict, unless CommitOptions.Rebase applies the changes on top of
// the other commit when they do not touch the same nodes or chunks.
// Branches and tags are changed through the Repository, which also reads
// the history (Ancestry, OpsLog) and what changed between two snapshots
// (Diff).
//
// Package icezarr reads and writes a session's arrays with zarr-go
// (github.com/solomonsealed/zarr-go): icezarr.OpenArray and
// icezarr.CreateArray return a *zarr.Array, whose reads give
// N-dimensional results that zarr.Convert turns into Go slices, and
// icezarr.NewStore makes a session a zarr-go store, for zarr.OpenArray,
// groups, Append and Resize. This package does not depend on zarr-go.
// Other array libraries build on Session.Store, the session as a Zarr v3
// key/value store with the keys upstream's store has
// ("temperature/zarr.json", "temperature/c/0/0/0"), or on ArrayHandle,
// which reads and writes the encoded chunks of one array. Session.FS gives
// a read-only session's keys as an io/fs file system.
//
// Errors wrap the sentinel errors of this package, such as
// ErrNodeNotFound and ErrConflict, for errors.Is.
//
// Repository maintenance stays with icechunk-python: garbage collection,
// expiration, configuration other than manifest splitting, and upgrading
// spec v1 repositories.
package icechunk

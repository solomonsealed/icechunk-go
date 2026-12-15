package icechunk

import (
	"cmp"
	"context"
	"crypto/rand"
	"fmt"
	"math"
	"strconv"
	"time"

	"github.com/solomonsealed/icechunk-go/internal/format"
	"github.com/solomonsealed/icechunk-go/storage"
)

// StorageSettings are the object store settings of a repository's
// configuration (upstream's RepositoryConfig.storage) that it applies:
// storage classes, whether objects carry user metadata, and how requests
// the store throttles are retried.
// Repositories apply the settings persisted in their configuration,
// overridden field by field by those of Options.StorageSettings, as
// upstream merges the config given to Repository.open over the persisted
// one. Empty or nil fields leave the persisted value in place.
type StorageSettings struct {
	// StorageClass is the storage class of the objects written, passed to
	// the store as is (e.g. "STANDARD_IA" on S3), unless one of the classes
	// below overrides it. The repo info file and its backups always use it.
	StorageClass string
	// MetadataStorageClass is the storage class of snapshots, manifests and
	// transaction logs.
	MetadataStorageClass string
	// ChunksStorageClass is the storage class of chunks.
	ChunksStorageClass string
	// UnsafeUseMetadata is whether objects carry user metadata (true when
	// unset). Snapshots, manifests, transaction logs and the repo info file
	// then carry upstream's icspecver, icclient, icfiletype and iccompalg,
	// and conditional writes of the repo info file a write id, so that a
	// write whose response was lost is recognised (see
	// storage.PutOptions.Metadata). Upstream persists false for
	// repositories it creates on local files, which keep no metadata.
	UnsafeUseMetadata *bool
	// Retries bound how the repository's requests are retried when the
	// store throttles them (see storage.ErrThrottled), as upstream's
	// storage.retries. Zero fields keep the persisted value, or upstream's
	// default: 10 tries, waits from up to 100 ms, never more than 3 min.
	Retries storage.Retries
}

// writeSettings are the settings in effect for writes.
type writeSettings struct {
	storageClass, metadataClass, chunksClass string
	metadata                                 bool
}

// resolveWriteSettings merges override over the storage settings of a
// repository's stored configuration (the "storage" entry of RepoInfo.Config).
func resolveWriteSettings(config any, override StorageSettings) writeSettings {
	var s StorageSettings
	if cfg, ok := config.(map[string]any); ok {
		if st, ok := cfg["storage"].(map[string]any); ok {
			s.StorageClass, _ = st["storage_class"].(string)
			s.MetadataStorageClass, _ = st["metadata_storage_class"].(string)
			s.ChunksStorageClass, _ = st["chunks_storage_class"].(string)
			if b, ok := st["unsafe_use_metadata"].(bool); ok {
				s.UnsafeUseMetadata = &b
			}
		}
	}
	s.StorageClass = cmp.Or(override.StorageClass, s.StorageClass)
	s.MetadataStorageClass = cmp.Or(override.MetadataStorageClass, s.MetadataStorageClass)
	s.ChunksStorageClass = cmp.Or(override.ChunksStorageClass, s.ChunksStorageClass)
	if override.UnsafeUseMetadata != nil {
		s.UnsafeUseMetadata = override.UnsafeUseMetadata
	}
	return writeSettings{
		storageClass:  s.StorageClass,
		metadataClass: cmp.Or(s.MetadataStorageClass, s.StorageClass),
		chunksClass:   cmp.Or(s.ChunksStorageClass, s.StorageClass),
		metadata:      s.UnsafeUseMetadata == nil || *s.UnsafeUseMetadata,
	}
}

// resolveRetries merges override over the retries of a repository's stored
// configuration (the "retries" of its "storage" entry). Fields set in
// neither stay zero, for the storage's defaults (see storage.RetriesOf).
func resolveRetries(config any, override storage.Retries) storage.Retries {
	var r storage.Retries
	cfg, _ := config.(map[string]any)
	st, _ := cfg["storage"].(map[string]any)
	if s, ok := st["retries"].(map[string]any); ok {
		if n, ok := configUint(s["max_tries"]); ok {
			r.MaxTries = int(min(n, math.MaxInt32))
		}
		r.InitialBackoff = configMillis(s["initial_backoff_ms"])
		r.MaxBackoff = configMillis(s["max_backoff_ms"])
	}
	r.MaxTries = cmp.Or(override.MaxTries, r.MaxTries)
	r.InitialBackoff = cmp.Or(override.InitialBackoff, r.InitialBackoff)
	r.MaxBackoff = cmp.Or(override.MaxBackoff, r.MaxBackoff)
	return r
}

// configMillis returns a duration in milliseconds of a decoded
// configuration, 0 if there is none. A persisted 0 ms, which upstream waits
// as no time at all, is 1 ns: a zero duration here means the default.
func configMillis(v any) time.Duration {
	ms, ok := configUint(v)
	if !ok {
		return 0
	}
	return max(time.Duration(min(ms, math.MaxUint32))*time.Millisecond, time.Nanosecond)
}

// withRetries returns ctx for a request of the repository, retried as its
// storage settings say. With no retries set in them, the storage's defaults
// apply, or those a caller set on ctx.
func (r *Repository) withRetries(ctx context.Context) context.Context {
	if rs := resolveRetries(r.storedConfig(), r.opts.StorageSettings.Retries); rs != (storage.Retries{}) {
		return storage.WithRetries(ctx, rs)
	}
	return ctx
}

// writeSettings returns the settings in effect for the repository's writes.
func (r *Repository) writeSettings() writeSettings {
	return resolveWriteSettings(r.storedConfig(), r.opts.StorageSettings)
}

// storedConfig returns the configuration of the last repo info file read
// (RepoInfo.Config), without fetching it.
func (r *Repository) storedConfig() any {
	r.mu.Lock()
	defer r.mu.Unlock()
	if r.info == nil {
		return nil
	}
	return r.info.Config
}

// The file types of upstream's icfiletype object metadata.
const (
	fileTypeSnapshot       = "snapshot"
	fileTypeManifest       = "manifest"
	fileTypeTransactionLog = "transaction-log"
	fileTypeRepoInfo       = "repo-info"
)

// objectMetadata is the user metadata upstream stamps on the files it
// writes, with the client name of file headers (format.ImplementationName).
func objectMetadata(fileType string, specVersion uint8) map[string]string {
	return map[string]string{
		"icspecver":  strconv.Itoa(int(specVersion)),
		"icclient":   format.ImplementationName,
		"icfiletype": fileType,
		"iccompalg":  "zstd",
	}
}

// chunk returns the options of a chunk write.
func (w writeSettings) chunk() *storage.PutOptions {
	if w.chunksClass == "" {
		return nil
	}
	return &storage.PutOptions{StorageClass: w.chunksClass}
}

// file returns the options of a write of a snapshot, manifest or
// transaction log.
func (w writeSettings) file(fileType string) *storage.PutOptions {
	o := &storage.PutOptions{StorageClass: w.metadataClass}
	if w.metadata {
		o.Metadata = objectMetadata(fileType, writeSpecVersion)
	}
	return o
}

// repoInfo returns the options of a write of the repo info file, or of its
// backup, with the conditions of cond. Conditional writes carry a fresh
// write id. Backups are copied server side where the storage can (see
// storage.Copier), keeping the original's metadata as upstream's do; a
// backup written instead gets the metadata of a repo info file, without a
// write id.
func (w writeSettings) repoInfo(specVersion uint8, cond storage.PutOptions) *storage.PutOptions {
	cond.StorageClass = w.storageClass
	if w.metadata {
		cond.Metadata = objectMetadata(fileTypeRepoInfo, specVersion)
		if cond.IfMatch != "" || cond.IfNotExists {
			cond.Metadata[storage.WriteIDMetadataKey] = newWriteID()
		}
	}
	return &cond
}

// newWriteID returns a random (version 4) UUID, as upstream's write ids.
func newWriteID() string {
	var b [16]byte
	rand.Read(b[:])
	b[6] = b[6]&0x0f | 0x40
	b[8] = b[8]&0x3f | 0x80
	return fmt.Sprintf("%x-%x-%x-%x-%x", b[0:4], b[4:6], b[6:8], b[8:10], b[10:16])
}

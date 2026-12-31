package icechunk

import (
	"errors"
	"fmt"

	"github.com/solomonsealed/icechunk-go/internal/format"
	"github.com/solomonsealed/icechunk-go/storage"
)

var (
	// ErrRepositoryNotFound means no Icechunk repository exists at the storage root.
	ErrRepositoryNotFound = errors.New("icechunk: repository not found")
	// ErrRefNotFound means a branch or tag does not exist (or the tag was deleted).
	ErrRefNotFound = errors.New("icechunk: ref not found")
	// ErrSnapshotNotFound means a snapshot id is not part of the repository.
	ErrSnapshotNotFound = errors.New("icechunk: snapshot not found")
	// ErrNodeNotFound means no array or group exists at a path.
	ErrNodeNotFound = errors.New("icechunk: node not found")
	// ErrNotAnArray means an array operation was attempted on a group.
	ErrNotAnArray = errors.New("icechunk: node is not an array")
	// ErrMetadataChanged means a write through an ArrayHandle found the
	// array's zarr.json other than the one the write was made for.
	ErrMetadataChanged = errors.New("icechunk: array metadata changed")
	// ErrKeyNotFound is returned by Store for Zarr keys that do not exist.
	ErrKeyNotFound = errors.New("icechunk: key not found")
	// ErrInvalidKey is returned by Store.Set for keys Icechunk cannot hold:
	// neither a zarr.json nor a chunk key of the "default" encoding with
	// separator "/" (such as Zarr v2 metadata, or the chunk keys of other
	// encodings), as upstream's store refuses them.
	ErrInvalidKey = errors.New("icechunk: invalid key")
	// ErrNoVirtualContainer means a virtual chunk's location matches none of
	// the configured virtual chunk containers.
	ErrNoVirtualContainer = errors.New("icechunk: no virtual chunk container configured for location")
	// ErrChunkModified means a virtual chunk's target object changed after
	// the reference was written (its ETag or modification time differs).
	ErrChunkModified = errors.New("icechunk: virtual chunk object was modified")
	// ErrFormat wraps errors for malformed or unsupported on-disk data.
	ErrFormat = format.ErrFormat
	// ErrMetadataTooLarge means a metadata file decompresses to more than
	// Options.MaxMetadataSize.
	ErrMetadataTooLarge = format.ErrTooLarge
)

// RangeError reports a read outside a value whose size is known.
// A negative Length asks to read through the end of the value.
type RangeError struct {
	Offset int64
	Length int64
	Size   int64
}

func (e *RangeError) Error() string {
	if e.Length < 0 {
		return fmt.Sprintf("icechunk: byte range at offset %d outside a value of %d bytes", e.Offset, e.Size)
	}
	return fmt.Sprintf("icechunk: %d bytes at offset %d outside a value of %d bytes", e.Length, e.Offset, e.Size)
}

// byteRange returns where a range of a value of size bytes begins, and its
// length. A negative offset asks for the last -off bytes, whatever length,
// and a negative length for everything from off.
func byteRange(off, length, size int64) (int64, int64, error) {
	if off < 0 {
		off, length = off+size, -off
	}
	// Bounds are checked before off and length are added, which can overflow.
	if off < 0 || off > size || length > size-off {
		return 0, 0, &RangeError{Offset: off, Length: length, Size: size}
	}
	if length < 0 {
		length = size - off
	}
	return off, length, nil
}

func isNotFound(err error) bool { return errors.Is(err, storage.ErrNotFound) }

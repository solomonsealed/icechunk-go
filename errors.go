package icechunk

import (
	"cmp"
	"encoding"
	"encoding/json"
	"errors"
	"fmt"
	"reflect"
	"unicode/utf8"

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
	// ErrNotUTF8 means that a string to store is not valid UTF-8: a commit
	// message, a key or value of its metadata, the name of a branch or tag,
	// the path or zarr.json of a node, an attribute given to CreateGroup, the
	// location or ETag of a virtual chunk, or a pattern of a split rule.
	// Nothing is stored then. Upstream opens no metadata file with such a
	// message, name or path, so a single commit message would shut it out of
	// the whole repository. Repositories that hold one can still be read.
	ErrNotUTF8 = errors.New("icechunk: not valid UTF-8")
	// ErrNoVirtualContainer means a virtual chunk's location matches none of
	// the configured virtual chunk containers.
	ErrNoVirtualContainer = errors.New("icechunk: no virtual chunk container configured for location")
	// ErrChunkModified means a virtual chunk's target object changed after
	// the reference was written (its ETag or modification time differs).
	ErrChunkModified = errors.New("icechunk: virtual chunk object was modified")
	// ErrFormat wraps errors for malformed or unsupported on-disk data.
	ErrFormat = format.ErrFormat
	// ErrMetadataTooLarge means a metadata file decompresses to more than
	// Options.MaxMetadataSize, or is itself larger than one that does not.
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

// checkUTF8 refuses to store s, which is what says, if it is not UTF-8.
func checkUTF8(what, s string) error {
	if utf8.ValidString(s) {
		return nil
	}
	return fmt.Errorf("%w: %s %q", ErrNotUTF8, what, s)
}

var (
	rawJSONType       = reflect.TypeFor[json.RawMessage]()
	jsonMarshalerType = reflect.TypeFor[json.Marshaler]()
	textMarshalerType = reflect.TypeFor[encoding.TextMarshaler]()
)

// checkValueUTF8 is checkUTF8 for the strings and keys in a value that
// json.Marshal has encoded (and so has no cycles). Marshal writes U+FFFD for
// bytes that are not UTF-8 and reports nothing. What the methods of a
// json.Marshaler or an encoding.TextMarshaler return is not checked.
func checkValueUTF8(what string, v reflect.Value) error {
	switch v.Kind() {
	case reflect.Invalid: // the value of a nil interface or pointer
		return nil
	case reflect.Interface:
		return checkValueUTF8(what, v.Elem())
	}
	if v.Type() == rawJSONType {
		return checkUTF8(what, string(v.Bytes()))
	}
	if p := reflect.PointerTo(v.Type()); p.Implements(jsonMarshalerType) || p.Implements(textMarshalerType) {
		return nil
	}
	switch v.Kind() {
	case reflect.String:
		return checkUTF8(what, v.String())
	case reflect.Pointer:
		return checkValueUTF8(what, v.Elem())
	case reflect.Slice, reflect.Array:
		if v.Type().Elem().Kind() <= reflect.Complex128 {
			return nil // numbers, and the bytes that become base64
		}
		for i := range v.Len() {
			if err := checkValueUTF8(what, v.Index(i)); err != nil {
				return err
			}
		}
	case reflect.Map:
		for it := v.MapRange(); it.Next(); {
			if err := cmp.Or(checkValueUTF8(what, it.Key()), checkValueUTF8(what, it.Value())); err != nil {
				return err
			}
		}
	case reflect.Struct:
		for i := range v.NumField() {
			f := v.Type().Field(i)
			encoded := f.IsExported() || f.Anonymous && f.Type.Kind() == reflect.Struct
			if !encoded || f.Tag.Get("json") == "-" {
				continue
			}
			if err := checkValueUTF8(what, v.Field(i)); err != nil {
				return err
			}
		}
	}
	return nil
}

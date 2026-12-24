package format

import (
	"encoding/binary"
	"fmt"
	"math"
)

// FlexBuffers decoding into JSON-compatible Go values (nil, bool, int64,
// uint64, float64, string, []byte, []any, map[string]any).
//
// Icechunk spec v2 stores snapshot metadata values, repo metadata values and
// the repository config as FlexBuffers. The format reference is
// https://flatbuffers.dev/internals/#flexbuffers.

const (
	fbtNull           = 0
	fbtInt            = 1
	fbtUint           = 2
	fbtFloat          = 3
	fbtKey            = 4
	fbtString         = 5
	fbtIndirectInt    = 6
	fbtIndirectUint   = 7
	fbtIndirectFloat  = 8
	fbtMap            = 9
	fbtVector         = 10
	fbtVectorInt      = 11
	fbtVectorUint     = 12
	fbtVectorFloat    = 13
	fbtVectorKey      = 14
	fbtVectorStringDp = 15
	fbtVectorInt2     = 16
	fbtVectorFloat4   = 24
	fbtBlob           = 25
	fbtBool           = 26
	fbtVectorBool     = 36
)

// maxFlexDepth bounds recursion on hostile input.
const maxFlexDepth = 128

// A flexReader decodes a FlexBuffer in time and memory that its size
// bounds. A buffer stores each vector, map, string and blob once, and points
// at it with offsets, which may share it: a buffer of 526 bytes in which
// every element of a vector points at the one vector below it, five deep,
// decodes to 3,200,000 values. The vectors, maps, strings and blobs of a
// buffer that shares none lie side by side and add up to less than its
// size. So the reader counts the bytes of each one it decodes, and refuses
// the buffer once they add up to more. Writers may share keys and strings
// (flexbuffers' SHARE_KEYS and SHARE_STRINGS): those decode to Go strings,
// which cannot change, so each one is decoded and counted once, by where it
// starts, and handed out again.
type flexReader struct {
	buf []byte
	// describe makes value return FlexTypes' description.
	describe bool
	// budget is how many more bytes of vectors, maps, strings and blobs
	// may be decoded (see spend).
	budget int
	// texts holds what the keys and strings decoded so far decoded to.
	texts map[textAt]string
}

// textAt is where the bytes of a key or a string start, and the width of
// the string's length before them (0 for a key, which has none).
type textAt struct{ off, width int }

func newFlexReader(buf []byte, describe bool) *flexReader {
	return &flexReader{buf: buf, describe: describe, budget: len(buf)}
}

// spend counts the n bytes of a vector, map, string or blob about to be
// decoded, and fails once those decoded add up to more than the buffer. It
// fails for a negative n too, a size that overflowed, which would raise the
// budget.
func (r *flexReader) spend(n int) error {
	if n < 0 || n > r.budget {
		return fmt.Errorf("%w: flexbuffer of %d bytes decodes to more than it holds (offsets share a vector, map or blob)", ErrFormat, len(r.buf))
	}
	r.budget -= n
	return nil
}

type flexRef struct {
	off         int // position of the value (or of the offset to it)
	parentWidth int
	byteWidth   int
	typ         int
}

// DecodeFlexBuffer decodes a complete FlexBuffer.
func DecodeFlexBuffer(buf []byte) (any, error) {
	return newFlexReader(buf, false).root()
}

// FlexTypes decodes a complete FlexBuffer as DecodeFlexBuffer does, and
// gives the type each value is stored as along with it, but not its byte
// width: a scalar becomes "<type> <value>" (such as "UInt 64", "String x" or
// "Null"), and a typed vector a map from its type to its elements. Tests
// compare encodings with upstream's this way.
func FlexTypes(buf []byte) (any, error) {
	return newFlexReader(buf, true).root()
}

var flexTypeNames = map[int]string{
	fbtNull: "Null", fbtInt: "Int", fbtUint: "UInt", fbtFloat: "Float", fbtKey: "Key", fbtString: "String",
	fbtIndirectInt: "IndirectInt", fbtIndirectUint: "IndirectUInt", fbtIndirectFloat: "IndirectFloat",
	fbtBlob: "Blob", fbtBool: "Bool", fbtVectorBool: "VectorBool",
	fbtVectorInt: "VectorInt", fbtVectorUint: "VectorUInt", fbtVectorFloat: "VectorFloat", fbtVectorKey: "VectorKey",
	fbtVectorStringDp: "VectorString", fbtVectorInt2: "VectorInt2", fbtVectorInt2 + 1: "VectorUInt2",
	fbtVectorInt2 + 2: "VectorFloat2", fbtVectorInt2 + 3: "VectorInt3", fbtVectorInt2 + 4: "VectorUInt3",
	fbtVectorInt2 + 5: "VectorFloat3", fbtVectorInt2 + 6: "VectorInt4", fbtVectorInt2 + 7: "VectorUInt4",
	fbtVectorFloat4: "VectorFloat4",
}

// described is what FlexTypes gives for a value of type typ.
func described(typ int, v any) any {
	switch typ {
	case fbtNull:
		return "Null"
	case fbtMap, fbtVector:
		return v
	}
	if typ >= fbtVectorInt && typ <= fbtVectorFloat4 || typ == fbtVectorBool {
		return map[string]any{flexTypeNames[typ]: v}
	}
	return fmt.Sprintf("%s %v", flexTypeNames[typ], v)
}

func (r *flexReader) root() (any, error) {
	buf := r.buf
	if len(buf) < 3 {
		return nil, fmt.Errorf("%w: flexbuffer too short", ErrFormat)
	}
	width := int(buf[len(buf)-1])
	packed := buf[len(buf)-2]
	off := len(buf) - 2 - width
	if !validWidth(width) || off < 0 {
		return nil, fmt.Errorf("%w: invalid flexbuffer root", ErrFormat)
	}
	return r.value(flexRef{off: off, parentWidth: width, byteWidth: 1 << (packed & 3), typ: int(packed >> 2)}, 0)
}

func validWidth(w int) bool { return w == 1 || w == 2 || w == 4 || w == 8 }

func (r *flexReader) bounds(off, n int) error {
	// Not off+n > len(r.buf): the sum may overflow.
	if off < 0 || n < 0 || n > len(r.buf)-off {
		return fmt.Errorf("%w: flexbuffer read out of bounds", ErrFormat)
	}
	return nil
}

func (r *flexReader) uint(off, width int) (uint64, error) {
	if err := r.bounds(off, width); err != nil {
		return 0, err
	}
	b := r.buf[off:]
	switch width {
	case 1:
		return uint64(b[0]), nil
	case 2:
		return uint64(binary.LittleEndian.Uint16(b)), nil
	case 4:
		return uint64(binary.LittleEndian.Uint32(b)), nil
	case 8:
		return binary.LittleEndian.Uint64(b), nil
	}
	return 0, fmt.Errorf("%w: invalid flexbuffer width %d", ErrFormat, width)
}

func (r *flexReader) int(off, width int) (int64, error) {
	u, err := r.uint(off, width)
	if err != nil {
		return 0, err
	}
	switch width {
	case 1:
		return int64(int8(u)), nil
	case 2:
		return int64(int16(u)), nil
	case 4:
		return int64(int32(u)), nil
	}
	return int64(u), nil
}

func (r *flexReader) float(off, width int) (float64, error) {
	u, err := r.uint(off, width)
	if err != nil {
		return 0, err
	}
	switch width {
	case 4:
		return float64(math.Float32frombits(uint32(u))), nil
	case 8:
		return math.Float64frombits(u), nil
	}
	return 0, fmt.Errorf("%w: invalid flexbuffer float width %d", ErrFormat, width)
}

// indirect follows the backwards offset stored at off.
func (r *flexReader) indirect(off, width int) (int, error) {
	u, err := r.uint(off, width)
	if err != nil {
		return 0, err
	}
	target := off - int(u)
	if u > uint64(len(r.buf)) || target < 0 {
		return 0, fmt.Errorf("%w: flexbuffer offset out of bounds", ErrFormat)
	}
	return target, nil
}

func (r *flexReader) value(ref flexRef, depth int) (any, error) {
	v, err := r.plain(ref, depth)
	if r.describe && err == nil {
		v = described(ref.typ, v)
	}
	return v, err
}

// plain decodes the value ref points at.
func (r *flexReader) plain(ref flexRef, depth int) (any, error) {
	if depth > maxFlexDepth {
		return nil, fmt.Errorf("%w: flexbuffer nested too deeply", ErrFormat)
	}
	switch ref.typ {
	case fbtNull:
		return nil, nil
	case fbtInt:
		return r.int(ref.off, ref.parentWidth)
	case fbtUint:
		return r.uint(ref.off, ref.parentWidth)
	case fbtFloat:
		return r.float(ref.off, ref.parentWidth)
	case fbtBool:
		u, err := r.uint(ref.off, ref.parentWidth)
		return u != 0, err
	}

	data, err := r.indirect(ref.off, ref.parentWidth)
	if err != nil {
		return nil, err
	}
	w := ref.byteWidth
	switch ref.typ {
	case fbtIndirectInt:
		return r.int(data, w)
	case fbtIndirectUint:
		return r.uint(data, w)
	case fbtIndirectFloat:
		return r.float(data, w)
	case fbtKey:
		return r.key(data)
	case fbtString, fbtBlob:
		if s, ok := r.texts[textAt{data, w}]; ok && ref.typ == fbtString {
			return s, nil
		}
		n, err := r.length(data, w)
		if err != nil {
			return nil, err
		}
		if err := r.bounds(data, n); err != nil {
			return nil, err
		}
		if err := r.spend(w + n); err != nil {
			return nil, err
		}
		if ref.typ == fbtBlob {
			return append([]byte(nil), r.buf[data:data+n]...), nil
		}
		s := string(r.buf[data : data+n])
		r.remember(textAt{data, w}, s)
		return s, nil
	case fbtVector:
		n, err := r.length(data, w)
		if err != nil {
			return nil, err
		}
		types := data + n*w
		if err := r.bounds(types, n); err != nil {
			return nil, err
		}
		if err := r.spend(w + n*w + n); err != nil {
			return nil, err
		}
		out := make([]any, n)
		for i := range out {
			packed := r.buf[types+i]
			v, err := r.value(flexRef{off: data + i*w, parentWidth: w, byteWidth: 1 << (packed & 3), typ: int(packed >> 2)}, depth+1)
			if err != nil {
				return nil, err
			}
			out[i] = v
		}
		return out, nil
	case fbtMap:
		n, err := r.length(data, w)
		if err != nil {
			return nil, err
		}
		keysOff, err := r.indirect(data-3*w, w)
		if err != nil {
			return nil, err
		}
		kw, err := r.uint(data-2*w, w)
		if err != nil {
			return nil, err
		}
		if !validWidth(int(kw)) {
			return nil, fmt.Errorf("%w: invalid flexbuffer map key width", ErrFormat)
		}
		types := data + n*w
		if err := r.bounds(types, n); err != nil {
			return nil, err
		}
		// Its keys are counted as they are decoded, but not the vector of
		// offsets to them, which writers may share (SHARE_KEY_VECTORS).
		if err := r.spend(3*w + n*w + n); err != nil {
			return nil, err
		}
		out := make(map[string]any, n)
		for i := 0; i < n; i++ {
			kd, err := r.indirect(keysOff+i*int(kw), int(kw))
			if err != nil {
				return nil, err
			}
			k, err := r.key(kd)
			if err != nil {
				return nil, err
			}
			packed := r.buf[types+i]
			v, err := r.value(flexRef{off: data + i*w, parentWidth: w, byteWidth: 1 << (packed & 3), typ: int(packed >> 2)}, depth+1)
			if err != nil {
				return nil, err
			}
			out[k] = v
		}
		return out, nil
	}

	// Typed vectors: element type implied by the vector type.
	var elem, n, size int
	switch {
	case ref.typ >= fbtVectorInt && ref.typ <= fbtVectorStringDp:
		elem = ref.typ - fbtVectorInt + fbtInt
		if n, err = r.length(data, w); err != nil {
			return nil, err
		}
		size = w
	case ref.typ == fbtVectorBool:
		elem = fbtBool
		if n, err = r.length(data, w); err != nil {
			return nil, err
		}
		size = w
	case ref.typ >= fbtVectorInt2 && ref.typ <= fbtVectorFloat4:
		k := ref.typ - fbtVectorInt2
		elem = k%3 + fbtInt
		n = k/3 + 2
	default:
		return nil, fmt.Errorf("%w: unknown flexbuffer type %d", ErrFormat, ref.typ)
	}
	if err := r.bounds(data, n*w); err != nil {
		return nil, err
	}
	if err := r.spend(size + n*w); err != nil {
		return nil, err
	}
	out := make([]any, n)
	for i := range out {
		v, err := r.value(flexRef{off: data + i*w, parentWidth: w, byteWidth: 1, typ: elem}, depth+1)
		if err != nil {
			return nil, err
		}
		out[i] = v
	}
	return out, nil
}

func (r *flexReader) length(data, w int) (int, error) {
	n, err := r.uint(data-w, w)
	if err != nil {
		return 0, err
	}
	if n > uint64(len(r.buf)) {
		return 0, fmt.Errorf("%w: flexbuffer length out of bounds", ErrFormat)
	}
	return int(n), nil
}

func (r *flexReader) key(off int) (string, error) {
	if k, ok := r.texts[textAt{off, 0}]; ok {
		return k, nil
	}
	for i := off; i < len(r.buf); i++ {
		if r.buf[i] == 0 {
			if err := r.spend(i + 1 - off); err != nil {
				return "", err
			}
			k := string(r.buf[off:i])
			r.remember(textAt{off, 0}, k)
			return k, nil
		}
	}
	return "", fmt.Errorf("%w: unterminated flexbuffer key", ErrFormat)
}

// remember keeps s as what the key or string at at decoded to.
func (r *flexReader) remember(at textAt, s string) {
	if r.texts == nil {
		r.texts = make(map[textAt]string)
	}
	r.texts[at] = s
}

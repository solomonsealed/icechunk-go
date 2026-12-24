package format

import (
	"bytes"
	"encoding/binary"
	"encoding/hex"
	"errors"
	"math"
	"reflect"
	"strings"
	"testing"
)

// unhex is the bytes that s gives in hexadecimal, spaces aside.
func unhex(t testing.TB, s string) []byte {
	t.Helper()
	b, err := hex.DecodeString(strings.ReplaceAll(s, " ", ""))
	if err != nil {
		t.Fatal(err)
	}
	return b
}

// msgpackValues is a value in each MessagePack format that the decoder
// reads, with what it decodes to: an integer becomes a uint64 if its format
// is one of the four named uint, and an int64 otherwise; a float of either
// width a float64; a bin a []byte; and a map key that is an integer its
// decimal digits.
var msgpackValues = []struct {
	name string
	in   string
	want any
}{
	{"nil", "c0", nil},
	{"false", "c2", false},
	{"true", "c3", true},
	{"positive fixint 0", "00", int64(0)},
	{"positive fixint 127", "7f", int64(127)},
	{"negative fixint -1", "ff", int64(-1)},
	{"negative fixint -32", "e0", int64(-32)},
	{"uint 8", "cc 80", uint64(128)},
	{"uint 16", "cd 01 00", uint64(256)},
	{"uint 32", "ce 00 01 00 00", uint64(65536)},
	{"uint 64", "cf ff ff ff ff ff ff ff ff", uint64(math.MaxUint64)},
	{"int 8", "d0 80", int64(math.MinInt8)},
	{"int 16", "d1 80 00", int64(math.MinInt16)},
	{"int 32", "d2 80 00 00 00", int64(math.MinInt32)},
	{"int 64", "d3 80 00 00 00 00 00 00 00", int64(math.MinInt64)},
	{"float 32", "ca 3f c0 00 00", 1.5},
	{"float 64", "cb 40 09 21 fb 54 44 2d 18", math.Pi},
	{"fixstr, empty", "a0", ""},
	{"fixstr", "a6 68 c3 a9 6c 6c 6f", "héllo"},
	{"str 8", "d9 02 68 69", "hi"},
	{"str 16", "da 00 02 68 69", "hi"},
	{"str 32", "db 00 00 00 02 68 69", "hi"},
	{"bin 8", "c4 03 00 01 ff", []byte{0, 1, 255}},
	{"bin 16", "c5 00 03 00 01 ff", []byte{0, 1, 255}},
	{"bin 32", "c6 00 00 00 03 00 01 ff", []byte{0, 1, 255}},
	{"fixarray, empty", "90", []any{}},
	{"fixarray", "93 01 a1 78 c0", []any{int64(1), "x", nil}},
	{"array 16", "dc 00 02 c2 c3", []any{false, true}},
	{"array 32", "dd 00 00 00 01 90", []any{[]any{}}},
	{"fixmap, empty", "80", map[string]any{}},
	{"fixmap", "82 a1 61 01 a1 62 91 c0", map[string]any{"a": int64(1), "b": []any{nil}}},
	{"map 16", "de 00 01 a1 61 01", map[string]any{"a": int64(1)}},
	{"map 32", "df 00 00 00 01 a1 61 80", map[string]any{"a": map[string]any{}}},
	{"integer keys", "82 01 a1 61 ff a1 62", map[string]any{"1": "a", "-1": "b"}},
	// {"author": "go", "n": 42, "nested": {"list": [1, "two", 3.5, false, null]}}
	{
		"a JSON document",
		"83 a6 61 75 74 68 6f 72 a2 67 6f a1 6e 2a a6 6e 65 73 74 65 64 81 a4 6c 69 73 74 95 01 a3 74 77 6f cb 40 0c 00 00 00 00 00 00 c2 c0",
		map[string]any{"author": "go", "n": int64(42), "nested": map[string]any{"list": []any{int64(1), "two", 3.5, false, nil}}},
	},
}

func TestDecodeMsgpack(t *testing.T) {
	for _, c := range msgpackValues {
		if got, err := DecodeMsgpack(unhex(t, c.in)); err != nil || !reflect.DeepEqual(got, c.want) {
			t.Errorf("%s (%s): %#v, %v: want %#v", c.name, c.in, got, err, c.want)
		}
	}
}

// msgpackMalformed is buffers that the decoder refuses, each with part of
// the reason it gives.
var msgpackMalformed = []struct {
	name string
	in   string
	why  string
}{
	{"nothing", "", "truncated msgpack value"},
	{"two values", "c0 c0", "trailing bytes"},
	{"the byte that no format uses", "c1", "unsupported msgpack type 0xc1"},
	{"fixext 1", "d4 01 00", "unsupported msgpack type 0xd4"},
	{"ext 8", "c7 01 01 00", "unsupported msgpack type 0xc7"},
	{"uint 8 without its byte", "cc", "truncated msgpack value"},
	{"float 64 cut short", "cb 40 09 21 fb", "truncated msgpack value"},
	{"fixstr cut short", "a3 61 62", "truncated msgpack value"},
	{"str 32 of 2^32-1 bytes", "db ff ff ff ff 61", "truncated msgpack value"},
	{"bin 8 cut short", "c4 02 01", "truncated msgpack value"},
	{"bin 32 of 2^31-1 bytes", "c6 7f ff ff ff 01", "truncated msgpack value"},
	{"fixarray cut short", "93 01 02", "truncated msgpack array"},
	{"array 32 of 2^32-1 elements", "dd ff ff ff ff", "msgpack"},
	{"fixmap without its value", "81 a1 61", "truncated msgpack value"},
	{"fixmap cut short", "83 a1 61", "truncated msgpack map"},
	{"map 32 of 2^32-1 entries", "df ff ff ff ff", "msgpack"},
	{"a key that is an array", "81 90 c0", "map key is an array or a map"},
	{"a key that is a map", "81 80 c0", "map key is an array or a map"},
}

func TestDecodeMsgpackMalformed(t *testing.T) {
	for _, c := range msgpackMalformed {
		if v, err := DecodeMsgpack(unhex(t, c.in)); !errors.Is(err, ErrFormat) || !strings.Contains(err.Error(), c.why) || v != nil {
			t.Errorf("%s (%s): %#v, %v: want ErrFormat, %q", c.name, c.in, v, err, c.why)
		}
	}
}

// Arrays nest 128 deep, as FlexBuffer vectors do.
func TestDecodeMsgpackDepth(t *testing.T) {
	deep := func(levels int) []byte { return append(bytes.Repeat([]byte{0x91}, levels), 0xc0) }
	v, err := DecodeMsgpack(deep(maxFlexDepth))
	levels := 0
	for a, ok := v.([]any); ok && len(a) == 1; a, ok = a[0].([]any) {
		levels++
	}
	if err != nil || levels != maxFlexDepth {
		t.Errorf("%d arrays, one in the other: %d decoded, %v", maxFlexDepth, levels, err)
	}
	if v, err := DecodeMsgpack(deep(maxFlexDepth + 1)); !errors.Is(err, ErrFormat) || !strings.Contains(err.Error(), "nested too deeply") || v != nil {
		t.Errorf("%d arrays, one in the other: %v, want ErrFormat", maxFlexDepth+1, err)
	}
}

// nestedHeaders is size bytes of MessagePack: 128 arrays ("array 32", 0xdd)
// or maps ("map 32", 0xdf), each the first element of the one before, or
// the value of its first entry, whose key is the empty string. Each
// declares count(rest) elements or entries, where rest is how many bytes
// follow its header. Zeros follow the last.
func nestedHeaders(format byte, size int, count func(rest int) int) []byte {
	buf := make([]byte, size)
	at := 0
	for range maxFlexDepth {
		buf[at] = format
		binary.BigEndian.PutUint32(buf[at+1:], uint32(count(size-(at+5))))
		at += 5
		if format == 0xdf {
			buf[at] = 0xa0
			at++
		}
	}
	return buf
}

// The arrays and maps of a buffer cannot hold more values between them than
// the buffer has bytes, so one whose headers declare more is refused before
// room is made for what they declare. Each header of 128 nested arrays that
// declares an element for every byte after it passed a check of its own
// count against the bytes that remain: decoding 16 KiB of them allocated
// 33 MB, a slice of 16 bytes an element for each array, before it failed as
// truncated (#93, from the 23 December 2026 review).
func TestMsgpackDeclaredElements(t *testing.T) {
	const size = 16 << 10
	for _, c := range []struct {
		name   string
		format byte
		count  func(rest int) int
	}{
		{"arrays of an element for every byte left", 0xdd, func(rest int) int { return rest }},
		{"arrays of an element for every 2 bytes left", 0xdd, func(rest int) int { return rest / 2 }},
		{"arrays of an element for every 16 bytes left", 0xdd, func(rest int) int { return rest / 16 }},
		{"maps of an entry for every 2 bytes left", 0xdf, func(rest int) int { return rest / 2 }},
		{"maps of an entry for every 4 bytes left", 0xdf, func(rest int) int { return rest / 4 }},
		{"maps of an entry for every 32 bytes left", 0xdf, func(rest int) int { return rest / 32 }},
	} {
		buf := nestedHeaders(c.format, size, c.count)
		var v any
		var err error
		got := allocated(func() { v, err = DecodeMsgpack(buf) })
		if !errors.Is(err, ErrFormat) || !strings.Contains(err.Error(), "declares more array elements and map entries") || v != nil {
			t.Errorf("%s: %v, want ErrFormat for what the headers declare", c.name, err)
		}
		// Measured: 16 bytes for each byte of the buffer for the arrays,
		// and 40 for the maps.
		if got > 64*size {
			t.Errorf("%s: refusing %d bytes allocated %d", c.name, size, got)
		}
	}
}

// A buffer in which every byte but the first is an element declares one
// fewer than it has bytes, which is as many as any holds: none that decodes
// is refused for its count.
func TestMsgpackEveryByteAnElement(t *testing.T) {
	nils := func(n int) []byte { return bytes.Repeat([]byte{0xc0}, n) }
	full := append([]byte{0x9f}, nils(15)...) // an array of 15 nils
	for name, buf := range map[string][]byte{
		"an array of 15 arrays of 15 nils":   append([]byte{0x9f}, bytes.Repeat(full, 15)...),
		"an array 16 of 1,000 nils":          append([]byte{0xdc, 0x03, 0xe8}, nils(1000)...),
		"an array 32 of 70,000 nils":         append([]byte{0xdd, 0x00, 0x01, 0x11, 0x70}, nils(70_000)...),
		"a map of 15 entries":                append([]byte{0x8f}, bytes.Repeat([]byte{0xa0, 0xc0}, 15)...),
		"a map 16 of 1,000 entries":          append([]byte{0xde, 0x03, 0xe8}, bytes.Repeat([]byte{0xa0, 0xc0}, 1000)...),
		"127 maps, one the value of another": append(bytes.Repeat([]byte{0x81, 0xa0}, 127), 0xc0),
		"128 arrays, one in the other":       append(bytes.Repeat([]byte{0x91}, 128), 0xc0),
	} {
		if _, err := DecodeMsgpack(buf); err != nil {
			t.Errorf("%s (%d bytes): %v", name, len(buf), err)
		}
	}
	// Headers that declare an element more than the buffer has bytes are
	// refused for it. Those that declare as many are not: the buffer fails
	// where an element is missing.
	if _, err := DecodeMsgpack(unhex(t, "93 92 c0 c0")); !errors.Is(err, ErrFormat) || !strings.Contains(err.Error(), "declares more array elements and map entries") {
		t.Errorf("5 elements in 4 bytes: %v, want ErrFormat for what the headers declare", err)
	}
	if _, err := DecodeMsgpack(unhex(t, "93 91 c0 c0")); !errors.Is(err, ErrFormat) || !strings.Contains(err.Error(), "truncated msgpack value") {
		t.Errorf("4 elements in 4 bytes: %v, want ErrFormat for a truncated value", err)
	}
}

// msgpackAllocation is how many bytes FuzzDecodeMsgpack lets the decoder
// allocate for each byte of a buffer. Measured: up to 176, for maps of one
// entry that are each the value of the one before.
const msgpackAllocation = 512

// Whatever it is given, the decoder fails with ErrFormat or returns at most
// a value for each byte of the buffer, and allocates no more than a fixed
// multiple of the buffer's size either way.
func FuzzDecodeMsgpack(f *testing.F) {
	for _, c := range msgpackValues {
		f.Add(unhex(f, c.in))
	}
	for _, c := range msgpackMalformed {
		f.Add(unhex(f, c.in))
	}
	f.Add(nestedHeaders(0xdd, 700, func(rest int) int { return rest }))
	f.Add(nestedHeaders(0xdf, 800, func(rest int) int { return rest / 2 }))
	f.Add(append(bytes.Repeat([]byte{0x91}, maxFlexDepth), 0xc0))
	f.Add(append(bytes.Repeat([]byte{0x81, 0xa0}, 127), 0xc0))
	f.Add(append(bytes.Repeat([]byte{0x81, 0xff}, 127), 0xc0))
	// 127 maps, each the key of the one before.
	f.Add(append(bytes.Repeat([]byte{0x81}, 127), bytes.Repeat([]byte{0xc0}, 128)...))
	f.Fuzz(func(t *testing.T, buf []byte) {
		var v any
		var err error
		got := allocated(func() { v, err = DecodeMsgpack(buf) })
		// The 4 KiB are for what costs the same in a buffer of any size,
		// such as the error.
		if most := uint64(msgpackAllocation*len(buf) + 4<<10); got > most {
			t.Fatalf("decoding %d bytes allocated %d, more than %d (%v)", len(buf), got, most, err)
		}
		if err != nil {
			if !errors.Is(err, ErrFormat) || v != nil {
				t.Fatalf("DecodeMsgpack: %v, %v: want nil and ErrFormat", v, err)
			}
			return
		}
		values, text := 0, 0
		var walk func(any)
		walk = func(x any) {
			values++
			switch x := x.(type) {
			case []any:
				for _, e := range x {
					walk(e)
				}
			case map[string]any:
				for _, e := range x {
					walk(e)
				}
			case string:
				text += len(x)
			case []byte:
				text += len(x)
			}
		}
		walk(v)
		if values > len(buf) || text > len(buf) {
			t.Fatalf("%d bytes decode to %d values and %d bytes of strings and bins", len(buf), values, text)
		}
	})
}

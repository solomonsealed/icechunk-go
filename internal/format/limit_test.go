package format

import (
	"bytes"
	"encoding/binary"
	"errors"
	"fmt"
	"io/fs"
	"math"
	"math/rand"
	"os"
	"path/filepath"
	"reflect"
	"runtime"
	"slices"
	"strings"
	"testing"

	"github.com/klauspost/compress/zstd"
)

// streamed compresses data as a frame that does not declare its content
// size, as writers that stream do (upstream's did, before it declared it).
func streamed(t *testing.T, data []byte) []byte {
	t.Helper()
	var buf bytes.Buffer
	w, err := zstd.NewWriter(&buf)
	if err != nil {
		t.Fatal(err)
	}
	// Flushed before the end, so that the frame header is written before
	// the size is known.
	if _, err := w.Write(data[:len(data)/2]); err != nil {
		t.Fatal(err)
	}
	if err := w.Flush(); err != nil {
		t.Fatal(err)
	}
	for rest := data[len(data)/2:]; len(rest) > 0; {
		n := min(len(rest), 100_000)
		if _, err := w.Write(rest[:n]); err != nil {
			t.Fatal(err)
		}
		rest = rest[n:]
	}
	if err := w.Close(); err != nil {
		t.Fatal(err)
	}
	var h zstd.Header
	if err := h.Decode(buf.Bytes()); err != nil || h.HasFCS {
		t.Fatalf("streamed frame: header %+v, %v: want no content size", h, err)
	}
	return buf.Bytes()
}

// sized compresses data as a frame that declares its content size, which
// the encoder does for more than a kibibyte.
func sized(t *testing.T, data []byte) []byte {
	t.Helper()
	w, err := zstd.NewWriter(nil)
	if err != nil {
		t.Fatal(err)
	}
	frame := w.EncodeAll(data, nil)
	var h zstd.Header
	if err := h.Decode(frame); err != nil || (len(data) > 1<<10 && (!h.HasFCS || h.FrameContentSize != uint64(len(data)))) {
		t.Fatalf("sized frame: header %+v, %v: want content size %d", h, err, len(data))
	}
	return frame
}

// windowed compresses data as a stream with the given window, flushed after
// every piece of the given size, or once if that is zero: a flush ends a
// block. Like streamed, the frame does not declare its content size.
func windowed(t *testing.T, data []byte, window, piece int) []byte {
	t.Helper()
	var buf bytes.Buffer
	w, err := zstd.NewWriter(&buf, zstd.WithWindowSize(window))
	if err != nil {
		t.Fatal(err)
	}
	if piece == 0 {
		piece = len(data)/2 + 1
	}
	for rest := data; len(rest) > 0; {
		n := min(len(rest), piece)
		if _, err := w.Write(rest[:n]); err != nil {
			t.Fatal(err)
		}
		if err := w.Flush(); err != nil {
			t.Fatal(err)
		}
		rest = rest[n:]
	}
	if err := w.Close(); err != nil {
		t.Fatal(err)
	}
	var h zstd.Header
	if err := h.Decode(buf.Bytes()); err != nil || h.HasFCS || h.WindowSize != uint64(window) {
		t.Fatalf("windowed frame: header %+v, %v: want a window of %d and no content size", h, err, window)
	}
	return buf.Bytes()
}

// allocated reports the bytes that f allocates.
func allocated(f func()) uint64 {
	var before, after runtime.MemStats
	runtime.ReadMemStats(&before)
	f()
	runtime.ReadMemStats(&after)
	return after.TotalAlloc - before.TotalAlloc
}

// The limit is on the decoded size: a frame is read up to exactly the limit
// and refused beyond it, whether or not it declares its size, and however
// far the first guess at an undeclared size is from it.
func TestDecompressLimit(t *testing.T) {
	random := make([]byte, 300_000)
	rand.New(rand.NewSource(1)).Read(random)
	contents := map[string][]byte{
		"incompressible": random,
		"text":           bytes.Repeat([]byte("s3://bucket/prefix/array/c/0/1/2 "), 9_000),
		"zeros":          make([]byte, 3<<20), // 3 MiB from about 100 bytes: the capacity grows several times
		"mixed":          append(bytes.Repeat([]byte{7}, 200_000), random[:70_000]...),
		"short":          []byte("0123456789abcdefghijklmnopqrstuvwxyz0123456789abcdefghijklmnopqrstuvwxyz"),
	}
	for name, data := range contents {
		for kind, frame := range map[string][]byte{"sized": sized(t, data), "streamed": streamed(t, data)} {
			size := int64(len(data))
			for _, limit := range []int64{0, -1, size, size + 1, 2 * size, 1 << 30} {
				out, err := Decompress(frame, limit)
				if err != nil || !bytes.Equal(out, data) {
					t.Errorf("%s/%s with limit %d: %d bytes, %v", name, kind, limit, len(out), err)
				}
				if limit > 0 && cap(out)-len(out) > len(out)/4 {
					t.Errorf("%s/%s with limit %d: capacity %d for %d bytes", name, kind, limit, cap(out), len(out))
				}
				// The destination is sized from the headers, not from the limit.
				if got := allocated(func() { Decompress(frame, limit) }); limit > 0 && got > 3*uint64(size)+512<<10 {
					t.Errorf("%s/%s with limit %d: decoding %d bytes allocated %d", name, kind, limit, size, got)
				}
			}
			for _, limit := range []int64{1, size / 2, size - 1} {
				if out, err := Decompress(frame, limit); !errors.Is(err, ErrTooLarge) || out != nil {
					t.Errorf("%s/%s with limit %d: %d bytes, %v: want ErrTooLarge", name, kind, limit, len(out), err)
				}
			}
		}
	}
}

// Without a limit, frames that do not state their size take no more memory than
// what they hold, whether their headers allow about as much or far more (#143).
func TestDecompressUnsized(t *testing.T) {
	const window = 1 << 20
	random := make([]byte, 2<<20)
	rand.New(rand.NewSource(1)).Read(random)
	text := bytes.Repeat([]byte("s3://bucket/prefix/array/c/0/1/2 "), 100_000)
	var mixed []byte // as chunk refs are: IDs, which do not compress, between what does
	for i := 0; i < len(random); i += 12 {
		mixed = append(append(mixed, random[i:min(i+12, len(random))]...), "\x00\x00\x00\x00 12345678"...)
	}
	for name, c := range map[string]struct{ data, frame []byte }{
		"incompressible": {random, windowed(t, random, window, 0)},
		"mixed":          {mixed, windowed(t, mixed, window, 0)},
		"text":           {text, windowed(t, text, window, 0)},
		"small blocks":   {mixed, windowed(t, mixed, window, 10_000)},
		"two frames":     {append(text[:len(text):len(text)], mixed...), append(windowed(t, text, window, 0), windowed(t, mixed, window, 0)...)},
	} {
		if _, err := Decompress(c.frame, 0); err != nil { // the shared decoder allocates its own memory
			t.Fatalf("%s: %v", name, err)
		}
		var out []byte
		var err error
		got := allocated(func() { out, err = Decompress(c.frame, 0) })
		if err != nil || !bytes.Equal(out, c.data) {
			t.Fatalf("%s: %d bytes, %v; want %d", name, len(out), err, len(c.data))
		}
		// The decoder that counts needs a window and some blocks, if the
		// garbage collector took the last one.
		if size := uint64(len(c.data)); got > size+size/4+window+1<<20 {
			t.Errorf("%s: decoding %d bytes allocated %d", name, size, got)
		}
		// Damage is reported as the decoder reports it.
		d, err := sharedDecoder()
		if err != nil {
			t.Fatal(err)
		}
		flipped := bytes.Clone(c.frame)
		flipped[len(flipped)-2] ^= 1 // in the checksum
		for _, frame := range [][]byte{c.frame[:len(c.frame)/2], c.frame[:len(c.frame)-1], flipped} {
			_, want := d.DecodeAll(frame, nil)
			if out, err := Decompress(frame, 0); want == nil || err == nil || err.Error() != want.Error() {
				t.Errorf("%s, damaged: %d bytes, %v; want %v", name, len(out), err, want)
			}
		}
	}
}

// Frames that follow one another count together.
func TestDecompressLimitCountsEveryFrame(t *testing.T) {
	a, b := bytes.Repeat([]byte("a"), 50_000), bytes.Repeat([]byte("b"), 70_000)
	for kind, frames := range map[string][]byte{
		"sized":    append(sized(t, a), sized(t, b)...),
		"streamed": append(streamed(t, a), streamed(t, b)...),
		"both":     append(sized(t, a), streamed(t, b)...),
		// Their headers allow more than they hold, in a window that the
		// limits are no smaller than: the decoder is given the limit.
		"small windows": append(windowed(t, a, 16<<10, 0), windowed(t, b, 16<<10, 0)...),
	} {
		if out, err := Decompress(frames, 120_000); err != nil || !bytes.Equal(out, append(a, b...)) {
			t.Errorf("%s with limit 120000: %d bytes, %v", kind, len(out), err)
		}
		if _, err := Decompress(frames, 119_999); !errors.Is(err, ErrTooLarge) {
			t.Errorf("%s with limit 119999: %v: want ErrTooLarge", kind, err)
		}
	}
}

// A frame's window does not count towards the limit: a frame written as a
// stream declares its level's window (128 MiB at level 22) even when it
// holds a few bytes.
func TestDecompressLimitIgnoresWindow(t *testing.T) {
	frame := []byte{0x28, 0xb5, 0x2f, 0xfd, 0x00, 17 << 3} // magic, no content size, a 128 MiB window
	frame = append(frame, 5<<3|1, 0x00, 0x00)              // a last, raw block of five bytes
	frame = append(frame, "hello"...)
	var h zstd.Header
	if err := h.Decode(frame); err != nil || h.WindowSize != 128<<20 || h.HasFCS {
		t.Fatalf("header %+v, %v: want a 128 MiB window and no content size", h, err)
	}
	for _, limit := range []int64{0, 5, 1 << 10} {
		if out, err := Decompress(frame, limit); err != nil || string(out) != "hello" {
			t.Errorf("limit %d: %q, %v", limit, out, err)
		}
	}
	if _, err := Decompress(frame, 4); !errors.Is(err, ErrTooLarge) {
		t.Errorf("limit 4: %v: want ErrTooLarge", err)
	}
}

// Refusing a frame costs no more memory than a few times the limit, whatever
// the frame would decode to.
func TestDecompressLimitBoundsAllocation(t *testing.T) {
	const limit = 1 << 20
	bomb := make([]byte, 256<<20)
	for kind, frame := range map[string][]byte{"sized": sized(t, bomb), "streamed": streamed(t, bomb)} {
		if len(frame) > 64<<10 {
			t.Fatalf("%s: the frame is %d bytes", kind, len(frame))
		}
		Decompress(frame, limit) // builds the shared decoder outside the measurement
		var err error
		got := allocated(func() { _, err = Decompress(frame, limit) })
		if !errors.Is(err, ErrTooLarge) {
			t.Errorf("%s: %v: want ErrTooLarge", kind, err)
		}
		// Measured: nothing for the frame that declares its size. The
		// other has a window of 8 MiB, larger than the limit: up to 3.4
		// times the limit, and 4.6 under the race detector.
		if got > 5*limit {
			t.Errorf("%s: refusing a frame of %d bytes allocated %d KiB with a limit of %d KiB", kind, len(frame), got>>10, limit>>10)
		}
	}
}

// Input that is not zstd fails as it does without a limit.
func TestDecompressLimitKeepsErrors(t *testing.T) {
	data := bytes.Repeat([]byte("icechunk "), 5_000)
	truncated := sized(t, data)
	truncated = truncated[:len(truncated)-3]
	for name, src := range map[string][]byte{"not zstd": []byte("not a zstd frame at all"), "truncated": truncated, "empty": nil} {
		_, want := Decompress(src, 0)
		_, got := Decompress(src, 1<<20)
		if (want == nil) != (got == nil) || (want != nil && want.Error() != got.Error()) {
			t.Errorf("%s: %v with a limit, %v without", name, got, want)
		}
	}
}

// Decode applies the limit to the payload of a file, compressed or not, and
// names the kind of file that it refuses.
func TestDecodeLimit(t *testing.T) {
	payload := bytes.Repeat([]byte("payload "), 1_000)
	compressed, err := Encode(FileTypeSnapshot, 2, payload)
	if err != nil {
		t.Fatal(err)
	}
	plain := append(append([]byte(nil), compressed[:HeaderLen]...), payload...)
	plain[HeaderLen-1] = CompressionNone
	size := int64(len(payload))
	for name, file := range map[string][]byte{"compressed": compressed, "uncompressed": plain} {
		for _, limit := range []int64{0, size, size + 1} {
			if _, body, err := Decode(file, FileTypeSnapshot, limit); err != nil || !bytes.Equal(body, payload) {
				t.Errorf("%s with limit %d: %d bytes, %v", name, limit, len(body), err)
			}
		}
		_, body, err := Decode(file, FileTypeSnapshot, size-1)
		if !errors.Is(err, ErrTooLarge) || errors.Is(err, ErrFormat) || body != nil || !strings.Contains(err.Error(), "snapshot") || !strings.Contains(err.Error(), "7999 bytes") {
			t.Errorf("%s with limit %d: %d bytes, %v: want ErrTooLarge naming the snapshot and the limit", name, size-1, len(body), err)
		}
	}
}

// As upstream, whose buffer for a decompressed virtual chunk location is
// MAX_DECOMPRESSED_LOCATION_SIZE (1024) bytes: a longer location is refused.
func TestDictDecoderLocationLength(t *testing.T) {
	dict := []byte("s3://bucket/some/prefix/of/virtual/files/part-00.nc")
	enc, err := zstd.NewWriter(nil, zstd.WithEncoderDictRaw(0, dict))
	if err != nil {
		t.Fatal(err)
	}
	dec, err := NewDictDecoder(dict)
	if err != nil {
		t.Fatal(err)
	}
	location := func(n int) string {
		return "s3://bucket/some/prefix/" + strings.Repeat("x", n-len("s3://bucket/some/prefix/"))
	}
	for _, n := range []int{30, 1023, 1024} {
		want := location(n)
		if got, err := dec.Decode(enc.EncodeAll([]byte(want), nil)); err != nil || got != want {
			t.Errorf("%d bytes: %d bytes, %v", n, len(got), err)
		}
	}
	for _, n := range []int{1025, 1500, 1 << 20} {
		if got, err := dec.Decode(enc.EncodeAll([]byte(location(n)), nil)); err == nil || got != "" || !strings.Contains(err.Error(), "longer than 1024 bytes") {
			t.Errorf("%d bytes: %d bytes, %v: want a refusal", n, len(got), err)
		}
	}
	// A refusal leaves the decoder usable.
	if got, err := dec.Decode(enc.EncodeAll([]byte(location(40)), nil)); err != nil || got != location(40) {
		t.Errorf("after a refusal: %q, %v", got, err)
	}
}

// rawFrame is a frame with the given window descriptor, no content size and
// the given blocks.
func rawFrame(windowDescriptor byte, blocks ...[]byte) []byte {
	frame := []byte{0x28, 0xb5, 0x2f, 0xfd, 0x00, windowDescriptor}
	for _, block := range blocks {
		frame = append(frame, block...)
	}
	return frame
}

// block is a raw (kind 0) or RLE (kind 1) block.
func block(kind, size int, last bool, content ...byte) []byte {
	header := size<<3 | kind<<1
	if last {
		header |= 1
	}
	return append([]byte{byte(header), byte(header >> 8), byte(header >> 16)}, content...)
}

// literalsBlock is a compressed block that holds n copies of one byte, as
// RLE literals with no sequences.
func literalsBlock(n int, last bool) []byte {
	literals := 1 | 3<<2 | n<<4 // RLE, with a header of three bytes
	content := []byte{byte(literals), byte(literals >> 8), byte(literals >> 16), 'z', 0}
	header := len(content)<<3 | 2<<1
	if last {
		header |= 1
	}
	return append([]byte{byte(header), byte(header >> 8), byte(header >> 16)}, content...)
}

// decodedBound reads the frame and block headers: what raw and RLE blocks
// state counts exactly, a compressed block for the most it may hold, and a
// declared content size for itself.
func TestDecodedBound(t *testing.T) {
	const wide = 17 << 3 // a 128 MiB window
	random := make([]byte, 300_000)
	rand.New(rand.NewSource(2)).Read(random)
	hello := rawFrame(0, block(0, 5, true, []byte("hello")...))
	rle := rawFrame(wide, block(0, 3, false, []byte("abc")...), block(1, 100_000, true, 'z'))
	skippable := append([]byte{0x50, 0x2a, 0x4d, 0x18, 4, 0, 0, 0, 1, 2, 3, 4}, hello...)
	checksummed := append(sized(t, random), hello...)
	var first zstd.Header
	if err := first.Decode(checksummed); err != nil || !first.HasCheckSum {
		t.Fatalf("the encoder's frames have no checksum: %+v, %v", first, err)
	}
	for name, frame := range map[string][]byte{
		"a block larger than its window":     rawFrame(0x07, literalsBlock(1921, true)),
		"a block larger than a block may be": rawFrame(8<<3, literalsBlock(maxBlockSize+1, true)),
	} {
		if out, err := Decompress(frame, 0); err == nil {
			t.Errorf("%s decodes, to %d bytes", name, len(out))
		}
	}
	for _, c := range []struct {
		name     string
		frame    []byte
		size     uint64 // what it decodes to
		most     uint64 // what its headers allow
		tooLarge uint64 // the largest limit at which its headers alone refuse it
	}{
		{"raw block", hello, 5, 5, 4},
		{"raw and RLE blocks", rle, 100_003, 100_003, 100_002},
		{"after a skippable frame", skippable, 5, 5, 4},
		{"two frames", append(append([]byte{}, hello...), rle...), 100_008, 100_008, 100_007},
		{"declared size", sized(t, random), 300_000, 300_000, 299_999},
		{"raw blocks of a stream", streamed(t, random), 300_000, 300_000, 299_999},             // random bytes do not compress
		{"compressed zeros", streamed(t, make([]byte, 300_000)), 300_000, 4 * maxBlockSize, 0}, // two blocks either side of the flush
		{"small window", sized(t, []byte("0123456789abcdefghij0123456789abcdefghij")), 40, 1024, 0},
		{"after a frame with a checksum", checksummed, 300_005, 300_005, 300_004},
		// The decoder holds a block to the window too: one byte more and it fails.
		{"a block that fills its window", rawFrame(0x07, literalsBlock(1920, true)), 1920, 1920, 0},
		{"blocks that fill their window", rawFrame(0, literalsBlock(1024, false), literalsBlock(1024, true)), 2048, 2048, 0},
		{"a block in a window of 88 KiB", rawFrame(6<<3|3, literalsBlock(88_001, true)), 88_001, 90_112, 0},
		{"a block in a window of 256 KiB", rawFrame(8<<3, literalsBlock(maxBlockSize, true)), maxBlockSize, maxBlockSize, 0},
	} {
		out, err := Decompress(c.frame, 0)
		if err != nil || uint64(len(out)) != c.size {
			t.Errorf("%s: decodes to %d bytes, %v: want %d", c.name, len(out), err, c.size)
			continue
		}
		if most, _, tooLarge := decodedBound(c.frame, 1<<40); most != c.most || tooLarge {
			t.Errorf("%s: bound %d, %v: want %d", c.name, most, tooLarge, c.most)
		}
		if c.tooLarge > 0 {
			if _, _, tooLarge := decodedBound(c.frame, c.tooLarge); !tooLarge {
				t.Errorf("%s: not refused by its headers at limit %d", c.name, c.tooLarge)
			}
			if _, _, tooLarge := decodedBound(c.frame, c.tooLarge+1); tooLarge {
				t.Errorf("%s: refused by its headers at limit %d", c.name, c.tooLarge+1)
			}
		}
		// Cut short anywhere, it is walked without a panic and to no more.
		for n := range len(c.frame) {
			if most, _, _ := decodedBound(c.frame[:n], 1<<40); most > c.most {
				t.Errorf("%s cut to %d bytes: bound %d, more than %d", c.name, n, most, c.most)
			}
		}
	}
}

// Damaged frames decode, or fail, the same with a limit that they fit in as
// with none.
func TestDecompressLimitOnDamagedFrames(t *testing.T) {
	r := rand.New(rand.NewSource(3))
	random := make([]byte, 200_000)
	r.Read(random)
	text := bytes.Repeat([]byte("icechunk manifests hold chunk references, "), 6_000)
	mixed := append(random[:50_000:50_000], text...)
	frames := [][]byte{sized(t, text), streamed(t, text), streamed(t, random), sized(t, mixed)}
	// Without a checksum, far more of the damage goes unnoticed.
	for _, data := range [][]byte{text, random, mixed} {
		var stream bytes.Buffer
		w, err := zstd.NewWriter(&stream, zstd.WithEncoderCRC(false))
		if err != nil {
			t.Fatal(err)
		}
		frames = append(frames, w.EncodeAll(data, nil))
		w.Write(data[:len(data)/3])
		w.Flush()
		w.Write(data[len(data)/3:])
		if err := w.Close(); err != nil {
			t.Fatal(err)
		}
		frames = append(frames, stream.Bytes())
	}
	// And one whose headers allow more than the limit, in a small window.
	frames = append(frames, windowed(t, text, 64<<10, 100))
	decoded := 0
	for i := range 4_000 {
		frame := append([]byte(nil), frames[i%len(frames)]...)
		for range 1 + r.Intn(3) {
			switch r.Intn(3) {
			case 0:
				frame[r.Intn(len(frame))] ^= 1 << r.Intn(8)
			case 1:
				frame[r.Intn(min(len(frame), 64))] = byte(r.Intn(256)) // the headers
			case 2:
				frame = frame[:r.Intn(len(frame))]
			}
			if len(frame) == 0 {
				break
			}
		}
		const limit = 4 << 20 // many times what any of them holds
		want, wantErr := Decompress(frame, 0)
		got, gotErr := Decompress(frame, limit)
		if (wantErr == nil) != (gotErr == nil) || (wantErr == nil && !bytes.Equal(want, got)) {
			t.Fatalf("damaged frame %d (%x...): %d bytes, %v with a limit; %d bytes, %v without", i, frame[:min(len(frame), 24)], len(got), gotErr, len(want), wantErr)
		}
		// It is too large only if its headers say so.
		if _, _, tooLarge := decodedBound(frame, limit); errors.Is(gotErr, ErrTooLarge) && !tooLarge {
			t.Fatalf("damaged frame %d (%x...) is too large for %d bytes; without a limit: %d bytes, %v", i, frame[:min(len(frame), 24)], limit, len(want), wantErr)
		}
		if wantErr != nil {
			continue
		}
		decoded++
		// What decodes, its headers allowed.
		if most, _, tooLarge := decodedBound(frame, uint64(len(want))); tooLarge || most < uint64(len(want)) {
			t.Fatalf("damaged frame %d (%x...) decodes to %d bytes: its headers allow %d (too large: %v)", i, frame[:min(len(frame), 24)], len(want), most, tooLarge)
		}
	}
	t.Logf("%d of the damaged frames decode", decoded)
	if decoded < 500 {
		t.Errorf("only %d of the damaged frames decode", decoded)
	}
}

// The headers of every metadata file among the fixtures allow at least what
// it decodes to: Decompress sizes its destination from them.
func TestDecodedBoundOnFixtures(t *testing.T) {
	var files, declared int
	err := filepath.WalkDir("../../testdata", func(path string, d fs.DirEntry, err error) error {
		if err != nil || d.IsDir() {
			return err
		}
		buf, err := os.ReadFile(path)
		if err != nil {
			return err
		}
		h, err := ParseHeader(buf)
		if err != nil || h.Compression != CompressionZstd {
			return nil // not a metadata file
		}
		frame := buf[HeaderLen:]
		out, err := Decompress(frame, 0)
		if err != nil {
			t.Errorf("%s: %v", path, err)
			return nil
		}
		files++
		size := uint64(len(out))
		most, _, tooLarge := decodedBound(frame, size)
		if tooLarge || most < size {
			t.Errorf("%s: decodes to %d bytes, its headers allow %d (too large: %v)", path, size, most, tooLarge)
		}
		var header zstd.Header
		if err := header.Decode(frame); err != nil {
			t.Errorf("%s: %v", path, err)
		} else if header.HasFCS {
			declared++
			if most != size {
				t.Errorf("%s: declares %d bytes, its headers allow %d", path, size, most)
			}
			if _, _, tooLarge := decodedBound(frame, size-1); !tooLarge {
				t.Errorf("%s: declares %d bytes, not refused by its headers at one less", path, size)
			}
		}
		for _, limit := range []int64{int64(size), int64(size) + 1, 1 << 30} {
			if got, err := Decompress(frame, limit); err != nil || !bytes.Equal(got, out) {
				t.Errorf("%s with limit %d: %d bytes, %v: want %d", path, limit, len(got), err, size)
			}
		}
		if size > 1 {
			if got, err := Decompress(frame, int64(size)-1); !errors.Is(err, ErrTooLarge) || got != nil {
				t.Errorf("%s with limit %d: %d bytes, %v", path, size-1, len(got), err)
			}
		}
		return nil
	})
	if err != nil {
		t.Fatal(err)
	}
	// Both kinds are among them: upstream's older writers streamed.
	if files < 200 || declared == 0 || declared == files {
		t.Errorf("%d metadata files, %d of which declare their size", files, declared)
	}
}

// Should the headers ever allow less than the input holds, it is decoded all
// the same, for a second decode.
func TestDecompressWithinUnderestimate(t *testing.T) {
	text := bytes.Repeat([]byte("icechunk manifests hold chunk references, "), 6_000)
	for kind, frame := range map[string][]byte{"sized": sized(t, text), "streamed": streamed(t, text)} {
		for _, ceiling := range []uint64{uint64(len(text)), uint64(len(text)) + 1, 1 << 22} {
			for _, most := range []uint64{0, 10, uint64(len(text)) - 1} {
				out, err := decompressWithin(frame, most, 1<<40, ceiling)
				if err != nil || !bytes.Equal(out, text) {
					t.Errorf("%s allowed %d bytes, within %d: %d bytes, %v", kind, most, ceiling, len(out), err)
				}
			}
		}
		for _, most := range []uint64{0, 10, 1 << 22} {
			if out, err := decompressWithin(frame, most, 1<<40, uint64(len(text))-1); err == nil || out != nil {
				t.Errorf("%s allowed %d bytes, within one less than it holds: %d bytes, %v", kind, most, len(out), err)
			}
		}
	}
}

// The largest window is reported as the decoder reckons it: a frame in a
// single segment has its content size for one, and none is under 1 KiB.
func TestDecodedBoundWindow(t *testing.T) {
	hello := rawFrame(0, block(0, 5, true, []byte("hello")...))
	wide := rawFrame(17<<3, block(0, 5, true, []byte("hello")...))
	segment := func(descriptor byte, size ...byte) []byte {
		return append(append([]byte{0x28, 0xb5, 0x2f, 0xfd, descriptor}, size...), block(1, 0, true, 'z')...)
	}
	for _, c := range []struct {
		name   string
		frame  []byte
		window uint64
	}{
		{"none", nil, 0},
		{"1 KiB", hello, 1 << 10},
		{"1920 bytes", rawFrame(0x07, literalsBlock(1920, true)), 1920},
		{"128 MiB", wide, 128 << 20},
		{"the larger of two", append(append([]byte{}, wide...), hello...), 128 << 20},
		{"the larger of two, last", append(append([]byte{}, hello...), wide...), 128 << 20},
		{"a single segment of 5 bytes", segment(0x20, 5), 1 << 10},
		{"a single segment of 300 bytes", segment(0x60, 44, 0), 1 << 10},
		{"a single segment of 70,000 bytes", segment(0xa0, 0x70, 0x11, 0x01, 0x00), 70_000},
		{"the encoder's 64 KiB", windowed(t, make([]byte, 300_000), 64<<10, 0), 64 << 10},
	} {
		if _, window, _ := decodedBound(c.frame, 1<<40); window != c.window {
			t.Errorf("%s: window %d, want %d", c.name, window, c.window)
		}
	}
}

// A frame that does not declare its size, in a window no larger than the
// limit, is refused within a block of the limit: the decoder does not grow
// its destination to find out.
func TestDecompressLimitStopsWithinABlock(t *testing.T) {
	zeros := make([]byte, 256<<20)
	text := bytes.Repeat([]byte("icechunk manifests hold chunk references, "), 300_000)
	for _, c := range []struct {
		name   string
		frame  []byte
		limits []int64
	}{
		{"zeros in the encoder's window of 8 MiB", streamed(t, zeros), []int64{8 << 20, 16 << 20, 64 << 20}},
		{"zeros in a window of 2 MiB", windowed(t, zeros, 2<<20, 0), []int64{2 << 20, 4 << 20, 16 << 20, 64 << 20}},
		{"text in a window of 64 KiB", windowed(t, text, 64<<10, 0), []int64{64 << 10, 1 << 20, 4 << 20, int64(len(text)) - 1}},
	} {
		for _, limit := range c.limits {
			Decompress(c.frame, limit) // builds the decoder for this limit outside the measurement
			var out []byte
			var err error
			got := allocated(func() { out, err = Decompress(c.frame, limit) })
			if !errors.Is(err, ErrTooLarge) || out != nil {
				t.Errorf("%s with limit %d: %d bytes, %v: want ErrTooLarge", c.name, limit, len(out), err)
			}
			if most := uint64(limit) + maxBlockSize + 1<<20; got > most {
				t.Errorf("%s: refusing it allocated %d KiB with a limit of %d KiB", c.name, got>>10, limit>>10)
			}
		}
	}
}

// Blocks far smaller than they may be: the headers allow many times what
// the frame holds, and many times the limit. It is decoded all the same,
// into no more than the limit and a block.
func TestDecompressLimitManySmallBlocks(t *testing.T) {
	data := bytes.Repeat([]byte("icechunk manifests hold chunk references, "), 6_000)
	size := int64(len(data))
	for _, window := range []int{64 << 10, 8 << 20} {
		frame := windowed(t, data, window, 100)
		if most, _, _ := decodedBound(frame, 1<<40); most < 100<<20 {
			t.Fatalf("window %d: the headers allow %d bytes", window, most)
		}
		for _, limit := range []int64{size, size + 1, 1 << 20, 16 << 20} {
			Decompress(frame, limit)
			var out []byte
			var err error
			got := allocated(func() { out, err = Decompress(frame, limit) })
			if err != nil || !bytes.Equal(out, data) {
				t.Errorf("window %d with limit %d: %d bytes, %v", window, limit, len(out), err)
			}
			if cap(out)-len(out) > len(out)/4 {
				t.Errorf("window %d with limit %d: capacity %d for %d bytes", window, limit, cap(out), len(out))
			}
			if most := uint64(limit) + maxBlockSize + uint64(size) + 1<<20; got > most {
				t.Errorf("window %d with limit %d: decoding %d bytes allocated %d KiB", window, limit, size, got>>10)
			}
		}
		for _, limit := range []int64{size - 1, 100_000, 70_000, 1} {
			if out, err := Decompress(frame, limit); !errors.Is(err, ErrTooLarge) || out != nil {
				t.Errorf("window %d with limit %d: %d bytes, %v: want ErrTooLarge", window, limit, len(out), err)
			}
		}
	}
}

// A second frame takes the input past the limit: by less than a block, by
// more than one, and by more than the destination has room for.
func TestDecompressLimitPassedInALaterFrame(t *testing.T) {
	const limit = 300_000
	piece := func(n int) []byte { return windowed(t, bytes.Repeat([]byte("ab"), n/2), 16<<10, 0) }
	for _, sizes := range [][]int{{250_000, 50_002}, {250_000, 60_000}, {50_000, 400_000}, {250_000, 250_000}, {290_000, 290_000, 290_000}, {100_000, 100_000, 100_000, 100_000}} {
		var frames []byte
		total := 0
		for _, n := range sizes {
			frames = append(frames, piece(n)...)
			total += n
		}
		if out, err := Decompress(frames, 0); err != nil || len(out) != total {
			t.Fatalf("frames of %v: %d bytes, %v", sizes, len(out), err)
		}
		if out, err := Decompress(frames, limit); !errors.Is(err, ErrTooLarge) || out != nil {
			t.Errorf("frames of %v with limit %d: %d bytes, %v: want ErrTooLarge", sizes, limit, len(out), err)
		}
		if out, err := Decompress(frames, int64(total)); err != nil || len(out) != total {
			t.Errorf("frames of %v with limit %d: %d bytes, %v", sizes, total, len(out), err)
		}
	}
}

// A frame that declares its size and is cut short, or declares more than it
// holds, fails as it does without a limit, in a destination of what it
// declares: not of the limit.
func TestDecompressLimitOnShortDeclaredFrames(t *testing.T) {
	const limit = 64 << 20
	text := bytes.Repeat([]byte("icechunk manifests hold chunk references, "), 24_000)
	whole := sized(t, text)
	declaring := func(size uint32) []byte { // a frame that declares size bytes and holds five
		frame := []byte{0x28, 0xb5, 0x2f, 0xfd, 0x80, 0x00, byte(size), byte(size >> 8), byte(size >> 16), byte(size >> 24)}
		return append(frame, block(0, 5, true, []byte("hello")...)...)
	}
	for name, c := range map[string]struct {
		frame    []byte
		declared uint64
	}{
		"cut in half":           {whole[:len(whole)/2], uint64(len(text))},
		"without its last byte": {whole[:len(whole)-1], uint64(len(text))},
		"declares 1 MiB":        {declaring(1 << 20), 1 << 20},
		"declares 32 MiB":       {declaring(32 << 20), 32 << 20},
	} {
		var h zstd.Header
		if err := h.Decode(c.frame); err != nil || !h.HasFCS || h.FrameContentSize != c.declared {
			t.Fatalf("%s: header %+v, %v: want a content size of %d", name, h, err, c.declared)
		}
		_, want := Decompress(c.frame, 0)
		Decompress(c.frame, limit)
		var out []byte
		var err error
		got := allocated(func() { out, err = Decompress(c.frame, limit) })
		if want == nil || err == nil || err.Error() != want.Error() || out != nil {
			t.Errorf("%s: %d bytes, %v with a limit; %v without", name, len(out), err, want)
		}
		if got > c.declared+1<<20 {
			t.Errorf("%s: it declares %d KiB and failing on it allocated %d KiB", name, c.declared>>10, got>>10)
		}
	}
}

// flexBuilder lays out a FlexBuffer by hand, with 4-byte slots, so that
// tests can share what EncodeFlexBuffer never does.
type flexBuilder struct{ buf []byte }

func (b *flexBuilder) u32(v int) { b.buf = binary.LittleEndian.AppendUint32(b.buf, uint32(v)) }

func (b *flexBuilder) align() {
	for len(b.buf)%4 != 0 {
		b.buf = append(b.buf, 0)
	}
}

// offset writes a slot that points back at pos.
func (b *flexBuilder) offset(pos int) { b.u32(len(b.buf) - pos) }

// vector writes an untyped vector whose elements, of type typ, point at
// targets, and returns where its elements start.
func (b *flexBuilder) vector(typ int, targets []int) int {
	b.align()
	b.u32(len(targets))
	data := len(b.buf)
	for _, pos := range targets {
		b.offset(pos)
	}
	for range targets {
		b.buf = append(b.buf, byte(typ<<2|2))
	}
	return data
}

// root ends the buffer with its root, a value of type typ at pos.
func (b *flexBuilder) root(typ, pos int) []byte {
	b.align()
	b.offset(pos)
	return append(b.buf, byte(typ<<2|2), 4)
}

// sharedVectors is a FlexBuffer of `levels` untyped vectors of n elements
// each. Every element of vector k points at vector k-1, so the buffer stores
// each vector once while what it decodes to has n^levels leaves. Vector 0
// holds n nulls. TestOpenRefusesSharedFlexBufferVectors has a copy.
func sharedVectors(n, levels int) []byte {
	var b flexBuilder
	b.u32(n)
	child := len(b.buf)
	for range n {
		b.u32(0)
	}
	b.buf = append(b.buf, make([]byte, n)...) // fbtNull
	for range levels - 1 {
		child = b.vector(fbtVector, slices.Repeat([]int{child}, n))
	}
	return b.root(fbtVector, child)
}

// sharedText is a vector of n elements of type typ (a string or a blob) that
// all point at one of size bytes.
func sharedText(typ, n, size int) []byte {
	var b flexBuilder
	b.u32(size)
	data := len(b.buf)
	b.buf = append(b.buf, bytes.Repeat([]byte("s"), size)...)
	b.buf = append(b.buf, 0)
	return b.root(fbtVector, b.vector(typ, slices.Repeat([]int{data}, n)))
}

// sharedKeys is a vector of maps that all have the same keys, and what it
// decodes to. The maps share one vector of offsets to the keys, as
// flexbuffers' SHARE_KEYS and SHARE_KEY_VECTORS write them.
func sharedKeys(maps, keys int) ([]byte, []any) {
	var b flexBuilder
	var names []string
	var keyPos []int
	for j := range keys {
		names = append(names, fmt.Sprintf("a key that every map shares, number %02d", j))
		keyPos = append(keyPos, len(b.buf))
		b.buf = append(append(b.buf, names[j]...), 0)
	}
	b.align()
	b.u32(keys)
	keyVector := len(b.buf)
	for _, pos := range keyPos {
		b.offset(pos)
	}
	var mapPos []int
	var want []any
	for i := range maps {
		b.align()
		b.offset(keyVector)
		b.u32(4) // the width of the offsets to the keys
		b.u32(keys)
		mapPos = append(mapPos, len(b.buf))
		m := map[string]any{}
		for j := range keys {
			b.u32(i*keys + j)
			m[names[j]] = int64(i*keys + j)
		}
		for range keys {
			b.buf = append(b.buf, fbtInt<<2|2)
		}
		want = append(want, m)
	}
	return b.root(fbtVector, b.vector(fbtMap, mapPos)), want
}

// A FlexBuffer is refused once it decodes to more than it holds, which only
// offsets that share a vector make it do, before the decoder allocates what
// the shared vector decodes to each time. Five levels of 20 elements would
// be 3,200,000 values from 526 bytes, and seven levels 1,280,000,000 (#83,
// from the 17 December 2026 audit).
func TestFlexBufferSharedVectors(t *testing.T) {
	if v, err := DecodeFlexBuffer(sharedVectors(20, 1)); err != nil || len(v.([]any)) != 20 {
		t.Fatalf("one vector of 20 nulls: %v, %v", v, err)
	}
	for levels := 2; levels <= 7; levels++ {
		buf := sharedVectors(20, levels)
		for name, decode := range map[string]func([]byte) (any, error){"DecodeFlexBuffer": DecodeFlexBuffer, "FlexTypes": FlexTypes} {
			var v any
			var err error
			got := allocated(func() { v, err = decode(buf) })
			// Fatal: a decoder that accepts these would take seven levels to
			// tens of gigabytes.
			if !errors.Is(err, ErrFormat) || !strings.Contains(err.Error(), "decodes to more than it holds") || v != nil {
				t.Fatalf("%s of %d levels (%d bytes): %v: want ErrFormat", name, levels, len(buf), err)
			}
			// Measured: under 3 KiB.
			if got > 16<<10 {
				t.Errorf("%s of %d levels (%d bytes): refusing it allocated %d bytes", name, levels, len(buf), got)
			}
		}
	}
}

// Writers share keys, the vectors of offsets to them, and strings: those
// decode once each, however many offsets share them. A blob is a slice of
// its own each time it is decoded, so a shared one counts each time.
func TestFlexBufferSharedKeysAndStrings(t *testing.T) {
	buf, want := sharedKeys(100, 8)
	got, err := DecodeFlexBuffer(buf)
	if err != nil || !reflect.DeepEqual(got, want) {
		t.Fatalf("100 maps with 8 shared keys: %v", err)
	}
	if keys := 100 * 8 * len("a key that every map shares, number 00"); keys <= len(buf) {
		t.Fatalf("the keys decode to %d bytes, no more than the %d of the buffer", keys, len(buf))
	}

	buf = sharedText(fbtString, 100, 200)
	if 100*200 <= len(buf) {
		t.Fatalf("the strings decode to %d bytes, no more than the %d of the buffer", 100*200, len(buf))
	}
	v, err := DecodeFlexBuffer(buf)
	if err != nil {
		t.Fatalf("100 offsets to one string: %v", err)
	}
	s := strings.Repeat("s", 200)
	if !reflect.DeepEqual(v, slices.Repeat([]any{s}, 100)) {
		t.Errorf("100 offsets to one string: %v", v)
	}

	if v, err := DecodeFlexBuffer(sharedText(fbtBlob, 100, 200)); !errors.Is(err, ErrFormat) || v != nil {
		t.Errorf("100 offsets to one blob: %v: want ErrFormat", err)
	}
}

// longText is a vector of three elements in 24 bytes: two offsets to one
// blob of five bytes, then a value of type typ (a string or a blob) whose
// length, eight bytes wide, is n. Decoding the blob twice leaves 5 bytes of
// the reader's budget for that value.
func longText(typ int, n uint64) []byte {
	buf := binary.LittleEndian.AppendUint64(nil, n)           // 0-7: the length of the value, whose bytes start at 8
	buf = append(buf, 5, 'a', 'a', 'a', 'a', 'a')             // 8: the blob's length; 9-13: the blob
	buf = append(buf, 3, 6, 7, 9)                             // 14: the vector's length; 15-17: offsets back to the blob (9), the blob (9) and the value (8)
	buf = append(buf, fbtBlob<<2, fbtBlob<<2, byte(typ<<2|3)) // 18-20: the elements' types; the value's length has width 8
	return append(buf, 6, fbtVector<<2, 1)                    // 21-23: the root: an offset back to the vector (15), its type and its width
}

// A string or a blob whose length is more than the buffer holds is refused
// as out of bounds. One of 2^63-1 was not, with fewer than 7 bytes of the
// reader's budget left: added to the value's start it wrapped to less than
// the buffer's size, and spending it wrapped too and raised the budget, so
// the decoder sliced the buffer with it and panicked (#92, from the
// 23 December 2026 review).
func TestFlexBufferTextLongerThanBuffer(t *testing.T) {
	for _, typ := range []int{fbtString, fbtBlob} {
		// 1<<32 + 5 is 5 as an int of 32 bits. The last two fit in the
		// buffer's 24 bytes, but not after the value's start at 8.
		for _, n := range []uint64{math.MaxInt64, math.MaxInt64 - 1, math.MaxInt64 - 2, 1 << 63, math.MaxUint64, 1<<32 + 5, 25, 24, 17} {
			buf := longText(typ, n)
			for name, decode := range map[string]func([]byte) (any, error){"DecodeFlexBuffer": DecodeFlexBuffer, "FlexTypes": FlexTypes} {
				v, err := decode(buf)
				if !errors.Is(err, ErrFormat) || !strings.Contains(err.Error(), "out of bounds") || v != nil {
					t.Errorf("%s of a %s of %d bytes in a buffer of %d: %v, %v: want ErrFormat for a length out of bounds", name, flexTypeNames[typ], n, len(buf), v, err)
				}
			}
		}
	}
}

// The reader's two checks do not rely on a length being bounded before it
// reaches them: bounds refuses a range whose end overflows, and spend a
// negative size, which would raise the budget.
func TestFlexReaderChecksDoNotOverflow(t *testing.T) {
	r := newFlexReader(make([]byte, 24), false)
	for _, c := range []struct{ off, n int }{{0, 0}, {0, 24}, {8, 16}, {23, 1}, {24, 0}} {
		if err := r.bounds(c.off, c.n); err != nil {
			t.Errorf("bounds(%d, %d) in 24 bytes: %v", c.off, c.n, err)
		}
	}
	for _, c := range []struct{ off, n int }{
		{0, 25}, {8, 17}, {24, 1}, {25, 0}, {-1, 1}, {0, -1},
		{8, math.MaxInt}, {8, math.MaxInt - 7}, {24, math.MaxInt - 23}, {math.MaxInt, 1}, {math.MaxInt, math.MaxInt},
	} {
		if err := r.bounds(c.off, c.n); !errors.Is(err, ErrFormat) {
			t.Errorf("bounds(%d, %d) in 24 bytes: %v, want ErrFormat", c.off, c.n, err)
		}
	}
	// 5 bytes are left, as when the reader reaches the string of longText,
	// whose width and length add up to math.MinInt + 7.
	for _, n := range []int{0, 1, 5} {
		if err := newFlexReader(make([]byte, 5), false).spend(n); err != nil {
			t.Errorf("spend(%d) of 5 bytes: %v", n, err)
		}
	}
	for _, n := range []int{6, math.MaxInt, -1, math.MinInt + 7, math.MinInt} {
		if err := newFlexReader(make([]byte, 5), false).spend(n); !errors.Is(err, ErrFormat) {
			t.Errorf("spend(%d) of 5 bytes: %v, want ErrFormat", n, err)
		}
	}
}

// Whatever it is given, the decoder fails or returns at most a value for
// each byte of the buffer, and FlexTypes fails with it.
func FuzzDecodeFlexBuffer(f *testing.F) {
	for _, v := range []any{
		nil, true, int64(-7), uint64(1 << 63), 0.25, "héllo", []byte{1, 2, 3}, []any{},
		map[string]any{"author": "go", "n": 42, "nested": map[string]any{"list": []any{1, "two", 3.5, false, nil}}},
	} {
		buf, err := EncodeFlexBuffer(v)
		if err != nil {
			f.Fatal(err)
		}
		f.Add(buf)
	}
	keys, _ := sharedKeys(3, 2)
	f.Add(keys)
	f.Add(sharedText(fbtString, 3, 5))
	f.Add(sharedText(fbtBlob, 3, 5))
	f.Add(sharedVectors(3, 1))
	f.Add(sharedVectors(3, 3))
	f.Add(longText(fbtString, math.MaxInt64))
	f.Add(longText(fbtBlob, math.MaxInt64))
	f.Fuzz(func(t *testing.T, buf []byte) {
		v, err := DecodeFlexBuffer(buf)
		if _, typesErr := FlexTypes(buf); (err == nil) != (typesErr == nil) {
			t.Fatalf("DecodeFlexBuffer: %v; FlexTypes: %v", err, typesErr)
		}
		if err != nil {
			return
		}
		values, blobs := 0, 0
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
			case []byte:
				blobs += len(x)
			}
		}
		walk(v)
		if values > len(buf)+1 || blobs > len(buf) {
			t.Fatalf("%d bytes decode to %d values and %d bytes of blobs", len(buf), values, blobs)
		}
	})
}

// Package format implements the Icechunk binary file envelope (header +
// compressed flatbuffer payload) and the small self-describing encodings used
// for metadata values (MessagePack in spec v1, FlexBuffers in spec v2).
package format

import (
	"bytes"
	"errors"
	"fmt"
	"io"
	"math"
	"strings"
	"sync"

	"github.com/klauspost/compress/zstd"
)

// Magic is the UTF-8 encoding of "ICE🧊CHUNK" that starts every metadata file.
var Magic = []byte("ICE🧊CHUNK")

const (
	implNameLen = 24
	// HeaderLen is the size of the fixed binary header.
	HeaderLen = 12 + implNameLen + 3
)

// FileType is the kind of metadata file announced by the header.
type FileType uint8

const (
	FileTypeSnapshot       FileType = 1
	FileTypeManifest       FileType = 2
	FileTypeTransactionLog FileType = 4
	FileTypeRepoInfo       FileType = 6
)

func (t FileType) String() string {
	switch t {
	case FileTypeSnapshot:
		return "snapshot"
	case FileTypeManifest:
		return "manifest"
	case FileTypeTransactionLog:
		return "transaction log"
	case FileTypeRepoInfo:
		return "repo info"
	}
	return fmt.Sprintf("file type %d", uint8(t))
}

// Compression algorithms for the payload.
const (
	CompressionNone uint8 = 0
	CompressionZstd uint8 = 1
)

// Header is the parsed fixed-size header of a metadata file.
type Header struct {
	// Implementation is the writer's self-reported name, e.g. "ic-2.4.2".
	Implementation string
	SpecVersion    uint8
	FileType       FileType
	Compression    uint8
}

// ErrFormat wraps all malformed-file errors.
var ErrFormat = errors.New("icechunk format error")

// ParseHeader parses and validates the header at the start of buf.
func ParseHeader(buf []byte) (Header, error) {
	var h Header
	if len(buf) < HeaderLen {
		return h, fmt.Errorf("%w: file is %d bytes, shorter than the %d byte header", ErrFormat, len(buf), HeaderLen)
	}
	if !bytes.HasPrefix(buf, Magic) {
		return h, fmt.Errorf("%w: bad magic bytes, not an icechunk file", ErrFormat)
	}
	h.Implementation = strings.TrimRight(string(buf[len(Magic):len(Magic)+implNameLen]), " \x00")
	h.SpecVersion = buf[len(Magic)+implNameLen]
	h.FileType = FileType(buf[len(Magic)+implNameLen+1])
	h.Compression = buf[len(Magic)+implNameLen+2]
	if h.SpecVersion != 1 && h.SpecVersion != 2 {
		return h, fmt.Errorf("%w: unsupported spec version %d", ErrFormat, h.SpecVersion)
	}
	return h, nil
}

// ErrTooLarge means a file's payload is larger than the limit its reader set.
var ErrTooLarge = errors.New("icechunk: metadata file too large")

// zstd decoders are expensive to build; share one for whole-buffer decodes,
// and one that decodes no more than its destination's capacity.
var (
	decoderOnce sync.Once
	decoder     *zstd.Decoder
	decoderErr  error

	cappedOnce    sync.Once
	cappedDecoder *zstd.Decoder
	cappedErr     error
)

func sharedDecoder() (*zstd.Decoder, error) {
	decoderOnce.Do(func() {
		// Concurrency 0 = GOMAXPROCS parallel DecodeAll calls.
		decoder, decoderErr = zstd.NewReader(nil, zstd.WithDecoderConcurrency(0))
	})
	return decoder, decoderErr
}

func sharedCappedDecoder() (*zstd.Decoder, error) {
	cappedOnce.Do(func() {
		// The capacity of the destination is this decoder's only limit.
		cappedDecoder, cappedErr = zstd.NewReader(nil, zstd.WithDecoderConcurrency(0),
			zstd.WithDecodeAllCapLimit(true), zstd.WithDecoderMaxMemory(1<<63))
	})
	return cappedDecoder, cappedErr
}

// stopping is a capped decoder that also stops a frame once it has decoded
// to more than a limit. The limit is fixed when a decoder is built, so the
// one for the limit last asked for is kept.
var stopping struct {
	sync.Mutex
	limit   uint64
	decoder *zstd.Decoder
}

// stoppingDecoder returns a decoder that stops a frame once it has decoded
// to more than limit bytes. It refuses frames whose window is larger than
// limit, whatever they hold.
func stoppingDecoder(limit uint64) (*zstd.Decoder, error) {
	stopping.Lock()
	defer stopping.Unlock()
	if stopping.decoder == nil || stopping.limit != limit {
		d, err := zstd.NewReader(nil, zstd.WithDecoderConcurrency(0),
			zstd.WithDecodeAllCapLimit(true), zstd.WithDecoderMaxMemory(limit))
		if err != nil {
			return nil, err
		}
		stopping.limit, stopping.decoder = limit, d
	}
	return stopping.decoder, nil
}

// Decompress zstd-decodes whole frames. With a positive limit, input that
// decodes to more than limit bytes is refused with ErrTooLarge.
//
// The limit is on the decoded size alone: a frame written as a stream
// declares its level's window, however little it holds, and is not refused
// for that. Input that fits is decoded into a destination of no more than
// limit bytes and one block, and copied to one of its own size if that
// leaves it far from full. Input whose headers show that it does not fit is
// refused without decoding it. Whether the rest fits is found out by
// decoding it, which stops within a block of the limit; unless a frame of it
// has a window larger than the limit, or it passes the limit in a second
// frame: the decoder then grows its destination before it notices, and
// refusing the input has cost up to about three times the limit.
func Decompress(src []byte, limit int64) ([]byte, error) {
	if limit <= 0 {
		if out := decompressUnsized(src); out != nil {
			return out, nil
		}
		d, err := sharedDecoder()
		if err != nil {
			return nil, err
		}
		return d.DecodeAll(src, nil)
	}
	ceiling := min(uint64(limit), math.MaxInt-maxBlockSize)
	most, window, tooLarge := decodedBound(src, ceiling)
	if tooLarge {
		return nil, ErrTooLarge
	}
	return decompressWithin(src, most, window, ceiling)
}

// counters are decoders for one stream each, which decode it block by block.
var counters = sync.Pool{New: func() any {
	d, _ := zstd.NewReader(nil, zstd.WithDecoderConcurrency(1)) // fails only for bad options
	return d
}}

// decompressUnsized decodes frames that do not state what they decode to, as
// icechunk wrote them before 2.3.0, into a destination of the size that it
// takes. Given none, the decoder grows its own by a quarter at a time, and
// allocates more than five times what it returns. That is still best for
// small input, and it says what is wrong with damaged input: the result is
// nil for both, and for frames that do state their size.
func decompressUnsized(src []byte) []byte {
	var h zstd.Header
	if h.Decode(src) != nil || h.HasFCS {
		return nil
	}
	size, window, _ := decodedBound(src, math.MaxInt64)
	if size < 8*maxBlockSize {
		return nil
	}
	// zstd compresses a block only if that makes it smaller, so there is more
	// to come than src has. If the headers allow no more than twice that, their
	// word is good enough. They can allow far more than there is, because some
	// levels make many small blocks. Then src is decoded once to count, which
	// takes about as long as growing a destination does.
	if size > 2*uint64(len(src)) {
		d := counters.Get().(*zstd.Decoder)
		defer counters.Put(d)
		defer d.Reset(nil)
		if d.Reset(bytes.NewReader(src)) != nil {
			return nil
		}
		n, err := d.WriteTo(io.Discard)
		if err != nil {
			return nil
		}
		size = uint64(n)
	}
	out, err := decompressWithin(src, size, window, size)
	if err != nil {
		return nil
	}
	return out
}

// decompressWithin decodes src into no more than ceiling bytes. Its headers
// allow it to hold most bytes, in frames whose windows are at most window.
func decompressWithin(src []byte, most, window, ceiling uint64) ([]byte, error) {
	// The destination is allocated once, at what the headers allow, and the
	// decoder is held to it.
	d, err := sharedCappedDecoder()
	capacity := min(most, ceiling)
	if most > ceiling && window <= ceiling {
		// The headers allow more than the ceiling. A decoder that is given
		// the ceiling stops a frame that has passed it, which it sees at
		// the end of a block: with room for that block, it does not grow
		// its destination to get there. It also refuses larger windows.
		d, err = stoppingDecoder(ceiling)
		capacity = ceiling + maxBlockSize
	}
	if err != nil {
		return nil, err
	}
	for {
		out, err := d.DecodeAll(src, make([]byte, 0, capacity))
		if err != nil && outOfSpace(err, out) {
			if capacity < ceiling {
				// Not expected of input that decodes: the headers allowed
				// less than it holds. Rather that than refuse it.
				capacity = ceiling
				continue
			}
			return nil, ErrTooLarge
		}
		if err != nil {
			return nil, err
		}
		if uint64(len(out)) > ceiling {
			return nil, ErrTooLarge // not expected: the decoder checks this itself, after each frame
		}
		if cap(out)-len(out) > len(out)/4 {
			out = append(make([]byte, 0, len(out)), out...) // blocks far smaller than they may be
		}
		return out, nil
	}
}

// outOfSpace reports whether err is how the decoder says that out, which it
// was decoding into, is too small or holds more than it may. Its Go code
// finds out after a block, and returns ErrDecoderSizeExceeded. Its assembly
// finds out before it writes, and returns the error that it also has for a
// block that holds more than a block may: which is what that error means
// when there was room for a block.
func outOfSpace(err error, out []byte) bool {
	if errors.Is(err, zstd.ErrDecoderSizeExceeded) {
		return true
	}
	return strings.HasPrefix(err.Error(), "output bigger than max block size") && cap(out)-len(out) < maxBlockSize
}

// maxBlockSize is the most that one zstd block decodes to.
const maxBlockSize = 128 << 10

// decodedBound reports the most that the zstd frames of src can decode to,
// going by their frame and block headers alone, the largest window among
// them, and whether they must decode to more than limit. A raw or RLE block
// states its size and a compressed block holds at most maxBlockSize, or the
// frame's window if that is less; a frame that declares its content size
// decodes to exactly that, or fails. It stops where src stops being well
// formed, as decoding does.
func decodedBound(src []byte, limit uint64) (most, window uint64, tooLarge bool) {
	var least uint64
	for len(src) > 0 {
		var h zstd.Header
		if h.Decode(src) != nil {
			break
		}
		if h.Skippable {
			n := uint64(h.HeaderSize) + uint64(h.SkippableSize)
			if n > uint64(len(src)) {
				break
			}
			src = src[n:]
			continue
		}
		frameWindow := h.WindowSize
		if h.SingleSegment {
			// It has no window but itself, which the decoder takes for one.
			frameWindow = max(h.FrameContentSize, zstd.MinWindowSize)
		}
		window = max(window, frameWindow)
		var stated, all uint64 // what raw and RLE blocks hold, and with the most that compressed ones may
		pos, complete := uint64(h.HeaderSize), false
		for !complete && pos+3 <= uint64(len(src)) {
			block := uint64(src[pos]) | uint64(src[pos+1])<<8 | uint64(src[pos+2])<<16
			size := block >> 3
			pos += 3
			switch block >> 1 & 3 {
			case 0: // raw
				stated, all, pos = stated+size, all+size, pos+size
			case 1: // RLE: one byte, size times
				stated, all, pos = stated+size, all+size, pos+1
			case 2: // compressed
				all, pos = all+min(frameWindow, maxBlockSize), pos+size
			default: // reserved
				pos = uint64(len(src)) + 1
			}
			if pos > uint64(len(src)) {
				break
			}
			complete = block&1 != 0
		}
		if h.HasFCS {
			// Whatever its blocks, as far as they go: the decoder wants
			// room for what the frame declares before it starts on it.
			stated, all = h.FrameContentSize, h.FrameContentSize
		}
		if stated > limit-least {
			return 0, window, true
		}
		least, most = least+stated, most+all
		if h.HasCheckSum {
			pos += 4
		}
		if !complete || pos > uint64(len(src)) {
			break
		}
		src = src[pos:]
	}
	return most, window, false
}

// Decode validates the header of an icechunk metadata file, checks that it
// has the expected type, and returns the header and decompressed flatbuffer.
// With a positive limit, a file whose flatbuffer is larger than limit bytes
// is refused with ErrTooLarge.
func Decode(buf []byte, want FileType, limit int64) (Header, []byte, error) {
	h, err := ParseHeader(buf)
	if err != nil {
		return h, nil, err
	}
	if h.FileType != want {
		return h, nil, fmt.Errorf("%w: expected a %s file, found a %s file", ErrFormat, want, h.FileType)
	}
	body := buf[HeaderLen:]
	switch h.Compression {
	case CompressionNone:
		if limit > 0 && int64(len(body)) > limit {
			return h, nil, fmt.Errorf("%w: %s is larger than %d bytes", ErrTooLarge, want, limit)
		}
		return h, body, nil
	case CompressionZstd:
		out, err := Decompress(body, limit)
		if errors.Is(err, ErrTooLarge) {
			return h, nil, fmt.Errorf("%w: %s decompresses to more than %d bytes", ErrTooLarge, want, limit)
		}
		if err != nil {
			return h, nil, fmt.Errorf("%w: decompressing %s: %v", ErrFormat, want, err)
		}
		return h, out, nil
	}
	return h, nil, fmt.Errorf("%w: unknown compression algorithm %d", ErrFormat, h.Compression)
}

// MaxLocationLen is the longest virtual chunk location, in bytes, that is
// read from its compressed form: upstream's MAX_DECOMPRESSED_LOCATION_SIZE.
const MaxLocationLen = 1024

// DictDecoder decompresses zstd frames that were compressed with a manifest's
// location dictionary.
type DictDecoder struct {
	mu  sync.Mutex
	dec *zstd.Decoder
	buf [MaxLocationLen]byte
}

// NewDictDecoder builds a decoder from a dictionary in zstd's standard format
// (as produced by ZDICT_trainFromBuffer). Raw-content dictionaries, which
// lack the zstd dictionary magic, are also accepted.
func NewDictDecoder(dict []byte) (*DictDecoder, error) {
	var opt zstd.DOption
	if len(dict) >= 4 && bytes.Equal(dict[:4], []byte{0x37, 0xA4, 0x30, 0xEC}) {
		opt = zstd.WithDecoderDicts(dict)
	} else {
		opt = zstd.WithDecoderDictRaw(0, dict)
	}
	d, err := zstd.NewReader(nil, zstd.WithDecoderConcurrency(1), zstd.WithDecodeAllCapLimit(true), opt)
	if err != nil {
		return nil, fmt.Errorf("%w: loading location dictionary: %v", ErrFormat, err)
	}
	return &DictDecoder{dec: d}, nil
}

// Decode decompresses one location. As upstream, which decompresses into a
// buffer of MaxLocationLen bytes, it refuses one that is longer.
func (d *DictDecoder) Decode(src []byte) (string, error) {
	d.mu.Lock()
	defer d.mu.Unlock()
	out, err := d.dec.DecodeAll(src, d.buf[:0])
	if errors.Is(err, zstd.ErrDecoderSizeExceeded) {
		return "", fmt.Errorf("it is longer than %d bytes", MaxLocationLen)
	}
	if err != nil {
		return "", err
	}
	return string(out), nil
}

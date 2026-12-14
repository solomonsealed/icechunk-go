package icechunk

// A sharer tells a decoder when to remember what it decodes, so that it reads
// a file in time and memory that the size of the file bounds.
//
// Two offsets of a flatbuffer may point at the same string or vector, so that
// the size of a file does not bound what it holds: a snapshot of 83 kB in
// which 5,000 offsets point at one array of 5,000 manifest refs holds
// 25,000,000 of them, a gigabyte when each node gets its own, and a repo info
// file of 28 kB in which 10,000 deleted tags are one string of 128 KiB holds
// as much. The strings and vectors of a file that shares none lie side by
// side, and add up to less than its size. So a decoder counts the bytes of
// those it decodes, and once they exceed the size of the file it remembers
// what each one decodes to from then on, by where it starts, and decodes it
// once. A file that shares nothing pays for the count alone.
//
// What is remembered is handed out again, so that what a file stores once
// decodes to one slice, which every holder of it shares.
//
// Strings and vectors that overlap without starting at the same place are
// different ones here, and each of them is decoded.
type sharer struct {
	// budget is how many bytes of strings and vectors may still be decoded
	// before the decoder starts to remember them.
	budget  int
	sharing bool
}

// sharerOf returns the sharer for the decoder of a file: it lets as many
// bytes be decoded as the file has before the decoder remembers.
func sharerOf(buf []byte) sharer { return sharer{budget: len(buf)} }

// spend counts the size bytes of a string or vector that was decoded, and
// reports whether the decoder is to remember what it decoded to.
func (s *sharer) spend(size int) bool {
	if s.sharing {
		return true
	}
	s.budget -= size
	s.sharing = s.budget < 0
	return false
}

// remember keeps v as what the string or vector that starts at a position
// decoded to. Nothing is kept for a negative position: that of a field its
// table lacks, or of one whose decoding began before the decoder remembered.
func remember[T any](m *map[int]T, at int, v T) {
	if at < 0 {
		return
	}
	if *m == nil {
		*m = make(map[int]T)
	}
	(*m)[at] = v
}

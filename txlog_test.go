package icechunk

import (
	"errors"
	"io/fs"
	"os"
	"path/filepath"
	"reflect"
	"strings"
	"testing"

	flatbuffers "github.com/google/flatbuffers/go"

	"github.com/solomonsealed/icechunk-go/internal/fbs"
	"github.com/solomonsealed/icechunk-go/internal/format"
)

// txLogWithMoves encodes a transaction log holding moves, each with the
// fields its map gives ("from", "to", "node_id", "node_type").
func txLogWithMoves(t *testing.T, moves []map[string]any) []byte {
	t.Helper()
	b := flatbuffers.NewBuilder(1024)
	offs := make([]flatbuffers.UOffsetT, len(moves))
	for i, m := range moves {
		var from, to flatbuffers.UOffsetT
		if s, ok := m["from"].(string); ok {
			from = b.CreateString(s)
		}
		if s, ok := m["to"].(string); ok {
			to = b.CreateString(s)
		}
		fbs.MoveOperationStart(b)
		if from != 0 {
			fbs.MoveOperationAddFrom(b, from)
		}
		if to != 0 {
			fbs.MoveOperationAddTo(b, to)
		}
		if id, ok := m["node_id"].(NodeID); ok {
			fbs.MoveOperationAddNodeId(b, createID8(b, id))
		}
		if typ, ok := m["node_type"].(fbs.NodeType); ok {
			fbs.MoveOperationAddNodeType(b, typ)
		}
		offs[i] = fbs.MoveOperationEnd(b)
	}
	return finishTxLog(t, b, offsetVector(b, nil), offsetVector(b, offs))
}

// finishTxLog encodes a transaction log of the updated chunks and the moves
// that were built in b, with no node in its other lists.
func finishTxLog(t *testing.T, b *flatbuffers.Builder, chunks, moved flatbuffers.UOffsetT) []byte {
	t.Helper()
	empty := idVector8(b, nil)
	fbs.TransactionLogStart(b)
	fbs.TransactionLogAddId(b, createID12(b, SnapshotID{1}))
	fbs.TransactionLogAddNewGroups(b, empty)
	fbs.TransactionLogAddNewArrays(b, empty)
	fbs.TransactionLogAddDeletedGroups(b, empty)
	fbs.TransactionLogAddDeletedArrays(b, empty)
	fbs.TransactionLogAddUpdatedArrays(b, empty)
	fbs.TransactionLogAddUpdatedGroups(b, empty)
	fbs.TransactionLogAddUpdatedChunks(b, chunks)
	fbs.TransactionLogAddMovedNodes(b, moved)
	b.FinishWithFileIdentifier(fbs.TransactionLogEnd(b), fileIdentifier)
	raw, err := format.Encode(format.FileTypeTransactionLog, writeSpecVersion, b.FinishedBytes())
	if err != nil {
		t.Fatal(err)
	}
	return raw
}

// As upstream, a move needs all four of its fields, though the schema does
// not require them, and a known node type.
func TestTxLogMoves(t *testing.T) {
	move := func(drop string, typ fbs.NodeType) map[string]any {
		m := map[string]any{"from": "/a", "to": "/b/a", "node_id": NodeID{7}, "node_type": typ}
		delete(m, drop)
		return m
	}
	tx, err := parseTxLog(txLogWithMoves(t, []map[string]any{move("", fbs.NodeTypeArray), move("", fbs.NodeTypeGroup)}), 0)
	if err != nil {
		t.Fatal(err)
	}
	if want := []Move{{"/a", "/b/a"}, {"/a", "/b/a"}}; !reflect.DeepEqual(tx.moved, want) {
		t.Errorf("moves %v, want %v", tx.moved, want)
	}
	for _, drop := range []string{"from", "to", "node_id"} {
		if _, err := parseTxLog(txLogWithMoves(t, []map[string]any{move(drop, fbs.NodeTypeArray)}), 0); !errors.Is(err, ErrFormat) {
			t.Errorf("a move without %s: %v", drop, err)
		}
	}
	if _, err := parseTxLog(txLogWithMoves(t, []map[string]any{move("", 2)}), 0); !errors.Is(err, ErrFormat) {
		t.Errorf("a move of node type 2: %v", err)
	}
}

// sharedTxLog is a transaction log in which n offsets point at one array's
// updated chunks, whose m offsets point at one chunk of k coordinates.
func sharedTxLog(t *testing.T, n, m, k int) []byte {
	t.Helper()
	b := flatbuffers.NewBuilder(1024)
	fbs.ChunkIndicesStartCoordsVector(b, k)
	for i := k - 1; i >= 0; i-- {
		b.PrependUint32(uint32(i))
	}
	coords := b.EndVector(k)
	fbs.ChunkIndicesStart(b)
	fbs.ChunkIndicesAddCoords(b, coords)
	chunk := fbs.ChunkIndicesEnd(b)
	offs := make([]flatbuffers.UOffsetT, m)
	for i := range offs {
		offs[i] = chunk
	}
	chunks := offsetVector(b, offs)
	fbs.ArrayUpdatedChunksStart(b)
	fbs.ArrayUpdatedChunksAddNodeId(b, createID8(b, NodeID{7}))
	fbs.ArrayUpdatedChunksAddChunks(b, chunks)
	array := fbs.ArrayUpdatedChunksEnd(b)
	offs = make([]flatbuffers.UOffsetT, n)
	for i := range offs {
		offs[i] = array
	}
	return finishTxLog(t, b, offsetVector(b, offs), offsetVector(b, nil))
}

// txLogSize is the size of a transaction log's flatbuffer.
func txLogSize(t *testing.T, raw []byte) int {
	t.Helper()
	_, buf, err := format.Decode(raw, format.FileTypeTransactionLog, 0)
	if err != nil {
		t.Fatal(err)
	}
	return len(buf)
}

// A transaction log whose offsets share tables is refused when it lists
// more chunks than it has bytes for, and refusing it takes memory in
// proportion to its size. In each of these n offsets point at one array,
// whose n offsets point at one chunk: n*n chunks in 8n bytes. Decoded, those
// of the largest take half a gigabyte.
func TestTxLogOfSharedOffsets(t *testing.T) {
	const perByte = 16
	for _, n := range []int{500, 1000, 2000} {
		raw := sharedTxLog(t, n, n, 4)
		size := txLogSize(t, raw)
		var err error
		got := allocated(func() { _, err = parseTxLog(raw, 0) })
		if !errors.Is(err, ErrFormat) {
			t.Errorf("a log of %d bytes that lists %d chunks: %v, want ErrFormat", size, n*n, err)
		}
		if got > perByte*uint64(size) {
			t.Errorf("refusing a log of %d bytes allocated %d bytes, %d for each of its own", size, got, got/uint64(size))
		}
		t.Logf("%d offsets to %d chunks, %d bytes: %d bytes allocated, %v", n, n, size, got, err)
	}
}

// What a log may share is set by its size: each chunk it lists counts for
// 16 bytes and 4 for each coordinate, and the log is read for as long as
// they come to no more than it has.
func TestTxLogSharingWithinItsSize(t *testing.T) {
	for _, k := range []int{0, 1, 4} {
		read, refused := 0, 0
		for m := 1; m <= 64; m++ {
			raw := sharedTxLog(t, 1, m, k)
			size := txLogSize(t, raw)
			tx, err := parseTxLog(raw, 0)
			if fits := m*(chunkBytes+4*k) <= size; !fits {
				refused++
				if !errors.Is(err, ErrFormat) {
					t.Errorf("%d offsets to a chunk of %d coordinates in %d bytes: %v, want ErrFormat", m, k, size, err)
				}
				continue
			}
			read++
			if err != nil {
				t.Errorf("%d offsets to a chunk of %d coordinates in %d bytes: %v", m, k, size, err)
				continue
			}
			want := make([][]uint32, m)
			for i := range want {
				want[i] = make([]uint32, k)
				for j := range want[i] {
					want[i][j] = uint32(j)
				}
			}
			if got := tx.updatedChunks[NodeID{7}]; !reflect.DeepEqual(got, want) {
				t.Errorf("%d offsets to a chunk of %d coordinates: chunks %v", m, k, got)
			}
		}
		if read == 0 || refused == 0 {
			t.Errorf("chunks of %d coordinates: %d logs read and %d refused, want some of each", k, read, refused)
		}
	}
}

// A log that stores each chunk once is read whatever it lists: a chunk
// counts for the bytes it takes there and no more, so that the chunks of one
// array count for nearly all the bytes of its log, and never for more.
func TestTxLogsOfWritersAreRead(t *testing.T) {
	scalars := &txLog{id: SnapshotID{1}, updatedChunks: map[NodeID][][]uint32{}}
	for i := range 5000 {
		scalars.updatedChunks[NodeID{1, byte(i), byte(i >> 8)}] = [][]uint32{{}}
	}
	vector := &txLog{id: SnapshotID{2}, updatedChunks: map[NodeID][][]uint32{}}
	for i := range 20000 {
		vector.updatedChunks[NodeID{2}] = append(vector.updatedChunks[NodeID{2}], []uint32{uint32(i)})
	}
	mixed := &txLog{id: SnapshotID{3}, updatedChunks: map[NodeID][][]uint32{}}
	for i := range 3000 {
		id := NodeID{3, byte(i % 7)}
		mixed.updatedChunks[id] = append(mixed.updatedChunks[id], make([]uint32, i%7))
		for j := range mixed.updatedChunks[id][i/7] {
			mixed.updatedChunks[id][i/7][j] = uint32(i)
		}
	}
	for name, tx := range map[string]*txLog{"arrays without dimensions": scalars, "one array of one dimension": vector, "arrays of up to six dimensions": mixed} {
		raw, err := encodeTxLog(tx)
		if err != nil {
			t.Fatal(err)
		}
		got, err := parseTxLog(raw, 0)
		if err != nil {
			t.Errorf("%s: %v", name, err)
			continue
		}
		if !reflect.DeepEqual(got.updatedChunks, tx.updatedChunks) {
			t.Errorf("%s: the chunks read are not those written", name)
		}
		count := 0
		for _, chunks := range tx.updatedChunks {
			for _, c := range chunks {
				count += chunkBytes + 4*len(c)
			}
		}
		t.Logf("%s: the chunks count for %d of %d bytes", name, count, txLogSize(t, raw))
	}
}

// The transaction logs of the fixtures, upstream's and this writer's, are
// read.
func TestTxLogsOfFixturesAreRead(t *testing.T) {
	logs := 0
	err := filepath.WalkDir("testdata", func(path string, d fs.DirEntry, err error) error {
		if err != nil || d.IsDir() || filepath.Base(filepath.Dir(path)) != "transactions" {
			return err
		}
		raw, err := os.ReadFile(path)
		if err != nil {
			return err
		}
		if _, err := parseTxLog(raw, 0); err != nil {
			t.Errorf("%s: %v", path, err)
		}
		logs++
		return nil
	})
	if err != nil {
		t.Fatal(err)
	}
	if logs == 0 {
		t.Error("no transaction log found in testdata")
	}
}

// The moves of a log take memory in proportion to its size, whatever its
// offsets share: here every move of 2,000 is from and to one path of 64 KiB,
// a quarter of a gigabyte when each move has its own.
func TestTxLogOfSharedPaths(t *testing.T) {
	const moves, perByte = 2000, 16
	long := "/" + strings.Repeat("p", 64<<10)
	b := flatbuffers.NewBuilder(1024)
	path := b.CreateString(long)
	offs := make([]flatbuffers.UOffsetT, moves)
	for i := range offs {
		fbs.MoveOperationStart(b)
		fbs.MoveOperationAddFrom(b, path)
		fbs.MoveOperationAddTo(b, path)
		fbs.MoveOperationAddNodeId(b, createID8(b, NodeID{7}))
		fbs.MoveOperationAddNodeType(b, fbs.NodeTypeArray)
		offs[i] = fbs.MoveOperationEnd(b)
	}
	raw := finishTxLog(t, b, offsetVector(b, nil), offsetVector(b, offs))
	size := txLogSize(t, raw)
	var tx *txLog
	var err error
	got := allocated(func() { tx, err = parseTxLog(raw, 0) })
	if err != nil {
		t.Fatal(err)
	}
	if len(tx.moved) != moves {
		t.Fatalf("%d moves, want %d", len(tx.moved), moves)
	}
	for i, m := range tx.moved {
		if m.From != long || m.To != long {
			t.Fatalf("move %d is from %d bytes to %d", i, len(m.From), len(m.To))
		}
	}
	if got > perByte*uint64(size) {
		t.Errorf("reading a log of %d bytes allocated %d bytes, %d for each of its own", size, got, got/uint64(size))
	}
	t.Logf("%d moves in %d bytes: %d bytes allocated", moves, size, got)
}

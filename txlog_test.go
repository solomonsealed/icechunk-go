package icechunk

import (
	"errors"
	"reflect"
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
	moved := offsetVector(b, offs)
	empty := idVector8(b, nil)
	chunks := offsetVector(b, nil)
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

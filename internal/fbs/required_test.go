package fbs

import (
	"encoding/binary"
	"os"
	"path/filepath"
	"reflect"
	"regexp"
	"strconv"
	"strings"
	"testing"

	flatbuffers "github.com/google/flatbuffers/go"
)

// schemaSource returns schema/*.fbs, without their comments.
func schemaSource(t *testing.T) string {
	t.Helper()
	files, err := filepath.Glob("schema/*.fbs")
	if err != nil || len(files) == 0 {
		t.Fatalf("no schema files: %v", err)
	}
	var src strings.Builder
	for _, f := range files {
		data, err := os.ReadFile(f)
		if err != nil {
			t.Fatal(err)
		}
		src.Write(regexp.MustCompile(`//[^\n]*`).ReplaceAll(data, nil))
		src.WriteByte('\n')
	}
	return src.String()
}

// schemaRequired derives the required fields of every table from
// schema/*.fbs. A field's vtable slot is 4 plus twice its position in the
// table, and a union takes two positions: the schemas assign no ids.
func schemaRequired(t *testing.T) map[string][]RequiredField {
	t.Helper()
	src := schemaSource(t)
	if regexp.MustCompile(`\(\s*id\s*:`).MatchString(src) {
		t.Fatal("a schema assigns field ids: slots no longer follow from field order")
	}
	unions := map[string]bool{}
	for _, m := range regexp.MustCompile(`\bunion\s+(\w+)`).FindAllStringSubmatch(src, -1) {
		unions[m[1]] = true
	}
	field := regexp.MustCompile(`(\w+)\s*:\s*([^;=()]+?)\s*(?:=[^;()]*)?(?:\(([^)]*)\))?\s*;`)
	out := map[string][]RequiredField{}
	tables := 0
	for _, m := range regexp.MustCompile(`\btable\s+(\w+)\s*\{([^}]*)\}`).FindAllStringSubmatch(src, -1) {
		tables++
		table, position := m[1], 0
		for _, f := range field.FindAllStringSubmatch(m[2], -1) {
			name, typ := f[1], strings.TrimSpace(f[2])
			required := regexp.MustCompile(`\brequired\b`).MatchString(f[3])
			slot := func() flatbuffers.VOffsetT { return flatbuffers.VOffsetT(4 + 2*position) }
			if unions[typ] {
				if required {
					out[table] = append(out[table], RequiredField{slot(), table + "." + name + "_type"})
				}
				position++
			}
			if required {
				out[table] = append(out[table], RequiredField{slot(), table + "." + name})
			}
			position++
		}
	}
	if tables < 30 || len(unions) != 2 {
		t.Fatalf("read %d tables and %d unions from the schemas", tables, len(unions))
	}
	return out
}

// Required is what the schemas say, and each field's slot is the one its
// generated accessor reads.
func TestRequiredMatchesSchema(t *testing.T) {
	want := schemaRequired(t)
	for table, fields := range want {
		if !reflect.DeepEqual(Required[table], fields) {
			t.Errorf("%s: required.go has %v, the schema %v", table, Required[table], fields)
		}
	}
	for table := range Required {
		if want[table] == nil {
			t.Errorf("%s: required.go lists required fields, the schema none", table)
		}
	}
	generated, err := os.ReadFile("all_generated.go")
	if err != nil {
		t.Fatal(err)
	}
	checked := 0
	for table, fields := range want {
		for _, f := range fields {
			accessor := ""
			for _, word := range strings.Split(strings.TrimPrefix(f.Name, table+"."), "_") {
				accessor += strings.ToUpper(word[:1]) + word[1:]
			}
			re := regexp.MustCompile(`func \(rcv \*` + table + `\) ` + accessor + `\([^)]*\)[^{]*\{\s*o := flatbuffers\.UOffsetT\(rcv\._tab\.Offset\((\d+)\)\)`)
			m := re.FindSubmatch(generated)
			if m == nil {
				t.Errorf("%s: no generated accessor %s", f.Name, accessor)
				continue
			}
			if string(m[1]) != strconv.Itoa(int(f.Slot)) {
				t.Errorf("%s: slot %d, but the generated accessor reads slot %s", f.Name, f.Slot, m[1])
			}
			checked++
		}
	}
	if checked < 50 {
		t.Errorf("checked the slots of %d fields only", checked)
	}
}

// tableWith builds a table whose vtable has the given slots, and no others,
// present. MissingRequired reads the vtable only.
func tableWith(slots map[flatbuffers.VOffsetT]bool, vtableSize int) (buf []byte, pos flatbuffers.UOffsetT) {
	buf = make([]byte, vtableSize)
	binary.LittleEndian.PutUint16(buf, uint16(vtableSize))
	binary.LittleEndian.PutUint16(buf[2:], 8)
	for slot := 4; slot < vtableSize; slot += 2 {
		if slots[flatbuffers.VOffsetT(slot)] {
			binary.LittleEndian.PutUint16(buf[slot:], 4)
		}
	}
	for len(buf)%4 != 0 {
		buf = append(buf, 0)
	}
	pos = flatbuffers.UOffsetT(len(buf))
	buf = binary.LittleEndian.AppendUint32(buf, uint32(pos)) // the vtable is at 0
	return append(buf, 0, 0, 0, 0), pos
}

// Every table names each of its required fields when it lacks it, the first
// one when it lacks several, and none when it has them all: with or without
// its other fields, and with a vtable too short to hold the field.
func TestMissingRequired(t *testing.T) {
	tables := map[string]interface {
		Init([]byte, flatbuffers.UOffsetT)
		MissingRequired() string
	}{
		"MetadataItem": new(MetadataItem), "Ref": new(Ref), "SnapshotInfo": new(SnapshotInfo),
		"TagCreatedUpdate": new(TagCreatedUpdate), "TagDeletedUpdate": new(TagDeletedUpdate),
		"BranchCreatedUpdate": new(BranchCreatedUpdate), "BranchDeletedUpdate": new(BranchDeletedUpdate),
		"BranchResetUpdate": new(BranchResetUpdate), "NewCommitUpdate": new(NewCommitUpdate),
		"CommitAmendedUpdate": new(CommitAmendedUpdate), "NewDetachedSnapshotUpdate": new(NewDetachedSnapshotUpdate),
		"Update": new(Update), "Repo": new(Repo), "ManifestRef": new(ManifestRef), "ArrayNodeData": new(ArrayNodeData),
		"NodeSnapshot": new(NodeSnapshot), "Snapshot": new(Snapshot), "ChunkRef": new(ChunkRef),
		"ArrayManifest": new(ArrayManifest), "Manifest": new(Manifest), "ChunkIndices": new(ChunkIndices),
		"ArrayUpdatedChunks": new(ArrayUpdatedChunks), "TransactionLog": new(TransactionLog),
	}
	if len(tables) != len(Required) {
		t.Fatalf("%d tables here, %d in Required", len(tables), len(Required))
	}
	const full = 4 + 2*16 // more slots than any table has fields
	for name, fields := range Required {
		table := tables[name]
		if table == nil {
			t.Errorf("%s: not tested", name)
			continue
		}
		missing := func(slots map[flatbuffers.VOffsetT]bool, vtableSize int) string {
			buf, pos := tableWith(slots, vtableSize)
			table.Init(buf, pos)
			return table.MissingRequired()
		}
		required, all := map[flatbuffers.VOffsetT]bool{}, map[flatbuffers.VOffsetT]bool{}
		for _, f := range fields {
			required[f.Slot] = true
		}
		for slot := flatbuffers.VOffsetT(4); slot < full; slot += 2 {
			all[slot] = true
		}
		last := int(fields[len(fields)-1].Slot)
		for what, got := range map[string]string{
			"every field":               missing(all, full),
			"the required fields only":  missing(required, full),
			"a vtable ending with them": missing(required, last+2),
		} {
			if got != "" {
				t.Errorf("%s with %s: missing %q", name, what, got)
			}
		}
		for _, f := range fields {
			if !strings.HasPrefix(f.Name, name+".") {
				t.Errorf("%s: field named %q", name, f.Name)
			}
			without := func(from map[flatbuffers.VOffsetT]bool) map[flatbuffers.VOffsetT]bool {
				out := map[flatbuffers.VOffsetT]bool{}
				for slot := range from {
					out[slot] = slot != f.Slot
				}
				return out
			}
			// A vtable that ends before the field lacks the required fields
			// after it too: the first one missing is named.
			for what, got := range map[string]string{
				"every other field":         missing(without(all), full),
				"the other required fields": missing(without(required), full),
				"a vtable ending before it": missing(all, int(f.Slot)),
			} {
				if got != f.Name {
					t.Errorf("%s with %s: missing %q, want %q", name, what, got, f.Name)
				}
			}
		}
		if got := missing(nil, 4); got != fields[0].Name {
			t.Errorf("%s with a vtable without fields: missing %q, want %q", name, got, fields[0].Name)
		}
		// A payload of zero bytes is a table at 0 whose vtable is itself.
		table.Init(make([]byte, 64), 0)
		if got := table.MissingRequired(); got != fields[0].Name {
			t.Errorf("%s of zero bytes: missing %q, want %q", name, got, fields[0].Name)
		}
	}
}

package serve

import (
	"context"
	"fmt"
	"math/rand/v2"
	"reflect"
	"runtime"
	"strings"
	"sync"
	"testing"

	icechunk "github.com/solomonsealed/icechunk-go"
	"github.com/solomonsealed/icechunk-go/storage"
)

// heapStore is memory storage that notes how much memory is in use at most when
// it is written to.
type heapStore struct {
	*storage.Memory
	mu   sync.Mutex
	most uint64
}

func (s *heapStore) Put(ctx context.Context, key string, data []byte, opts *storage.PutOptions) (string, error) {
	s.mu.Lock()
	s.most = max(s.most, heapInUse())
	s.mu.Unlock()
	return s.Memory.Put(ctx, key, data, opts)
}

func heapInUse() uint64 {
	runtime.GC()
	var m runtime.MemStats
	runtime.ReadMemStats(&m)
	return m.HeapAlloc
}

// PUT /array keeps its values in the type of the array. As decoded JSON they took
// 11 to 35 times the memory of the body, until the chunks were written (#179).
// The chunks are not compressed, or the memory of an encoder would count.
func TestPutMemory(t *testing.T) {
	const n = 1 << 16
	st := &heapStore{Memory: storage.NewMemory(nil)}
	repo, err := icechunk.Create(t.Context(), st, nil)
	if err != nil {
		t.Fatal(err)
	}
	s := &Service{Repo: repo, WriteToken: "secret"}
	if r := do(t, s, "POST", "/arrays/a", "secret", fmt.Sprintf(`{"shape":[%d],"chunk_shape":[%d],"data_type":"uint8","fill_value":0,"codecs":[{"name":"bytes"}]}`, n, n)); r.Status != 201 {
		t.Fatalf("%s", r.Body)
	}
	if r := do(t, s, "PUT", "/array/a", "secret", `{"shape":[1],"data":[1]}`); r.Status != 201 { // what a first write loads doesn't count
		t.Fatalf("%s", r.Body)
	}
	body := fmt.Appendf(nil, `{"shape":[%d],"data":[7`, n)
	for range n - 1 {
		body = fmt.Appendf(body, ",%d", rand.IntN(10))
	}
	body = append(body, "]}"...)
	st.most = 0
	before := heapInUse()
	if r := do(t, s, "PUT", "/array/a", "secret", string(body)); r.Status != 201 {
		t.Fatalf("%s", r.Body)
	}
	if more := st.most - before; more > 5*uint64(len(body)) {
		t.Errorf("a body of %d bytes takes %d more while it is written, %d times as much", len(body), more, more/uint64(len(body)))
	}
	if r := get(t, s, "/array/a?slice=0:1", nil); !strings.Contains(string(r.Body), "[7]") {
		t.Errorf("the values are %s", r.Body)
	}
}

// The data of PUT /array has to be a list with a value for each element, and
// each value of the kind that the array has, in this order.
func TestPutData(t *testing.T) {
	repo, err := icechunk.Create(t.Context(), storage.NewMemory(nil), nil)
	if err != nil {
		t.Fatal(err)
	}
	s := &Service{Repo: repo, WriteToken: "secret"}
	for _, dt := range []string{"int8", "uint8", "float32"} {
		if r := do(t, s, "POST", "/arrays/"+dt, "secret", fmt.Sprintf(`{"shape":[4],"chunk_shape":[2],"data_type":%q,"fill_value":0}`, dt)); r.Status != 201 {
			t.Fatalf("%s", r.Body)
		}
	}
	for _, c := range []struct {
		array, data string
		want        string // in the answer
	}{
		{"int8", `[1, 2]`, "snapshot"},
		{"int8", `["3",-4]`, "snapshot"},
		{"float32", `[null,"NaN"]`, "snapshot"},
		{"int8", `[]`, "0 values for shape [2]"},
		{"int8", `null`, "0 values for shape [2]"},
		{"int8", `[1]`, "1 values for shape [2]"},
		{"int8", `[true,2,3]`, "3 values for shape [2]"},
		{"int8", `7`, "data is not a list"},
		{"int8", `{"0":1}`, "data is not a list"},
		{"int8", `[1,true]`, "expected a number, got true"},
		{"int8", `[1.5,2]`, "invalid integer 1.5"},
		{"int8", `[1,128]`, "element 1"},
		{"uint8", `[-1,2]`, "invalid unsigned integer -1"},
		{"float32", `[[1,2],3]`, "expected a number, got [1 2]"},
		{"float32", `[1,2`, "invalid JSON body"},
	} {
		if r := do(t, s, "PUT", "/array/"+c.array, "secret", `{"shape":[2],"data":`+c.data+`}`); !strings.Contains(string(r.Body), c.want) || (r.Status == 201) != (c.want == "snapshot") {
			t.Errorf("%s in an array of %s: %d %s, want %s", c.data, c.array, r.Status, r.Body, c.want)
		}
	}
}

// A list taken apart value by value has the values that encoding/json finds in
// it, whatever they are.
func TestListValues(t *testing.T) {
	rnd := rand.New(rand.NewPCG(179, 0))
	pick := func(of ...string) string { return of[rnd.IntN(len(of))] }
	space := func() string { return pick("", "", " ", "\n\t", "\r\n ") }
	var value func(depth int) string
	list := func(depth int) string {
		text := "[" + space()
		for i := range rnd.IntN(4) {
			if i > 0 {
				text += "," + space()
			}
			text += value(depth) + space()
		}
		return text + "]"
	}
	value = func(depth int) string {
		switch k := rnd.IntN(8); {
		case k < 2 && depth < 4:
			return list(depth + 1)
		case k == 2 && depth < 4:
			return "{" + space() + pick(`"a"`, `"]"`, `"\"}"`) + space() + ":" + space() + value(depth+1) + space() + "}"
		case k < 5:
			return pick(`""`, `"a,b"`, `"[1]"`, `"\""`, `"\\"`, `"\\\"]"`, `" , "`, `"\u00e9\ud800\n"`, `"é"`, "\"\u00a0\"")
		case k == 5:
			return pick("null", "true", "false")
		}
		return pick("0", "-0", "17", "-2.50", "1e400", "123456789012345678901234567890")
	}
	for range 20000 {
		text, want, got := list(0), []any{}, []any{}
		if err := decodeJSON([]byte(text), &want); err != nil {
			t.Fatalf("%q: %v", text, err)
		}
		for v := range listValues([]byte(text)) {
			got = append(got, decodeValue(v))
		}
		if !reflect.DeepEqual(got, want) {
			t.Fatalf("the values of %q are %#v, want %#v", text, got, want)
		}
	}
}

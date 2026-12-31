package serve

import (
	"context"
	"encoding/json"
	"errors"
	"net/url"
	"slices"
	"strconv"
	"strings"
	"sync/atomic"
	"testing"

	icechunk "github.com/solomonsealed/icechunk-go"
	"github.com/solomonsealed/icechunk-go/icezarr"
	"github.com/solomonsealed/icechunk-go/storage"
	zarr "github.com/solomonsealed/zarr-go"
)

func do(t *testing.T, s *Service, method, target, token, body string) *Response {
	t.Helper()
	u, _ := url.Parse(target)
	h := map[string]string{}
	if token != "" {
		h["authorization"] = "Bearer " + token
	}
	return s.Handle(context.Background(), &Request{Method: method, URL: u, Header: h, Body: []byte(body)})
}

func TestWriteEndpoints(t *testing.T) {
	ctx := context.Background()
	repo, err := icechunk.Create(ctx, storage.NewMemory(nil), nil)
	if err != nil {
		t.Fatal(err)
	}
	s := &Service{Repo: repo}
	if r := do(t, s, "POST", "/arrays/a", "x", `{}`); r.Status != 405 {
		t.Errorf("writes without a token configured: %d", r.Status)
	}
	s.WriteToken = "secret"
	if r := do(t, s, "POST", "/arrays/a", "wrong", `{}`); r.Status != 401 {
		t.Errorf("bad token: %d", r.Status)
	}
	spec := `{"shape":[4,3],"chunk_shape":[2,2],"data_type":"float32","fill_value":"NaN",
		"dimension_names":["y",null],"attributes":{"units":"K"}}`
	if r := do(t, s, "POST", "/arrays/weather/temp?message=init", "secret", spec); r.Status != 201 {
		t.Fatalf("create: %d %s", r.Status, r.Body)
	}
	if r := do(t, s, "POST", "/arrays/weather/temp", "secret", spec); r.Status != 400 {
		t.Errorf("duplicate create: %d %s", r.Status, r.Body)
	}
	w := `{"start":[1,0],"shape":[2,3],"data":[1,2,3,4,null,"Infinity"]}`
	if r := do(t, s, "PUT", "/array/weather/temp", "secret", w); r.Status != 201 {
		t.Fatalf("write: %d %s", r.Status, r.Body)
	}
	r := get(t, s, "/array/weather/temp", nil)
	if string(r.Body) != `{"shape":[4,3],"dtype":"float32","data":[null,null,null,1,2,3,4,null,null,null,null,null]}` {
		t.Errorf("read back %s", r.Body)
	}
	if r := do(t, s, "PUT", "/array/weather/temp", "secret", `{"shape":[1],"data":[1]}`); r.Status != 400 {
		t.Errorf("bad write: %d %s", r.Status, r.Body)
	}
	var log []commitJSON
	json.Unmarshal(get(t, s, "/log", nil).Body, &log)
	if len(log) != 3 || log[0].Message != "write /weather/temp at [1 0]" || log[1].Message != "init" {
		t.Errorf("log = %+v", log)
	}
	// Parent groups were created like zarr-python does.
	if r := get(t, s, "/zarr/main/weather/zarr.json", nil); r.Status != 200 {
		t.Errorf("parent group: %d", r.Status)
	}
}

// putStore is memory storage that asks a function before each write. A commit
// makes several at once.
type putStore struct {
	*storage.Memory
	before func(key string) error
}

func (s *putStore) Put(ctx context.Context, key string, data []byte, opts *storage.PutOptions) (string, error) {
	if err := s.before(key); err != nil {
		return "", err
	}
	return s.Memory.Put(ctx, key, data, opts)
}

// The status of a refused write says whether the client has to change the
// request (400), start from the new state (409) or try again (503), or whether
// the server failed (500).
func TestWriteStatus(t *testing.T) {
	ctx := context.Background()
	st := &putStore{Memory: storage.NewMemory(nil), before: func(string) error { return nil }}
	repo, err := icechunk.Create(ctx, st, nil)
	if err != nil {
		t.Fatal(err)
	}
	w, err := repo.WritableSession(ctx, "main")
	if err != nil {
		t.Fatal(err)
	}
	for name, spec := range map[string]zarr.ArraySpec{
		"a":      {Shape: []uint64{600}, ChunkShape: []uint64{600}, DataType: "uint8", Codecs: []zarr.CodecSpec{{Name: "bytes"}}}, // too large to be inline
		"halved": {Shape: []uint64{2}, ChunkShape: []uint64{2}, DataType: "int8", Filters: []zarr.CodecSpec{zarr.ScaleOffset(0, 2)}},
	} {
		if _, err := icezarr.CreateArray(ctx, w, name, spec, nil); err != nil {
			t.Fatal(err)
		}
	}
	if _, err := w.Commit(ctx, "arrays", nil); err != nil {
		t.Fatal(err)
	}
	s := &Service{Repo: repo, WriteToken: "secret"}
	full := `{"shape":[600],"data":[` + strings.Repeat("7,", 599) + `7]}`
	failing := func(prefix string, err error) func(string) error {
		return func(key string) error {
			if strings.HasPrefix(key, prefix) {
				return err
			}
			return nil
		}
	}
	down := errors.New("connection reset by peer")
	var came atomic.Bool
	overtaken := func(key string) error { // another commit of the same chunk comes first
		if strings.HasPrefix(key, "manifests/") && !came.Swap(true) {
			if r := do(t, s, "PUT", "/array/a", "secret", full); r.Status != 201 {
				t.Errorf("the other commit: %d %s", r.Status, r.Body)
			}
		}
		return nil
	}
	for _, c := range []struct {
		name, array, body string
		before            func(key string) error
		want              int
	}{
		{"throttled chunk", "a", full, failing("chunks/", storage.ErrThrottled), 503},
		{"throttled manifest", "a", full, failing("manifests/", storage.ErrThrottled), 503},
		{"failed chunk", "a", full, failing("chunks/", down), 500},
		{"failed manifest", "a", full, failing("manifests/", down), 500},
		{"conflict", "a", full, overtaken, 409},
		{"no elements", "a", `{"shape":[0],"data":[]}`, nil, 400},
		{"value that a codec refuses", "halved", `{"shape":[2],"data":[100,1]}`, nil, 400},
		{"region past the end", "a", `{"start":[599],"shape":[2],"data":[1,1]}`, nil, 400},
		{"start past the end", "a", `{"start":[18446744073709551615],"shape":[2],"data":[1,1]}`, nil, 400},
		{"wrong dimensions", "a", `{"shape":[1,1],"data":[1]}`, nil, 400},
		{"nothing wrong", "a", full, nil, 201},
	} {
		if st.before = c.before; c.before == nil {
			st.before = func(string) error { return nil }
		}
		if r := do(t, s, "PUT", "/array/"+c.array, "secret", c.body); r.Status != c.want {
			t.Errorf("%s: %d %s, want %d", c.name, r.Status, r.Body, c.want)
		}
	}
}

// PUT /array stores the integers it is sent, or refuses them and commits
// nothing. It kept the low bits of one that the array's type cannot hold (#114).
// zarr-python 3.4.1 raises OverflowError for these.
func TestPutIntegers(t *testing.T) {
	ctx := context.Background()
	repo, err := icechunk.Create(ctx, storage.NewMemory(nil), nil)
	if err != nil {
		t.Fatal(err)
	}
	s := &Service{Repo: repo, WriteToken: "secret"}
	for _, c := range []struct{ dataType, limits, below, above string }{
		{"int8", "-128,127", "-129", "128"},
		{"int16", "-32768,32767", "-32769", "32768"},
		{"int32", "-2147483648,2147483647", "-2147483649", "2147483648"},
		{"int64", "-9223372036854775808,9223372036854775807", "-9223372036854775809", "9223372036854775808"},
		{"uint8", "0,255", "-1", "256"},
		{"uint16", "0,65535", "-1", "65536"},
		{"uint32", "0,4294967295", "-1", "4294967296"},
		{"uint64", "0,18446744073709551615", "-1", "18446744073709551616"},
	} {
		spec := `{"shape":[2],"chunk_shape":[2],"data_type":"` + c.dataType + `","fill_value":0}`
		if r := do(t, s, "POST", "/arrays/"+c.dataType, "secret", spec); r.Status != 201 {
			t.Fatalf("create %s: %d %s", c.dataType, r.Status, r.Body)
		}
		target := "/array/" + c.dataType
		if r := do(t, s, "PUT", target, "secret", `{"shape":[2],"data":[`+c.limits+`]}`); r.Status != 201 {
			t.Errorf("PUT of %s to %s: %d %s", c.limits, c.dataType, r.Status, r.Body)
		}
		tip, err := repo.LookupBranch(ctx, "main")
		if err != nil {
			t.Fatal(err)
		}
		for _, v := range []string{c.below, c.above, `"` + c.above + `"`, "1.5"} {
			r := do(t, s, "PUT", target, "secret", `{"shape":[2],"data":[1,`+v+`]}`)
			if r.Status != 400 || !strings.Contains(string(r.Body), strings.Trim(v, `"`)) {
				t.Errorf("PUT of %s to %s: %d %s", v, c.dataType, r.Status, r.Body)
			}
		}
		if now, err := repo.LookupBranch(ctx, "main"); err != nil || now != tip {
			t.Errorf("%s: a refused PUT moved main from %v to %v, %v", c.dataType, tip, now, err)
		}
		want := `{"shape":[2],"dtype":"` + c.dataType + `","data":[` + c.limits + `]}`
		if r := get(t, s, target, nil); string(r.Body) != want {
			t.Errorf("read back %s, want %s", r.Body, want)
		}
	}
}

// PUT /array takes times as GET /array answers them, NaT included, whose count
// is the smallest int64.
func TestPutNaT(t *testing.T) {
	ctx := context.Background()
	repo, err := icechunk.Create(ctx, storage.NewMemory(nil), nil)
	if err != nil {
		t.Fatal(err)
	}
	w, err := repo.WritableSession(ctx, "main")
	if err != nil {
		t.Fatal(err)
	}
	if _, err := icezarr.CreateArray(ctx, w, "t", zarr.ArraySpec{Shape: []uint64{2}, ChunkShape: []uint64{2}, Type: zarr.Datetime64("s", 1)}, nil); err != nil {
		t.Fatal(err)
	}
	if _, err := w.Commit(ctx, "t", nil); err != nil {
		t.Fatal(err)
	}
	s := &Service{Repo: repo, WriteToken: "secret"}
	const times = `"data":[-9223372036854775808,7]}`
	if r := do(t, s, "PUT", "/array/t", "secret", `{"shape":[2],`+times); r.Status != 201 {
		t.Fatalf("write: %d %s", r.Status, r.Body)
	}
	if r := get(t, s, "/array/t", nil); !strings.HasSuffix(string(r.Body), times) {
		t.Errorf("read back %s", r.Body)
	}
}

// notUTF8 are elements of a variable_length_bytes array, the first and the
// last not valid UTF-8, and notUTF8JSON is what GET /array answers for them.
var notUTF8 = []string{"\xff\xfe\x00A", "", "ok", "é", "\x80"}

const notUTF8JSON = `{"shape":[5],"dtype":"variable_length_bytes","data":["//4AQQ==","","b2s=","w6k=","gA=="]}`

// bytesService serves a repository with two variable_length_bytes arrays:
// the library has written notUTF8 to "from" and nothing to "to".
func bytesService(t *testing.T) (*Service, *storage.Memory) {
	t.Helper()
	ctx := context.Background()
	st := storage.NewMemory(nil)
	repo, err := icechunk.Create(ctx, st, nil)
	if err != nil {
		t.Fatal(err)
	}
	sess, err := repo.WritableSession(ctx, "main")
	if err != nil {
		t.Fatal(err)
	}
	spec := zarr.ArraySpec{Shape: []uint64{5}, ChunkShape: []uint64{2}, DataType: "variable_length_bytes"}
	if _, err := icezarr.CreateArray(ctx, sess, "to", spec, nil); err != nil {
		t.Fatal(err)
	}
	from, err := icezarr.CreateArray(ctx, sess, "from", spec, nil)
	if err != nil {
		t.Fatal(err)
	}
	nd, err := zarr.FromValues(spec.Shape, from.DataType(), notUTF8)
	if err != nil {
		t.Fatal(err)
	}
	if err := from.Write(ctx, []uint64{0}, nd); err != nil {
		t.Fatal(err)
	}
	if _, err := sess.Commit(ctx, "bytes", nil); err != nil {
		t.Fatal(err)
	}
	return &Service{Repo: repo, WriteToken: "secret"}, st
}

// repoState is the tip of main and the keys of every stored object.
func repoState(t *testing.T, s *Service, st *storage.Memory) (icechunk.SnapshotID, []string) {
	t.Helper()
	ctx := context.Background()
	id, err := s.Repo.LookupBranch(ctx, "main")
	if err != nil {
		t.Fatal(err)
	}
	keys, err := st.List(ctx, "")
	if err != nil {
		t.Fatal(err)
	}
	return id, keys
}

// storedBytes reads a variable_length_bytes array on main with the library.
func storedBytes(t *testing.T, s *Service, path string) []string {
	t.Helper()
	ctx := context.Background()
	sess, err := s.Repo.ReadonlySession(ctx, icechunk.AtBranch("main"))
	if err != nil {
		t.Fatal(err)
	}
	arr, err := icezarr.OpenArray(ctx, sess, path, nil)
	if err != nil {
		t.Fatal(err)
	}
	nd, err := arr.ReadAll(ctx)
	if err != nil {
		t.Fatal(err)
	}
	return nd.Strings
}

// PUT /array takes what GET /array answers for variable_length_bytes and
// stores the same bytes (#107).
func TestBytesRoundTrip(t *testing.T) {
	s, _ := bytesService(t)
	r := get(t, s, "/array/from", nil)
	if r.Status != 200 || string(r.Body) != notUTF8JSON {
		t.Fatalf("GET: %d %s, want %s", r.Status, r.Body, notUTF8JSON)
	}
	if r := do(t, s, "PUT", "/array/to", "secret", string(r.Body)); r.Status != 201 {
		t.Fatalf("PUT of that answer: %d %s", r.Status, r.Body)
	}
	if got := storedBytes(t, s, "to"); !slices.Equal(got, notUTF8) {
		t.Errorf("PUT stored %q, want %q", got, notUTF8)
	}
	if r := get(t, s, "/array/to", nil); string(r.Body) != notUTF8JSON {
		t.Errorf("GET after PUT: %s, want %s", r.Body, notUTF8JSON)
	}

	// An array without elements. A PUT to one has nothing to commit, so it
	// has to end as it does for any other type.
	status := map[string]int{}
	for _, dt := range []string{"int8", "variable_length_bytes"} {
		target := "/array/empty/" + dt
		if r := do(t, s, "POST", "/arrays/empty/"+dt, "secret", `{"shape":[0],"data_type":"`+dt+`"}`); r.Status != 201 {
			t.Fatalf("create %s: %d %s", dt, r.Status, r.Body)
		}
		r := get(t, s, target, nil)
		if want := `{"shape":[0],"dtype":"` + dt + `","data":[]}`; string(r.Body) != want {
			t.Errorf("GET without elements: %s, want %s", r.Body, want)
		}
		r = do(t, s, "PUT", target, "secret", string(r.Body))
		status[dt] = r.Status
		t.Logf("PUT to %s without elements: %d %s", dt, r.Status, r.Body)
	}
	if status["variable_length_bytes"] != status["int8"] {
		t.Errorf("PUT without elements: status %v, want the same", status)
	}
}

// PUT /array refuses what is not base64 for variable_length_bytes, and
// stores nothing then.
func TestBytesNotBase64(t *testing.T) {
	s, st := bytesService(t)
	id, keys := repoState(t, s, st)
	for _, elem := range []string{
		`"ok"`, `"é"`, `"some text"`,
		`"b2s"`,                  // no padding
		`"b2t="`,                 // padding bits that are not zero
		`"b2s=b2s="`,             // two values
		`"__4AQQ=="`,             // the URL alphabet
		`"b2s=\n"`, `"b2\r\ns="`, // line breaks, which Go's decoder skips
		`null`, `1`, `["b2s="]`,
	} {
		// The two elements before it are good, and fill another chunk.
		r := do(t, s, "PUT", "/array/from", "secret", `{"shape":[3],"data":["b2s=","b2s=",`+elem+`]}`)
		if r.Status != 400 || !strings.Contains(string(r.Body), "expected a base64 string") {
			t.Errorf("PUT of %s: %d %s, want 400 and a message that asks for base64", elem, r.Status, r.Body)
		}
	}
	if gotID, gotKeys := repoState(t, s, st); gotID != id || !slices.Equal(gotKeys, keys) {
		t.Errorf("refused writes left main at %s with the objects %q, want %s and %q", gotID, gotKeys, id, keys)
	}
	if got := storedBytes(t, s, "from"); !slices.Equal(got, notUTF8) {
		t.Errorf("refused writes changed the array to %q", got)
	}
}

// POST /arrays takes the fill_value of variable_length_bytes in base64, as
// zarr.json has it, and refuses anything else.
func TestBytesFillValue(t *testing.T) {
	s, st := bytesService(t)
	create := func(path, dataType, fill string) *Response {
		return do(t, s, "POST", "/arrays/"+path, "secret", `{"shape":[1],"data_type":"`+dataType+`","fill_value":`+fill+`}`)
	}
	for i, tc := range []struct{ dataType, fill, want, inZarrJSON string }{
		{"variable_length_bytes", `"//4AQQ=="`, "\xff\xfe\x00A", `"//4AQQ=="`},
		{"bytes", `"//4AQQ=="`, "\xff\xfe\x00A", `"//4AQQ=="`},                 // the type's name in the Zarr registry
		{"variable_length_bytes", `"Infinity"`, "\"w\xe2\x9e+r", `"Infinity"`}, // not a number here
		{"variable_length_bytes", `""`, "", `""`},
		{"variable_length_bytes", `null`, "", `""`},
	} {
		path := "fill/" + strconv.Itoa(i)
		if r := create(path, tc.dataType, tc.fill); r.Status != 201 {
			t.Errorf("fill_value %s for %s: %d %s", tc.fill, tc.dataType, r.Status, r.Body)
			continue
		}
		var doc struct {
			FillValue json.RawMessage `json:"fill_value"`
		}
		if err := json.Unmarshal(get(t, s, "/zarr/main/"+path+"/zarr.json", nil).Body, &doc); err != nil || string(doc.FillValue) != tc.inZarrJSON {
			t.Errorf("fill_value %s: zarr.json has %s, want %s (%v)", tc.fill, doc.FillValue, tc.inZarrJSON, err)
		}
		if got := storedBytes(t, s, path); !slices.Equal(got, []string{tc.want}) {
			t.Errorf("fill_value %s reads as %q, want %q", tc.fill, got, tc.want)
		}
	}
	id, keys := repoState(t, s, st)
	for i, fill := range []string{`"a"`, `"é"`, `"NaN"`, `"b2s=\n"`, `7`, `[1,2]`} {
		r := create("refused/"+strconv.Itoa(i), "variable_length_bytes", fill)
		if r.Status != 400 || !strings.Contains(string(r.Body), "fill_value: expected a base64 string") {
			t.Errorf("fill_value %s: %d %s, want 400 and a message that asks for base64", fill, r.Status, r.Body)
		}
	}
	if gotID, gotKeys := repoState(t, s, st); gotID != id || !slices.Equal(gotKeys, keys) {
		t.Errorf("refused arrays left main at %s with the objects %q, want %s and %q", gotID, gotKeys, id, keys)
	}
}

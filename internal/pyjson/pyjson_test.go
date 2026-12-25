package pyjson

import (
	"fmt"
	"math"
	"math/rand/v2"
	"runtime"
	"strconv"
	"strings"
	"testing"

	zarr "github.com/solomonsealed/zarr-go"
)

// docs are zarr.json documents, and others, that Attributes must decode
// exactly as zarr.Attributes does.
var docs = []string{
	`{"zarr_format": 3, "node_type": "group", "attributes": {}}`,
	`{"zarr_format": 3, "node_type": "group"}`,
	`{"attributes": null}`,
	`{"attributes": {"units": "degC", "scale": 0.5, "n": 3, "flag": true, "none": null}}`,
	`{"attributes": {"big": 9223372036854775807, "bigger": 9223372036854775808, "huge": 18446744073709551616, "neg": -9223372036854775808, "below": -9223372036854775809}}`,
	`{"attributes": {"e": 1e3, "E": 2E-2, "f": 1.0, "zero": -0, "fzero": -0.0, "over": 1e400}}`,
	`{"attributes": {"n": NaN, "i": [Infinity, [-Infinity, NaN]], "o": {"x": -Infinity}}}`,
	`{"fill_value": NaN, "attributes": {"k": "v"}}`,
	`{"fill_value": NaN, "attributes": {"k": Infinity}}`,
	`{"attributes": {"s": "NaN", "t": ["Infinity", "-Infinity"], "q": "a \"NaN\" b", "b": "\\"}}`,
	`{"attributes": {"m": 1E+999999990, "n": NaN}}`,
	`{"attributes": {"m": "1E+999999990", "n": NaN}}`,
	`{"attributes": {"m": "E+999999990E+99999999000E+999999991", "n": [NaN, 1E+999999992, -Infinity, 2E+9999999900]}}`,
	`{"attributes": {"m": "E+99999999", "n": Infinity}, "E+999999990": "E+999999991"}`,
	`{"attributes": "E+999999990000"}`,
	// E+99999999 occurs ten times, so the mark of NaN is 1E+9999999900.
	// Without the zero that pads it, the string would hold it.
	`{"attributes": {"m": "` + strings.Repeat("1E+9999999901", 10) + `", "n": NaN}}`,
	`{"attributes": {"n": -NaN}}`,
	`{"attributes": {"n": NaN1}}`,
	`{"attributes": {"n": NaNx}}`,
	`{"attributes": {"n": Infinity.5}}`,
	`{"attributes": {"n": +Infinity}}`,
	`{"attributes": {"n": nan}}`,
	`{"attributes": "not an object"}`,
	`{"attributes": [1, 2]}`,
	`{"attributes": 3}`,
	`{"attributes": {"a": 1}} trailing`,
	`{"attributes": {"a": 1}`,
	`[1, 2, 3]`,
	`null`,
	`not json`,
	``,
	`{"attributes": {"é": "ü", "\u00e9": "\ud83d\ude00", "nested": {"deep": [[{"x": [1, 2.5, NaN]}]]}}}`,
	`{"attributes": {"a": 1, "a": 2}}`,
	`{"attributes": {"a": [], "b": {}, "c": [[]]}}`,
	`{"node_type": "array", "fill_value": "NaN", "attributes": {"_FillValue": NaN, "valid_range": [-Infinity, Infinity]}}`,
}

func same(t *testing.T, doc []byte) {
	t.Helper()
	got, gerr := Attributes(doc)
	want, werr := zarr.Attributes(doc)
	if (gerr == nil) != (werr == nil) {
		t.Fatalf("%s: error %v, zarr-go's %v", doc, gerr, werr)
	}
	if g, w := fmt.Sprintf("%#v", got), fmt.Sprintf("%#v", want); g != w {
		t.Fatalf("%s:\n got  %s\n want %s", doc, g, w)
	}
}

// TestAttributesLikeZarrGo: Attributes decodes as zarr.Attributes does.
func TestAttributesLikeZarrGo(t *testing.T) {
	for _, doc := range docs {
		same(t, []byte(doc))
	}
}

// TestMarksAreShort: the marks for bare NaN and Infinity tokens have an
// exponent the document does not hold, they overflow float64, and what
// follows E+99999999 in them has only as many digits as the number of its
// occurrences in the document.
func TestMarksAreShort(t *testing.T) {
	check := func(doc string) {
		t.Helper()
		_, m, _ := nonFinite([]byte(doc))
		for i, mark := range m {
			digits, ok := strings.CutPrefix(mark, strconv.Itoa(i+1)+"E+99999999")
			if !ok || len(digits) != len(strconv.Itoa(strings.Count(doc, "E+99999999"))) {
				t.Fatalf("%q: mark %q", doc, mark)
			}
			if strings.Contains(doc, mark[1:]) {
				t.Fatalf("%q holds the exponent of its mark %q", doc, mark)
			}
			if _, err := strconv.ParseFloat(mark, 64); err == nil {
				t.Fatalf("mark %q does not overflow float64", mark)
			}
		}
	}
	for _, doc := range docs {
		check(doc)
	}
	// The worst case: the n lowest numbers follow the n occurrences, which
	// leaves the last candidate.
	for _, n := range []int{1, 9, 10, 99, 100, 1000} {
		width := len(strconv.Itoa(n))
		var doc strings.Builder
		for i := range n {
			fmt.Fprintf(&doc, "E+99999999%0*d", width, i)
		}
		check(doc.String())
	}
	rng := rand.New(rand.NewPCG(3, 4))
	parts := []string{"E+99999999", "0", "00", "0000", "1", "2", "9", "E+", "NaN", ",", " "}
	for range 20_000 {
		var doc strings.Builder
		for range rng.IntN(12) {
			doc.WriteString(parts[rng.IntN(len(parts))])
		}
		check(doc.String())
	}
}

// TestAttributesOfALongRun reads documents with a long run of zeros after
// E+99999999, where the marks begin, in memory proportional to their size.
// Marks that grew with the run took 16,000 to 34,000 bytes for each byte of
// these documents.
func TestAttributesOfALongRun(t *testing.T) {
	const perByte = 256
	run := "E+99999999" + strings.Repeat("0", 16_000)
	for _, c := range []struct {
		name, attrs string
		nan         int // how many NaN the attribute a holds, or -1 if the document is refused
	}{
		{"one NaN", `{"b": "` + run + `", "a": [NaN]}`, 1},
		{"many NaN", `{"b": "` + run + `", "a": [NaN` + strings.Repeat(",NaN", 4_000) + `]}`, 4_001},
		{"no object", `"` + run + `"`, -1},
	} {
		doc := []byte(`{"zarr_format": 3, "node_type": "group", "attributes": ` + c.attrs + `}`)
		var before, after runtime.MemStats
		runtime.ReadMemStats(&before)
		attrs, err := Attributes(doc)
		runtime.ReadMemStats(&after)
		if got := after.TotalAlloc - before.TotalAlloc; got > perByte*uint64(len(doc)) {
			t.Errorf("%s: reading %d bytes allocated %d", c.name, len(doc), got)
		}
		if c.nan < 0 {
			if err == nil {
				t.Errorf("%s: read as %d attributes", c.name, len(attrs))
			}
			continue
		}
		if err != nil {
			t.Fatalf("%s: %v", c.name, err)
		}
		if attrs["b"] != run {
			t.Errorf("%s: the run is not read as it was written", c.name)
		}
		list, _ := attrs["a"].([]any)
		if len(list) != c.nan {
			t.Errorf("%s: %d elements, want %d", c.name, len(list), c.nan)
		}
		for i, e := range list {
			if f, ok := e.(float64); !ok || !math.IsNaN(f) {
				t.Fatalf("%s: element %d is %v, want NaN", c.name, i, e)
			}
		}
	}
}

func FuzzAttributes(f *testing.F) {
	for _, doc := range docs {
		f.Add([]byte(doc))
	}
	f.Fuzz(same)
}

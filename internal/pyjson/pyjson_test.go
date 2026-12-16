package pyjson

import (
	"fmt"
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

func FuzzAttributes(f *testing.F) {
	for _, doc := range docs {
		f.Add([]byte(doc))
	}
	f.Fuzz(same)
}

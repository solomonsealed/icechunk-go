// Package pyjson decodes the JSON documents Python's json module writes,
// as zarr-python stores zarr.json: bare NaN, Infinity and -Infinity are
// accepted, and integers are kept exact. It decodes attributes as zarr-go
// does (zarr.Attributes), so that the root package need not import it.
package pyjson

import (
	"bytes"
	"encoding/json"
	"fmt"
	"math"
	"slices"
	"strconv"
	"strings"
)

// Attributes returns the attributes of a zarr.json document (array or
// group): integers as int64, or uint64 above int64's range, or json.Number
// beyond 64 bits; other numbers as float64, NaN and the infinities
// included. A document without attributes has none.
func Attributes(doc []byte) (map[string]any, error) {
	var raw struct {
		Attributes json.RawMessage `json:"attributes"`
	}
	if err := json.Unmarshal(doc, &raw); err != nil {
		fixed, marks, ok := nonFinite(doc)
		if !ok || json.Unmarshal(fixed, &raw) != nil {
			return nil, fmt.Errorf("invalid zarr.json: %w", err)
		}
		raw.Attributes = marks.restore(raw.Attributes)
	}
	return decodeAttributes(raw.Attributes)
}

// decodeAttributes decodes the value of a zarr.json's "attributes".
func decodeAttributes(raw json.RawMessage) (map[string]any, error) {
	if len(raw) == 0 || string(raw) == "null" {
		return map[string]any{}, nil
	}
	decode := func(b []byte, attrs *map[string]any) error {
		dec := json.NewDecoder(bytes.NewReader(b))
		dec.UseNumber()
		return dec.Decode(attrs)
	}
	var attrs map[string]any
	var marks marks
	if err := decode(raw, &attrs); err != nil {
		fixed, m, ok := nonFinite(raw)
		if !ok || decode(fixed, &attrs) != nil {
			return nil, fmt.Errorf("invalid attributes: %w", err)
		}
		marks = m
	}
	if attrs == nil {
		return map[string]any{}, nil
	}
	return exactNumbers(attrs, marks).(map[string]any), nil
}

func exactNumbers(v any, marks marks) any {
	switch x := v.(type) {
	case map[string]any:
		for k, e := range x {
			x[k] = exactNumbers(e, marks)
		}
	case []any:
		for i, e := range x {
			x[i] = exactNumbers(e, marks)
		}
	case json.Number:
		if f, ok := marks.float(x); ok {
			return f
		}
		s := x.String()
		if !strings.ContainsAny(s, ".eE") {
			if i, err := strconv.ParseInt(s, 10, 64); err == nil {
				return i
			}
			if u, err := strconv.ParseUint(s, 10, 64); err == nil {
				return u
			}
			return x
		}
		f, _ := x.Float64()
		return f
	}
	return v
}

// Python's json writes non-finite floats as bare NaN, Infinity and
// -Infinity, which encoding/json refuses. To decode a document holding
// them, nonFinite replaces them by numbers that occur nowhere in the
// document, so that no value it holds (string or number) can be taken for
// one: marks turns them back into float64 values, or into the original
// tokens.
type marks [3]string

var tokens = [3]string{"NaN", "Infinity", "-Infinity"}

var floats = [3]float64{math.NaN(), math.Inf(1), math.Inf(-1)}

// nonFinite returns raw with its bare NaN, Infinity and -Infinity tokens
// replaced by marks, or false if it has none.
func nonFinite(raw []byte) ([]byte, marks, bool) {
	// The marks share an exponent that raw does not contain, and overflow
	// float64, so that decoding one into a float64 fails: E+99999999 and
	// the first number that does not follow it anywhere in raw. If it
	// occurs n times, one of the n+1 numbers up to n is free, so the marks
	// stay short whatever raw holds.
	exp := "E+99999999"
	n := bytes.Count(raw, []byte(exp))
	width := len(strconv.Itoa(n))
	used := make([]bool, n+1)
	for rest := raw; ; {
		_, after, ok := bytes.Cut(rest, []byte(exp))
		if !ok {
			break
		}
		if len(after) >= width {
			if d, err := strconv.ParseUint(string(after[:width]), 10, 64); err == nil && d <= uint64(n) {
				used[d] = true
			}
		}
		rest = after
	}
	exp += fmt.Sprintf("%0*d", width, slices.Index(used, false))
	m := marks{"1" + exp, "2" + exp, "3" + exp}
	// A token touching a letter, digit, sign or point, as in -NaN or
	// NaN1, is not one: it is left for the decoder to refuse.
	word := func(i int) bool {
		if i < 0 || i >= len(raw) {
			return false
		}
		c := raw[i]
		return c >= '0' && c <= '9' || c >= 'A' && c <= 'Z' || c >= 'a' && c <= 'z' || c == '+' || c == '-' || c == '.'
	}
	var out bytes.Buffer
	found := false
	inString := false
	for i := 0; i < len(raw); i++ {
		c := raw[i]
		if inString {
			out.WriteByte(c)
			if c == '\\' && i+1 < len(raw) {
				i++
				out.WriteByte(raw[i])
			} else if c == '"' {
				inString = false
			}
			continue
		}
		if c == '"' {
			inString = true
		}
		k := -1
		for j, tok := range tokens {
			if bytes.HasPrefix(raw[i:], []byte(tok)) && !word(i-1) && !word(i+len(tok)) {
				k = j
			}
		}
		if k < 0 {
			out.WriteByte(c)
			continue
		}
		out.WriteString(m[k])
		i += len(tokens[k]) - 1
		found = true
	}
	return out.Bytes(), m, found
}

// float returns the value n stands for, if it is one of the marks.
func (m marks) float(n json.Number) (float64, bool) {
	for i, mark := range m {
		if string(n) == mark {
			return floats[i], true
		}
	}
	return 0, false
}

// restore puts the original tokens back into raw.
func (m marks) restore(raw json.RawMessage) json.RawMessage {
	for i, mark := range m {
		raw = bytes.ReplaceAll(raw, []byte(mark), []byte(tokens[i]))
	}
	return raw
}

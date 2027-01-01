package serve

import (
	"bytes"
	"cmp"
	"context"
	"crypto/subtle"
	"encoding/base64"
	"encoding/json"
	"errors"
	"fmt"
	"iter"
	"math"
	"strconv"
	"strings"
	"unicode/utf8"

	icechunk "github.com/solomonsealed/icechunk-go"
	"github.com/solomonsealed/icechunk-go/icezarr"
	zarr "github.com/solomonsealed/zarr-go"
)

// Write endpoints, enabled when Service.WriteToken is set and authorized
// with "Authorization: Bearer <token>". Each request is one commit (rebased
// onto concurrent commits when they do not conflict):
//
//	POST /arrays/<path>?branch=main&message=...   body: array spec (JSON)
//	PUT  /array/<path>?branch=main&message=...    body: {"start": [...], "shape": [...], "data": [...]}
//
// The array spec has the fields shape, chunk_shape, shard_shape,
// data_type, fill_value, codecs, dimension_names and attributes. Data is a
// flat list in C order: numbers ("NaN", "Infinity" or null for special
// floats), booleans, strings, base64 strings for variable_length_bytes, or
// [re, im] pairs for complex types. The fill_value of variable_length_bytes
// is base64 too, as in zarr.json.

func (s *Service) authorized(r *Request) error {
	if s.WriteToken == "" {
		return &httpError{405, "writes are disabled"}
	}
	got := strings.TrimPrefix(r.Header["authorization"], "Bearer ")
	if subtle.ConstantTimeCompare([]byte(got), []byte(s.WriteToken)) != 1 {
		return &httpError{401, "missing or invalid bearer token"}
	}
	return nil
}

// body returns the body of a request, which it reads if need be.
func (r *Request) body(ctx context.Context) ([]byte, error) {
	if r.ReadBody == nil {
		return r.Body, nil
	}
	b, err := r.ReadBody(ctx)
	if errors.Is(err, ErrBodyTooLarge) {
		return nil, &httpError{413, err.Error()}
	}
	if err != nil {
		return nil, badRequest("reading the request body: %v", err)
	}
	return b, nil
}

func decodeJSON(body []byte, v any) error {
	if !utf8.Valid(body) {
		return badRequest("invalid JSON body: not valid UTF-8") // Decode would change it
	}
	dec := json.NewDecoder(bytes.NewReader(body))
	dec.UseNumber()
	if err := dec.Decode(v); err != nil {
		return badRequest("invalid JSON body: %v", err)
	}
	return nil
}

type arraySpecJSON struct {
	Shape          []uint64         `json:"shape"`
	ChunkShape     []uint64         `json:"chunk_shape"`
	ShardShape     []uint64         `json:"shard_shape"`
	DataType       string           `json:"data_type"`
	FillValue      any              `json:"fill_value"`
	Codecs         []zarr.CodecSpec `json:"codecs"`
	DimensionNames []string         `json:"dimension_names"` // null names decode as ""
	Attributes     map[string]any   `json:"attributes"`
}

func scalarFromJSON(v any) any {
	switch x := v.(type) {
	case json.Number:
		if i, err := x.Int64(); err == nil {
			return i
		}
		if u, err := strconv.ParseUint(x.String(), 10, 64); err == nil {
			return u
		}
		f, _ := x.Float64()
		return f
	case string:
		switch x {
		case "NaN":
			return math.NaN()
		case "Infinity":
			return math.Inf(1)
		case "-Infinity":
			return math.Inf(-1)
		}
	case []any:
		if len(x) == 2 {
			re, ok1 := toF64(scalarFromJSON(x[0]))
			im, ok2 := toF64(scalarFromJSON(x[1]))
			if ok1 && ok2 {
				return complex(re, im)
			}
		}
	}
	return v
}

// fillFromJSON converts the fill_value of an array spec to one for
// zarr.ArraySpec, which takes a string for variable_length_bytes as the
// bytes themselves and not as their base64.
func fillFromJSON(dataType string, v any) (any, error) {
	dt, err := zarr.ParseDataType(dataType) // CreateArray reports the error
	if err != nil || dt.Kind != zarr.KindBytes || v == nil {
		return scalarFromJSON(v), nil
	}
	b, ok := bytesFromJSON(v)
	if !ok {
		return nil, fmt.Errorf("fill_value: expected a base64 string, got %v", v)
	}
	return b, nil
}

func toF64(v any) (float64, bool) {
	switch x := v.(type) {
	case float64:
		return x, true
	case int64:
		return float64(x), true
	case uint64:
		return float64(x), true
	case nil:
		return math.NaN(), true
	}
	return 0, false
}

func (s *Service) write(ctx context.Context, r *Request) (*Response, error) {
	if err := s.authorized(r); err != nil {
		return nil, err
	}
	// Before the session starts, so that what others commit while a slow body
	// arrives is no conflict.
	reqBody, err := r.body(ctx)
	if err != nil {
		return nil, err
	}
	q := r.URL.Query()
	branch := cmp.Or(q.Get("branch"), s.DefaultRef, "main")
	path := r.URL.Path
	if !utf8.ValidString(q.Get("message")) {
		return nil, badRequest("message is not valid UTF-8") // before chunks are stored
	}
	var message string
	session, err := s.Repo.WritableSession(ctx, branch)
	if err != nil {
		return nil, err
	}
	switch {
	case r.Method == "POST" && strings.HasPrefix(path, "/arrays/"):
		var spec arraySpecJSON
		if err := decodeJSON(reqBody, &spec); err != nil {
			return nil, err
		}
		fill, err := fillFromJSON(spec.DataType, spec.FillValue)
		if err != nil {
			return nil, badRequest("%v", err)
		}
		as := zarr.ArraySpec{
			Shape: spec.Shape, ChunkShape: spec.ChunkShape, ShardShape: spec.ShardShape, DataType: spec.DataType,
			FillValue: fill, Codecs: spec.Codecs, DimensionNames: spec.DimensionNames, Attributes: spec.Attributes,
		}
		target := strings.TrimPrefix(path, "/arrays/")
		if _, err := icezarr.CreateArray(ctx, session, target, as, nil); err != nil {
			return nil, badRequest("%v", err)
		}
		message = "create array /" + strings.Trim(target, "/")
	case r.Method == "PUT" && strings.HasPrefix(path, "/array/"):
		var body struct {
			Start []uint64        `json:"start"`
			Shape []uint64        `json:"shape"`
			Data  json.RawMessage `json:"data"` // see decodeValue
		}
		if err := decodeJSON(reqBody, &body); err != nil {
			return nil, err
		}
		target := strings.TrimPrefix(path, "/array/")
		arr, err := icezarr.OpenArray(ctx, session, target, nil)
		if err != nil {
			return nil, err
		}
		if body.Start == nil {
			body.Start = make([]uint64, len(arr.Shape()))
		}
		nd, err := ndFromJSON(arr.DataType(), body.Shape, body.Data)
		if err != nil {
			return nil, badRequest("%v", err)
		}
		body.Data = nil // the commit does not need it
		if err := checkRegion(arr.Shape(), body.Start, body.Shape); err != nil {
			return nil, badRequest("%v", err)
		}
		if err := arr.Write(ctx, body.Start, nd); err != nil {
			// A codec of the array can refuse a value. Otherwise the request is
			// good, and the storage failed or a stored chunk is bad.
			if strings.HasPrefix(err.Error(), "zarr: encoding chunk ") {
				return nil, badRequest("%v", err)
			}
			return nil, err
		}
		message = fmt.Sprintf("write /%s at %v", strings.Trim(target, "/"), body.Start)
	default:
		return nil, &httpError{405, "method not allowed"}
	}
	// An older version may have stored a path that is not UTF-8.
	message = strings.ToValidUTF8(message, "\ufffd")
	id, err := session.Commit(ctx, cmp.Or(q.Get("message"), message), &icechunk.CommitOptions{Rebase: true})
	if err != nil {
		return nil, err
	}
	resp, err := jsonResponse(map[string]string{"snapshot": id.String(), "branch": branch})
	if resp != nil {
		resp.Status = 201
	}
	return resp, err
}

// checkRegion refuses a region that does not lie within an array.
func checkRegion(array, start, count []uint64) error {
	if len(start) != len(array) || len(count) != len(array) {
		return fmt.Errorf("start %v and shape %v need %d dimensions, as the array has", start, count, len(array))
	}
	for d, n := range array {
		if start[d] > n || count[d] > n-start[d] {
			return fmt.Errorf("%d elements from %d along dimension %d, which has %d", count[d], start[d], d, n)
		}
	}
	return nil
}

// ndFromJSON converts a flat JSON list into an NDArray of data type dt.
func ndFromJSON(dt zarr.DataType, shape []uint64, data json.RawMessage) (*zarr.NDArray, error) {
	num := func(v any) (json.Number, error) {
		switch x := v.(type) {
		case json.Number:
			return x, nil
		case string:
			return json.Number(x), nil
		}
		return "", fmt.Errorf("expected a number, got %v", v)
	}
	var nd *zarr.NDArray
	var err error
	switch {
	case dt.Kind == zarr.KindString:
		nd, err = fromEach(shape, dt, data, "a string", func(v any) (string, bool) { s, ok := v.(string); return s, ok })
	case dt.Kind == zarr.KindBytes:
		nd, err = fromEach(shape, dt, data, "a base64 string", bytesFromJSON)
	case dt.Kind == zarr.KindBool:
		nd, err = fromEach(shape, dt, data, "a boolean", func(v any) (bool, bool) { b, ok := v.(bool); return b, ok })
	// Floats and complex numbers are written as float32 or float64 parts.
	case dt.Kind == zarr.KindFloat && (dt.Size == 4 || dt.Size == 8):
		nd, err = fromEach(shape, dt, data, "a number", func(v any) (float64, bool) { return toF64(scalarFromJSON(v)) })
	case dt.Kind == zarr.KindComplex && (dt.Size == 8 || dt.Size == 16):
		nd, err = fromEach(shape, dt, data, "[re, im]", func(v any) (complex128, bool) { c, ok := scalarFromJSON(v).(complex128); return c, ok })
	case dt.Kind == zarr.KindInt, dt.Kind == zarr.KindDatetime, dt.Kind == zarr.KindTimedelta:
		var vals []int64
		vals, err = valuesOf(shape, data, func(v any) (int64, error) {
			x, err := num(v)
			if err != nil {
				return 0, err
			}
			i, err := x.Int64()
			if err != nil {
				return 0, fmt.Errorf("invalid integer %v", v)
			}
			return i, nil
		})
		if err != nil {
			return nil, err
		}
		if dt.Kind == zarr.KindInt {
			nd, err = zarr.FromValues(shape, dt, vals) // checks the range
		} else {
			nd, err = zarr.FromSlice(shape, vals)
		}
	case dt.Kind == zarr.KindUint:
		var vals []uint64
		vals, err = valuesOf(shape, data, func(v any) (uint64, error) {
			x, err := num(v)
			if err != nil {
				return 0, err
			}
			u, err := strconv.ParseUint(x.String(), 10, 64)
			if err != nil {
				return 0, fmt.Errorf("invalid unsigned integer %v", v)
			}
			return u, nil
		})
		if err != nil {
			return nil, err
		}
		nd, err = zarr.FromValues(shape, dt, vals)
	default:
		return nil, fmt.Errorf("writing %s from JSON is not supported", dt.Name)
	}
	if err != nil {
		return nil, err
	}
	nd.DataType = dt // e.g. datetime64 stored as int64
	return nd, nil
}

var strictBase64 = base64.StdEncoding.Strict()

// bytesFromJSON decodes base64 as GET /array writes it, and nothing else,
// so that text sent in its place fails wherever the two can be told apart.
// The decoder would skip line breaks.
func bytesFromJSON(v any) ([]byte, bool) {
	s, ok := v.(string)
	if !ok || strings.ContainsAny(s, "\r\n") {
		return nil, false
	}
	b, err := strictBase64.DecodeString(s)
	return b, err == nil
}

// fromEach builds an NDArray of type dt from a flat JSON list, converting each
// value with conv, which reports whether the value is what the type needs.
func fromEach[T any](shape []uint64, dt zarr.DataType, data json.RawMessage, what string, conv func(any) (T, bool)) (*zarr.NDArray, error) {
	vals, err := valuesOf(shape, data, func(v any) (T, error) {
		x, ok := conv(v)
		if !ok {
			return x, fmt.Errorf("expected %s, got %v", what, v)
		}
		return x, nil
	})
	if err != nil {
		return nil, err
	}
	return zarr.FromValues(shape, dt, vals)
}

// valuesOf converts the values of a flat JSON list, which has to have as many
// as shape has elements. It decodes one after another.
func valuesOf[T any](shape []uint64, data json.RawMessage, conv func(any) (T, error)) ([]T, error) {
	want := uint64(1)
	for _, d := range shape {
		want *= d
	}
	if len(data) == 0 || data[0] == 'n' { // missing or null
		data = json.RawMessage("[]")
	}
	if data[0] != '[' {
		return nil, errors.New("data is not a list")
	}
	vals := make([]T, 0, min(want, uint64(len(data))/2)) // a value and its comma or bracket take two bytes or more
	n := uint64(0)
	var refused error
	for text := range listValues(data) {
		if n++; n > want || refused != nil {
			continue // it only counts them
		}
		x, err := conv(decodeValue(text))
		vals, refused = append(vals, x), err
	}
	if n != want {
		return nil, fmt.Errorf("%d values for shape %v", n, shape)
	}
	return vals, refused
}

// listValues yields the text of each value of a valid JSON list.
func listValues(list []byte) iter.Seq[[]byte] {
	return func(yield func([]byte) bool) {
		start, depth, quoted := 1, 0, false
		for i := 1; i < len(list); i++ {
			switch c := list[i]; {
			case c == '\\': // only in a string
				i++
			case c == '"':
				quoted = !quoted
			case quoted:
			case depth == 0 && (c == ',' || c == ']'):
				if v := bytes.TrimSpace(list[start:i]); len(v) > 0 && !yield(v) {
					return
				}
				start = i + 1
			case c == '[' || c == '{':
				depth++
			case c == ']' || c == '}':
				depth--
			}
		}
	}
}

// decodeValue decodes a valid JSON value as decodeJSON does. A json.Decoder for
// one value after another takes twice as long as for all at once, and all at
// once take up to 35 times the memory of the text.
func decodeValue(text []byte) any {
	switch c := text[0]; {
	case c == 'n':
		return nil
	case c == 't' || c == 'f':
		return c == 't'
	case c == '"':
		var s string
		json.Unmarshal(text, &s) // valid, so it cannot fail
		return s
	case c == '[' && !bytes.ContainsAny(text[1:], "[{"): // such as the parts of a complex number
		list := []any{}
		for part := range listValues(text) {
			list = append(list, decodeValue(part))
		}
		return list
	case c == '[' || c == '{':
		var v any
		decodeJSON(text, &v)
		return v
	}
	return json.Number(text)
}

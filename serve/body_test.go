package serve

import (
	"context"
	"errors"
	"fmt"
	"net/url"
	"testing"

	icechunk "github.com/solomonsealed/icechunk-go"
	"github.com/solomonsealed/icechunk-go/storage"
)

// The service reads the body of a write that has the token, and of no other
// request.
func TestReadBody(t *testing.T) {
	ctx := context.Background()
	repo, err := icechunk.Create(ctx, storage.NewMemory(nil), nil)
	if err != nil {
		t.Fatal(err)
	}
	s := &Service{Repo: repo, WriteToken: "secret"}
	if r := do(t, s, "POST", "/arrays/a", "secret", `{"shape":[2],"data_type":"int8"}`); r.Status != 201 {
		t.Fatalf("create: %d %s", r.Status, r.Body)
	}
	request := func(s *Service, method, token string, body func() (string, error)) *Response {
		return s.Handle(ctx, &Request{
			Method: method, URL: &url.URL{Path: "/array/a"}, Header: map[string]string{"authorization": "Bearer " + token},
			ReadBody: func(context.Context) ([]byte, error) { b, err := body(); return []byte(b), err },
		})
	}
	for _, c := range []struct {
		name          string
		s             *Service
		method, token string
		err           error // of ReadBody
		want          int
		read          bool
	}{
		{"writes disabled", &Service{Repo: repo}, "PUT", "secret", nil, 405, false},
		{"no token", s, "PUT", "", nil, 401, false},
		{"wrong token", s, "PUT", "Secret", nil, 401, false},
		{"not a write", s, "GET", "secret", nil, 200, false},
		{"too large", s, "PUT", "secret", fmt.Errorf("%w: more than 1 MiB", ErrBodyTooLarge), 413, true},
		{"broken off", s, "PUT", "secret", errors.New("unexpected EOF"), 400, true},
	} {
		read := false
		r := request(c.s, c.method, c.token, func() (string, error) { read = true; return "", c.err })
		if r.Status != c.want || read != c.read {
			t.Errorf("%s: %d %s, body read: %v, want %d and %v", c.name, r.Status, r.Body, read, c.want, c.read)
		}
	}

	// A commit while the body arrives is no conflict, though of the same chunk.
	r := request(s, "PUT", "secret", func() (string, error) {
		if r := do(t, s, "PUT", "/array/a", "secret", `{"shape":[2],"data":[1,2]}`); r.Status != 201 {
			t.Errorf("the other write: %d %s", r.Status, r.Body)
		}
		return `{"shape":[2],"data":[3,4]}`, nil
	})
	if r.Status != 201 {
		t.Errorf("write: %d %s", r.Status, r.Body)
	}
	if r := get(t, s, "/array/a", nil); string(r.Body) != `{"shape":[2],"dtype":"int8","data":[3,4]}` {
		t.Errorf("the array is %s", r.Body)
	}
}

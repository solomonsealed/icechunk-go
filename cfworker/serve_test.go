//go:build js && wasm

package cfworker

import (
	"context"
	"syscall/js"
	"testing"

	icechunk "github.com/solomonsealed/icechunk-go"
	"github.com/solomonsealed/icechunk-go/serve"
	"github.com/solomonsealed/icechunk-go/storage"
)

// A serve.Service that gets Request.Body as its ReadBody leaves the body of
// a write without the token to the runtime: an isolate cannot hold any that
// anyone sends.
func TestServiceReadsBodyAfterToken(t *testing.T) {
	ctx := context.Background()
	repo, err := icechunk.Create(ctx, storage.NewMemory(nil), nil)
	if err != nil {
		t.Fatal(err)
	}
	s := &serve.Service{Repo: repo, WriteToken: "secret"}
	for _, c := range []struct {
		token string
		want  int
		read  bool
	}{{"wrong", 401, false}, {"secret", 201, true}} {
		jsReq := js.Global().Get("Request").New("https://worker.example/arrays/a", map[string]any{
			"method":  "POST",
			"headers": map[string]any{"Authorization": "Bearer " + c.token},
			"body":    `{"shape":[1],"data_type":"int8"}`,
		})
		r, err := convertRequest(jsReq, js.Null(), js.Null())
		if err != nil {
			t.Fatal(err)
		}
		resp := s.Handle(ctx, &serve.Request{Method: r.Method, URL: r.URL, Header: r.Header, ReadBody: r.Body})
		if read := jsReq.Get("bodyUsed").Bool(); resp.Status != c.want || read != c.read {
			t.Errorf("token %q: %d %s, body read: %v, want %d and %v", c.token, resp.Status, resp.Body, read, c.want, c.read)
		}
	}
}

// Package nethttp serves a serve.Service with net/http. It lives apart from
// package serve so that Cloudflare Worker builds, which use serve without
// net/http, do not link it.
package nethttp

import (
	"context"
	"fmt"
	"io"
	"net/http"
	"strconv"

	"github.com/solomonsealed/icechunk-go/serve"
)

// maxBody bounds the body of a write.
const maxBody = 64 << 20

// Handler adapts s to net/http. A write without the token is answered before
// its body is read, and one whose body has more than 64 MiB with 413.
func Handler(s *serve.Service) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		unread := r.Method == http.MethodPost || r.Method == http.MethodPut
		resp := s.Handle(r.Context(), &serve.Request{
			Method: r.Method,
			URL:    r.URL,
			Header: map[string]string{"range": r.Header.Get("Range"), "authorization": r.Header.Get("Authorization")},
			ReadBody: func(context.Context) ([]byte, error) {
				body, err := io.ReadAll(io.LimitReader(r.Body, maxBody+1))
				if len(body) > maxBody {
					err = fmt.Errorf("%w: more than %d MiB", serve.ErrBodyTooLarge, maxBody>>20)
				}
				unread = err != nil
				return body, err
			},
		})
		for k, v := range resp.Header {
			w.Header().Set(k, v)
		}
		if unread && r.ProtoMajor == 1 && r.Header.Get("Expect") == "" {
			// Many clients send all of a body before they read the answer, and
			// would lose it if net/http closed the connection on a large one.
			// So answer at once, and then drop the body as it comes. HTTP/2
			// stops the client, and one that waits for 100 (Continue) sends none.
			rc := http.NewResponseController(w)
			rc.EnableFullDuplex() // without it the answer waits for a small body
			w.Header().Set("Content-Length", strconv.Itoa(len(resp.Body)))
			defer func() {
				rc.Flush()
				io.CopyN(io.Discard, r.Body, maxBody)
			}()
		}
		w.WriteHeader(resp.Status)
		if r.Method != http.MethodHead {
			w.Write(resp.Body)
		}
	})
}

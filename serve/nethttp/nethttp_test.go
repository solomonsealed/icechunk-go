package nethttp_test

import (
	"bufio"
	"bytes"
	"context"
	"fmt"
	"io"
	"net"
	"net/http"
	"net/http/httptest"
	"runtime"
	"slices"
	"strings"
	"testing"
	"time"

	icechunk "github.com/solomonsealed/icechunk-go"
	"github.com/solomonsealed/icechunk-go/serve"
	"github.com/solomonsealed/icechunk-go/serve/nethttp"
	"github.com/solomonsealed/icechunk-go/storage"
)

// handler serves a new repository that takes writes with token, or none.
func handler(t *testing.T, token string) http.Handler {
	t.Helper()
	repo, err := icechunk.Create(context.Background(), storage.NewMemory(nil), nil)
	if err != nil {
		t.Fatal(err)
	}
	return nethttp.Handler(&serve.Service{Repo: repo, WriteToken: token})
}

// A write without the token is answered before its body has come, and the
// body is not held. Clients that send all of it before they read get the
// answer too, and the connection serves their next request.
func TestRefusedWrite(t *testing.T) {
	body := bytes.Repeat([]byte("x"), 8<<20)
	chunk := slices.Concat([]byte("400000\r\n"), body[:4<<20], []byte("\r\n"))
	for _, s := range []struct{ token, answer string }{
		{"", `405 {"error":"writes are disabled"}`},
		{"secret", `401 {"error":"missing or invalid bearer token"}`},
	} {
		srv := httptest.NewServer(handler(t, s.token))
		defer srv.Close()
		for _, c := range []struct {
			name, header  string
			before, after []byte // what the client sends before and after it reads the answer
			last          bool   // the server closes the connection
		}{
			{"small body", "Content-Length: 100", body[:100], nil, false},
			{"large body", "Content-Length: 8388608", body, nil, false},
			{"large body of unknown length", "Transfer-Encoding: chunked", slices.Concat(chunk, chunk, []byte("0\r\n\r\n")), nil, false},
			{"last request of a connection", "Connection: close\r\nContent-Length: 8388608", body, nil, true},
			{"body sent after the answer", "Content-Length: 100", nil, body[:100], false},
			{"body never sent", "Expect: 100-continue\r\nContent-Length: 8388608", nil, nil, true},
		} {
			t.Run(s.answer[:3]+" "+c.name, func(t *testing.T) {
				conn, err := net.Dial("tcp", srv.Listener.Addr().String())
				if err != nil {
					t.Fatal(err)
				}
				defer conn.Close()
				conn.SetDeadline(time.Now().Add(20 * time.Second))
				from := bufio.NewReader(conn)
				var a, b runtime.MemStats
				runtime.ReadMemStats(&a)
				fmt.Fprintf(conn, "PUT /array/x HTTP/1.1\r\nHost: x\r\nAuthorization: Bearer wrong\r\n%s\r\n\r\n", c.header)
				if _, err := conn.Write(c.before); err != nil {
					t.Fatalf("the client cannot send its body: %v", err)
				}
				if got, err := readAnswer(from); got != s.answer || err != nil {
					t.Fatalf("answer %q, %v, want %q", got, err, s.answer)
				}
				runtime.ReadMemStats(&b)
				if n := (b.TotalAlloc - a.TotalAlloc) >> 20; n > 4 {
					t.Errorf("%d MiB allocated for a body that nobody wants", n)
				}
				conn.Write(c.after)
				if c.last {
					if _, err := from.ReadByte(); err != io.EOF {
						t.Errorf("after the answer: %v, want EOF", err)
					}
					return
				}
				io.WriteString(conn, "GET / HTTP/1.1\r\nHost: x\r\n\r\n")
				if got, err := readAnswer(from); !strings.HasPrefix(got, "200 ") || err != nil {
					t.Errorf("next request on the connection: %q, %v", got, err)
				}
			})
		}
	}
}

// readAnswer reads an answer as "status body".
func readAnswer(r *bufio.Reader) (string, error) {
	resp, err := http.ReadResponse(r, nil)
	if err != nil {
		return "", err
	}
	body, err := io.ReadAll(resp.Body)
	return fmt.Sprintf("%d %s", resp.StatusCode, body), err
}

// The same over HTTP/2, for a client that has yet to send its body.
func TestRefusedWriteHTTP2(t *testing.T) {
	srv := httptest.NewUnstartedServer(handler(t, "secret"))
	srv.EnableHTTP2 = true
	srv.StartTLS()
	defer srv.Close()
	ctx, cancel := context.WithTimeout(context.Background(), 20*time.Second)
	defer cancel()
	body, _ := io.Pipe()
	req, err := http.NewRequestWithContext(ctx, "PUT", srv.URL+"/array/x", body)
	if err != nil {
		t.Fatal(err)
	}
	resp, err := srv.Client().Do(req)
	if err != nil {
		t.Fatal(err)
	}
	defer resp.Body.Close()
	msg, err := io.ReadAll(resp.Body)
	if resp.StatusCode != 401 || resp.ProtoMajor != 2 || err != nil {
		t.Errorf("%s %d %s, %v, want 401 over HTTP/2", resp.Proto, resp.StatusCode, msg, err)
	}
}

// A body of 64 MiB is read whole, and a larger one is refused, not cut.
func TestBodyLimit(t *testing.T) {
	srv := httptest.NewServer(handler(t, "secret"))
	defer srv.Close()
	for size, want := range map[int]string{
		64 << 20:   `201 {"branch":"main",`,
		64<<20 + 1: `413 {"error":"the request body is too large: more than 64 MiB"}`,
	} {
		body := make([]byte, size)
		copy(body, `{"shape":[4],"data_type":"int8"}`)
		req, err := http.NewRequest("POST", fmt.Sprintf("%s/arrays/%d", srv.URL, size), bytes.NewReader(body))
		if err != nil {
			t.Fatal(err)
		}
		req.Header.Set("Authorization", "Bearer secret")
		resp, err := http.DefaultClient.Do(req)
		if err != nil {
			t.Fatalf("%d bytes: %v", size, err)
		}
		msg, err := io.ReadAll(resp.Body)
		resp.Body.Close()
		if got := fmt.Sprintf("%d %s", resp.StatusCode, msg); !strings.HasPrefix(got, want) || err != nil {
			t.Errorf("%d bytes: %s, %v, want %s", size, got, err, want)
		}
	}
}

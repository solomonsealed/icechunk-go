package azurestore_test

import (
	"bytes"
	"net/http"
	"net/http/httptest"
	"runtime"
	"testing"
	"time"

	"github.com/solomonsealed/icechunk-go/storage"
	"github.com/solomonsealed/icechunk-go/storage/azurestore"
)

// A read allocates about what it returns.
func TestReadAllocatesOnce(t *testing.T) {
	object := bytes.Repeat([]byte("0123456789abcdef"), 1<<19) // 8 MiB
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		r.Header.Set("Range", r.Header.Get("x-ms-range"))
		http.ServeContent(w, r, "", time.Time{}, bytes.NewReader(object))
	}))
	defer srv.Close()
	st := newStore(t, azurestore.Config{Account: "account", Container: "data", Endpoint: srv.URL, Anonymous: true}, nil)
	for _, opts := range []*storage.GetOptions{nil, storage.RangeOf(16, 7<<20)} {
		want := object
		if opts != nil {
			want = object[16:][:7<<20]
		}
		var before, after runtime.MemStats
		runtime.ReadMemStats(&before)
		got, err := st.Get(t.Context(), "object", opts)
		runtime.ReadMemStats(&after)
		if err != nil || !bytes.Equal(got, want) {
			t.Fatalf("%d bytes, %v, want %d", len(got), err, len(want))
		}
		if n := after.TotalAlloc - before.TotalAlloc; n > uint64(len(want))*5/4 {
			t.Errorf("a read of %d bytes allocated %d", len(want), n)
		}
	}
}

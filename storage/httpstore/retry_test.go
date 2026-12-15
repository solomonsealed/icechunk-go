package httpstore_test

import (
	"context"
	"errors"
	"fmt"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync"
	"testing"
	"time"

	icechunk "github.com/solomonsealed/icechunk-go"
	"github.com/solomonsealed/icechunk-go/storage"
	"github.com/solomonsealed/icechunk-go/storage/httpstore"
)

// throttlingS3 turns away the next n requests of a method with status and an
// S3 error of code, then serves them from fakeS3. With land, a turned-away
// PUT is stored first, as when the write lands and its answer is an error.
// With a key set, only the requests of that key count.
type throttlingS3 struct {
	*fakeS3
	mu           sync.Mutex
	method, code string
	key          string
	n, status    int
	land         bool
	tries        int // requests of method seen
}

func (s *throttlingS3) throttle(method string, n, status int, code string, land bool) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.method, s.n, s.status, s.code, s.land, s.tries = method, n, status, code, land, 0
}

func (s *throttlingS3) seen() int {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.tries
}

func (s *throttlingS3) ServeHTTP(w http.ResponseWriter, r *http.Request) {
	s.mu.Lock()
	ours := r.Method == s.method && (s.key == "" || strings.HasSuffix(r.URL.Path, "/"+s.key))
	turnAway := ours && s.n > 0
	if ours {
		s.tries++
	}
	if turnAway {
		s.n--
	}
	status, code, land := s.status, s.code, s.land
	s.mu.Unlock()
	if !turnAway {
		s.fakeS3.ServeHTTP(w, r)
		return
	}
	if land {
		s.fakeS3.ServeHTTP(httptest.NewRecorder(), r)
	}
	w.WriteHeader(status)
	fmt.Fprintf(w, "<Error><Code>%s</Code><Message>Reduce your request rate.</Message></Error>", code)
}

// Requests the store throttles are tried again, signed anew, until they get
// through or the tries run out, as upstream's S3 client does.
func TestS3RetriesThrottledRequests(t *testing.T) {
	ctx := storage.WithRetries(context.Background(), storage.Retries{MaxTries: 4, InitialBackoff: time.Millisecond})
	s := &throttlingS3{fakeS3: &fakeS3{objects: map[string][]byte{}}}
	srv := httptest.NewServer(s)
	defer srv.Close()
	st := httpstore.NewS3(storage.S3Config{Bucket: "bucket", Endpoint: srv.URL, AccessKeyID: "AK", SecretAccessKey: "SK"}, nil)

	// R2's answer to more than one write a second to a key.
	s.throttle("PUT", 2, http.StatusTooManyRequests, "TooManyRequests", false)
	v, err := st.Put(ctx, "repo", []byte("one"), nil)
	if err != nil || s.seen() != 3 {
		t.Fatalf("PUT throttled twice: %q, %v after %d tries", v, err, s.seen())
	}
	// S3's SlowDown, on a read.
	s.throttle("GET", 1, http.StatusServiceUnavailable, "SlowDown", false)
	if data, err := st.Get(ctx, "repo", nil); string(data) != "one" || err != nil || s.seen() != 2 {
		t.Errorf("GET slowed down once: %q, %v after %d tries", data, err, s.seen())
	}
	// Out of tries, the last answer is the error, which says so.
	s.throttle("PUT", 100, http.StatusTooManyRequests, "TooManyRequests", false)
	if _, err := st.Put(ctx, "repo", []byte("two"), nil); !errors.Is(err, storage.ErrThrottled) || s.seen() != 4 {
		t.Errorf("PUT throttled throughout: %v after %d tries, want ErrThrottled after 4", err, s.seen())
	}
	// Other errors are not retried.
	s.throttle("GET", 1, http.StatusForbidden, "AccessDenied", false)
	if _, err := st.Get(ctx, "repo", nil); err == nil || errors.Is(err, storage.ErrThrottled) || s.seen() != 1 {
		t.Errorf("GET denied: %v after %d tries, want an error at once", err, s.seen())
	}
	// A CopyObject can fail in the body of a 200.
	s.throttle("PUT", 1, http.StatusOK, "SlowDown", false)
	if v, err := st.Copy(ctx, "repo", "overwritten/repo.1", nil); err != nil || v == "" || s.seen() != 2 {
		t.Errorf("copy slowed down once: %q, %v after %d tries", v, err, s.seen())
	}
}

// A conditional write that lands but is answered with an error is retried,
// fails its own condition, and is recognised by its write id: the repo info
// update of a commit succeeds once, rather than failing or conflicting.
func TestS3RetriedWriteThatLanded(t *testing.T) {
	ctx := storage.WithRetries(context.Background(), storage.Retries{InitialBackoff: time.Millisecond})
	s := &throttlingS3{fakeS3: &fakeS3{objects: map[string][]byte{}}}
	srv := httptest.NewServer(s)
	defer srv.Close()
	st := httpstore.NewS3(storage.S3Config{Bucket: "bucket", Endpoint: srv.URL, AccessKeyID: "AK", SecretAccessKey: "SK"}, nil)
	opts := func(o storage.PutOptions, id string) *storage.PutOptions {
		o.Metadata = map[string]string{storage.WriteIDMetadataKey: id}
		return &o
	}

	s.throttle("PUT", 1, http.StatusInternalServerError, "InternalError", true)
	v1, err := st.Put(ctx, "repo", []byte("one"), opts(storage.PutOptions{IfNotExists: true}, "w1"))
	if err != nil || s.seen() != 2 {
		t.Fatalf("create that landed: %q, %v after %d tries", v1, err, s.seen())
	}
	s.throttle("PUT", 1, http.StatusServiceUnavailable, "SlowDown", true)
	v2, err := st.Put(ctx, "repo", []byte("two"), opts(storage.PutOptions{IfMatch: v1}, "w2"))
	if err != nil || v2 == v1 {
		t.Fatalf("update that landed: %q, %v", v2, err)
	}
	if data, version, err := st.GetVersion(ctx, "repo"); string(data) != "two" || version != v2 || err != nil {
		t.Errorf("stored %q at %q (%v), want two at %q", data, version, err, v2)
	}
	// Another writer's update in between is still a conflict.
	s.throttle("PUT", 1, http.StatusTooManyRequests, "TooManyRequests", false)
	if _, err := st.Put(ctx, "repo", []byte("three"), opts(storage.PutOptions{IfMatch: v1}, "w3")); !errors.Is(err, storage.ErrPreconditionFailed) {
		t.Errorf("stale update: %v, want ErrPreconditionFailed", err)
	}
	// Once the tries run out, a write that landed on one of them still
	// succeeds; one that did not is throttled.
	two := storage.WithRetries(ctx, storage.Retries{MaxTries: 2, InitialBackoff: time.Millisecond})
	s.throttle("PUT", 2, http.StatusServiceUnavailable, "SlowDown", true)
	v3, err := st.Put(two, "repo", []byte("four"), opts(storage.PutOptions{IfMatch: v2}, "w4"))
	if err != nil || v3 == v2 || s.seen() != 2 {
		t.Fatalf("update that landed, then ran out of tries: %q, %v after %d tries", v3, err, s.seen())
	}
	s.throttle("PUT", 2, http.StatusTooManyRequests, "TooManyRequests", false)
	if _, err := st.Put(two, "repo", []byte("five"), opts(storage.PutOptions{IfMatch: v3}, "w5")); !errors.Is(err, storage.ErrThrottled) {
		t.Errorf("update that ran out of tries: %v, want ErrThrottled", err)
	}
	if data, version, _ := st.GetVersion(ctx, "repo"); string(data) != "four" || version != v3 {
		t.Errorf("stored %q at %q, want four at %q", data, version, v3)
	}
}

// A commit gets past R2's limit of one write a second to the repo info file:
// its 429s are retried. A retried write that had landed is recognised, not
// applied twice. With retries off, the commit fails with ErrThrottled and
// the branch stays where it was.
func TestCommitRetriesThrottledRepoInfoWrite(t *testing.T) {
	ctx := context.Background()
	s := &throttlingS3{fakeS3: &fakeS3{objects: map[string][]byte{}}, key: "repo"}
	srv := httptest.NewServer(s)
	defer srv.Close()
	st := httpstore.NewS3(storage.S3Config{Bucket: "bucket", Prefix: "r", Endpoint: srv.URL, AccessKeyID: "AK", SecretAccessKey: "SK"}, nil)
	fast := &icechunk.Options{StorageSettings: icechunk.StorageSettings{Retries: storage.Retries{InitialBackoff: time.Millisecond}}}
	repo, err := icechunk.Create(ctx, st, fast)
	if err != nil {
		t.Fatal(err)
	}
	commit := func(r *icechunk.Repository, msg string) (icechunk.SnapshotID, error) {
		t.Helper()
		sess, err := r.WritableSession(ctx, "main")
		if err != nil {
			t.Fatal(err)
		}
		if err := sess.CreateGroup(ctx, "/"+msg, nil); err != nil {
			t.Fatal(err)
		}
		return sess.Commit(ctx, msg, nil)
	}
	updates := func() int {
		t.Helper()
		n := 0
		for _, err := range repo.OpsLog(ctx) {
			if err != nil {
				t.Fatal(err)
			}
			n++
		}
		return n
	}

	s.throttle("PUT", 2, http.StatusTooManyRequests, "TooManyRequests", false)
	if _, err := commit(repo, "a"); err != nil || s.seen() != 3 {
		t.Fatalf("repo info write throttled twice: %v after %d tries", err, s.seen())
	}
	s.throttle("PUT", 1, http.StatusServiceUnavailable, "ServiceUnavailable", true)
	id, err := commit(repo, "b")
	if err != nil || s.seen() != 2 {
		t.Fatalf("landed repo info write: %v after %d tries", err, s.seen())
	}
	if tip, _ := repo.LookupBranch(ctx, "main"); tip != id || updates() != 3 {
		t.Errorf("after a landed write: tip %v, want %v; %d updates, want 3", tip, id, updates())
	}

	once, err := icechunk.Open(ctx, st, &icechunk.Options{StorageSettings: icechunk.StorageSettings{Retries: storage.Retries{MaxTries: 1}}})
	if err != nil {
		t.Fatal(err)
	}
	s.throttle("PUT", 1, http.StatusTooManyRequests, "TooManyRequests", false)
	if _, err := commit(once, "c"); !errors.Is(err, storage.ErrThrottled) || s.seen() != 1 {
		t.Errorf("one try: %v after %d tries, want ErrThrottled after 1", err, s.seen())
	}
	fresh, err := icechunk.Open(ctx, st, nil)
	if err != nil {
		t.Fatal(err)
	}
	if tip, _ := fresh.LookupBranch(ctx, "main"); tip != id {
		t.Errorf("tip moved to %v by a failed commit", tip)
	}
}

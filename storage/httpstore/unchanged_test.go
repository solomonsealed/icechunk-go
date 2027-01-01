package httpstore_test

import (
	"bytes"
	"compress/gzip"
	"context"
	"crypto/md5"
	"fmt"
	"net/http"
	"net/http/httptest"
	"slices"
	"strings"
	"testing"
	"time"

	icechunk "github.com/solomonsealed/icechunk-go"
	"github.com/solomonsealed/icechunk-go/storage"
	"github.com/solomonsealed/icechunk-go/storage/httpstore"
)

// sent records the answers of a server to reads of the repo info file: the
// status, and how many bytes were sent.
type sent struct {
	http.Handler
	answers []string
}

func (s *sent) ServeHTTP(w http.ResponseWriter, r *http.Request) {
	rec := httptest.NewRecorder()
	s.Handler.ServeHTTP(rec, r)
	if r.Method == "GET" && strings.HasSuffix(r.URL.Path, "/repo") {
		s.answers = append(s.answers, fmt.Sprint(rec.Code, " ", rec.Body.Len()))
	}
	for k, v := range rec.Header() {
		w.Header()[k] = v
	}
	w.WriteHeader(rec.Code)
	w.Write(rec.Body.Bytes())
}

// Every lookup asks for the repo info file, and so shows what others have
// committed, but the file is sent only if it has changed (#133).
func TestUnchangedRepoInfoIsNotSent(t *testing.T) {
	ctx := context.Background()
	bucket := &fakeS3{objects: map[string][]byte{}}
	s3 := &sent{Handler: bucket}
	web := &sent{Handler: http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		data := bucket.objects["repo"+r.URL.Path]
		w.Header().Set("ETag", bucket.etag(data))
		http.ServeContent(w, r, "", time.Now().Add(-time.Hour), bytes.NewReader(data))
	})}
	s3srv, websrv := httptest.NewServer(s3), httptest.NewServer(web)
	defer s3srv.Close()
	defer websrv.Close()
	openS3 := func() storage.Storage {
		return httpstore.NewS3(storage.S3Config{Bucket: "bucket", Prefix: "repo", Endpoint: s3srv.URL, AccessKeyID: "AK", SecretAccessKey: "SK"}, nil)
	}
	writer, err := icechunk.Create(ctx, openS3(), nil)
	if err != nil {
		t.Fatal(err)
	}
	commit := func(repo *icechunk.Repository) icechunk.SnapshotID {
		t.Helper()
		s, err := repo.WritableSession(ctx, "main")
		if err != nil {
			t.Fatal(err)
		}
		id, err := s.Commit(ctx, "a commit", &icechunk.CommitOptions{AllowEmpty: true})
		if err != nil {
			t.Fatal(err)
		}
		return id
	}
	const unchanged = "304 0"
	for _, c := range []struct {
		name string
		st   storage.Storage
		*sent
	}{
		{"S3", openS3(), s3},
		{"HTTP", httpstore.New(websrv.URL, nil), web},
	} {
		t.Run(c.name, func(t *testing.T) {
			tip := commit(writer)
			// check runs f, which reads the file, and compares the answers.
			check := func(what string, f func() error, want ...string) {
				t.Helper()
				c.answers = nil
				if err := f(); err != nil {
					t.Fatalf("%s: %v", what, err)
				}
				if !slices.Equal(c.answers, want) {
					t.Errorf("%s: answers %q, want %q", what, c.answers, want)
				}
			}
			whole := func() string { return fmt.Sprint("200 ", len(bucket.objects["repo/repo"])) }
			var repo *icechunk.Repository
			check("Open", func() (err error) { repo, err = icechunk.Open(ctx, c.st, nil); return err }, whole())
			lookup := func() error {
				id, err := repo.LookupBranch(ctx, "main")
				if err == nil && id != tip {
					t.Errorf("main is at %s, want %s", id, tip)
				}
				return err
			}
			check("a lookup", lookup, unchanged)
			check("Ancestry", func() (err error) {
				for _, err = range repo.Ancestry(ctx, icechunk.AtRef(tip.String())) {
				}
				return err
			}, unchanged)
			check("Diff", func() error {
				_, err := repo.Diff(ctx, icechunk.AtSnapshot(icechunk.InitialSnapshotID), icechunk.AtBranch("main"))
				return err
			}, unchanged)
			tip = commit(writer)
			check("a lookup after a commit elsewhere", lookup, whole())
			check("another lookup", lookup, unchanged)
			if c.name == "HTTP" {
				return // is read-only
			}
			check("a commit", func() error { tip = commit(repo); return nil }, unchanged, unchanged, unchanged)
			check("a lookup after it", lookup, whole())
			check("another lookup", lookup, unchanged)
		})
	}
}

// What a read of a web server returns is what the server has, whatever its
// ETags are worth. The object is asked for again as it was only if that is sure.
func TestETagsOfWebServers(t *testing.T) {
	ctx := context.Background()
	write := time.Date(2026, 12, 31, 12, 0, 0, 0, time.UTC)
	// answer sets the headers of an answer with content, and may write the answer.
	type answer func(w http.ResponseWriter, r *http.Request, content string)
	header := func(kv ...string) answer {
		return func(w http.ResponseWriter, _ *http.Request, _ string) {
			for i := 0; i < len(kv); i += 2 {
				w.Header().Set(kv[i], kv[i+1])
			}
		}
	}
	hash := func(content, suffix string) string { return fmt.Sprintf(`"%x%s"`, md5.Sum([]byte(content)), suffix) }
	at := func(d time.Duration) string { return write.Add(d).Format(http.TimeFormat) }
	for _, c := range []struct {
		name   string
		answer answer
		second int // the status of the second read of the same content
	}{
		{"of the content", func(w http.ResponseWriter, r *http.Request, content string) {
			w.Header().Set("ETag", hash(content, ""))
		}, 304},
		{"of the content, last modified two seconds ago", func(w http.ResponseWriter, r *http.Request, content string) {
			w.Header().Set("ETag", hash(content, ""))
			w.Header().Set("Last-Modified", at(0))
			w.Header().Set("Date", at(2*time.Second))
		}, 304},
		// As of nginx, whose ETag is the time and the size: both contents are
		// written in one second.
		{"of the second of the write", header("ETag", `"6774dc40-3"`, "Last-Modified", at(0), "Date", at(0)), 200},
		{"of the second before", header("ETag", `"6774dc40-3"`, "Last-Modified", at(0), "Date", at(time.Second)), 200},
		{"without a date to compare", header("ETag", `"6774dc40-3"`, "Last-Modified", at(0), "Date", ""), 200},
		{"weak", header("ETag", `W/"6774dc40-3"`), 200},
		{"none", header(), 200},
		{"the same for all, and If-None-Match is ignored", func(w http.ResponseWriter, r *http.Request, content string) {
			w.Header().Set("ETag", `"1"`)
			w.Write([]byte(content))
		}, 200},
		{"of a copy that a proxy compresses", func(w http.ResponseWriter, r *http.Request, content string) {
			w.Header().Set("ETag", hash(content, "-gzip"))
			if r.Header.Get("If-None-Match") == hash(content, "-gzip") {
				w.WriteHeader(http.StatusNotModified)
				return
			}
			w.Header().Set("Content-Encoding", "gzip")
			z := gzip.NewWriter(w)
			z.Write([]byte(content))
			z.Close()
		}, 304},
	} {
		t.Run(c.name, func(t *testing.T) {
			content := ""
			var statuses []int
			srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				rec := httptest.NewRecorder()
				c.answer(rec, r, content)
				if rec.Body.Len() == 0 && rec.Code == http.StatusOK {
					http.ServeContent(rec, r, "", time.Time{}, strings.NewReader(content))
				}
				statuses = append(statuses, rec.Code)
				for k, v := range rec.Header() {
					w.Header()[k] = v
				}
				w.WriteHeader(rec.Code)
				w.Write(rec.Body.Bytes())
			}))
			defer srv.Close()
			st := httpstore.New(srv.URL, nil)
			ctx := storage.WithLastRead(ctx, &storage.LastRead{})
			for _, content = range []string{"one", "two"} {
				statuses = nil
				for range 2 {
					if got, err := st.Get(ctx, "repo", nil); err != nil || string(got) != content {
						t.Errorf("read %q, %v, want %q", got, err, content)
					}
				}
				if want := []int{200, c.second}; !slices.Equal(statuses, want) {
					t.Errorf("answers %d, want %d", statuses, want)
				}
			}
		})
	}
}

package s3req

import (
	"errors"
	"math"
	"runtime"
	"strings"
	"testing"
	"time"

	"github.com/solomonsealed/icechunk-go/storage"
)

// Example "GET Bucket (List Objects)" from the AWS SigV4 documentation
// (Authenticating Requests: Using the Authorization Header).
func TestSignAWSExample(t *testing.T) {
	c := &Config{
		Bucket:          "examplebucket",
		Region:          "us-east-1",
		AccessKeyID:     "AKIAIOSFODNN7EXAMPLE",
		SecretAccessKey: "wJalrXUtnFEMI/K7MDENG/bPxRfiCYEXAMPLEKEY",
	}
	r := Request{Method: "GET", Header: map[string]string{}}
	sign(c, &r, "examplebucket.s3.amazonaws.com", "/", "max-keys=2&prefix=J", time.Date(2013, 5, 24, 0, 0, 0, 0, time.UTC))
	want := "AWS4-HMAC-SHA256 Credential=AKIAIOSFODNN7EXAMPLE/20130524/us-east-1/s3/aws4_request, " +
		"SignedHeaders=host;x-amz-content-sha256;x-amz-date, " +
		"Signature=34b48302e7b5fa45bde8084f4b7868a86f0a534bc59db6670ed5711ef69dc6f7"
	if got := r.Header["authorization"]; got != want {
		t.Fatalf("authorization =\n%s\nwant\n%s", got, want)
	}
}

func TestTargets(t *testing.T) {
	now := time.Now()
	for _, tc := range []struct {
		cfg  Config
		key  string
		want string
	}{
		{Config{Bucket: "b", Region: "eu-west-1", Anonymous: true}, "snapshots/X", "https://b.s3.eu-west-1.amazonaws.com/snapshots/X"},
		{Config{Bucket: "b", Prefix: "repos/r1/", Anonymous: true}, "repo", "https://b.s3.us-east-1.amazonaws.com/repos/r1/repo"},
		{Config{Bucket: "b", ForcePathStyle: true, Anonymous: true}, "repo", "https://s3.us-east-1.amazonaws.com/b/repo"},
		// No certificate of S3 covers a host with this bucket's name.
		{Config{Bucket: "us-west-2.opendata.source.coop", Region: "us-west-2", Anonymous: true}, "repo", "https://s3.us-west-2.amazonaws.com/us-west-2.opendata.source.coop/repo"},
		// The host's first label is the bucket, unless ForcePathStyle says that it only looks so.
		{Config{Bucket: "minio", Endpoint: "https://minio.example.com", Anonymous: true}, "repo", "https://minio.example.com/repo"},
		{Config{Bucket: "minio", Endpoint: "https://minio.example.com", ForcePathStyle: true, Anonymous: true}, "repo", "https://minio.example.com/minio/repo"},
		{Config{Bucket: "b", Endpoint: "https://acct.r2.cloudflarestorage.com", Anonymous: true}, "refs/tag.it works!/ref.json", "https://acct.r2.cloudflarestorage.com/b/refs/tag.it%20works%21/ref.json"},
		{Config{Bucket: "b", Endpoint: "http://localhost:9000/", Anonymous: true}, "repo", "http://localhost:9000/b/repo"},
		{Config{Bucket: "b", Prefix: "/", Anonymous: true}, "snapshots/X", "https://b.s3.us-east-1.amazonaws.com//snapshots/X"},
	} {
		r, err := Get(&tc.cfg, tc.key, nil, now)
		if err != nil || r.URL != tc.want {
			t.Errorf("Get(%q) URL = %q, %v; want %q", tc.key, r.URL, err, tc.want)
		}
	}
	r, _ := List(&Config{Bucket: "b", Prefix: "p", Anonymous: true}, "refs/", "", now)
	if want := "https://b.s3.us-east-1.amazonaws.com/?list-type=2&prefix=p%2Frefs%2F"; r.URL != want {
		t.Errorf("List URL = %q, want %q", r.URL, want)
	}
}

func TestGetHeaders(t *testing.T) {
	h, err := GetHeaders(&storage.GetOptions{
		Range:             &storage.ByteRange{Offset: 10, Length: 5},
		IfMatch:           "abc",
		IfUnmodifiedSince: time.Date(2024, 1, 2, 3, 4, 5, 0, time.UTC),
	})
	if err != nil || h["range"] != "bytes=10-14" || h["if-match"] != `"abc"` || h["if-unmodified-since"] != "Tue, 02 Jan 2024 03:04:05 GMT" {
		t.Errorf("headers = %v, %v", h, err)
	}
	// The last range whose end fits in an int64.
	if h, err := GetHeaders(storage.RangeOf(math.MaxInt64-10, 10)); err != nil || h["range"] != "bytes=9223372036854775797-9223372036854775806" {
		t.Errorf("headers = %v, %v", h, err)
	}
	// The sum of the second to the fourth wrapped: "bytes=2--9223372036854775808"
	// (#105).
	for _, c := range []struct{ offset, length int64 }{
		{math.MaxInt64 - 9, 10}, {math.MaxInt64 - 9, 11}, {2, math.MaxInt64}, {math.MaxInt64, math.MaxInt64},
		{-5, 10}, {5, -1}, {math.MinInt64, 1}, {0, math.MinInt64},
	} {
		h, err := GetHeaders(storage.RangeOf(c.offset, c.length))
		if err == nil || !strings.Contains(err.Error(), "invalid range") || h != nil {
			t.Errorf("%d bytes at %d: %v, %v: want an error", c.length, c.offset, h, err)
		}
		if r, err := Get(&Config{Bucket: "b", Anonymous: true}, "chunks/x", storage.RangeOf(c.offset, c.length), time.Now()); err == nil {
			t.Errorf("%d bytes at %d: Get asks for %v", c.length, c.offset, r.Header)
		}
	}
}

// A server that ignores Range answers 200 with the whole object, and the
// range is cut from it, whether the server states the object's size or not.
// A range that the object does not hold is an error (#94).
func TestReadBodyCutsRange(t *testing.T) {
	for _, length := range []int64{10, -1} {
		read := func(offset, n int64) ([]byte, error) {
			r, err := GetURL("https://example.com/x", storage.RangeOf(offset, n))
			if err != nil {
				t.Fatal(err)
			}
			return ReadBody(r, 200, length, strings.NewReader("0123456789"))
		}
		for _, c := range []struct {
			offset, length int64
			want           string
		}{{0, 10, "0123456789"}, {2, 3, "234"}, {9, 1, "9"}, {0, 0, ""}, {10, 0, ""}} {
			if got, err := read(c.offset, c.length); err != nil || string(got) != c.want {
				t.Errorf("%d bytes at %d: %q, %v: want %q", c.length, c.offset, got, err, c.want)
			}
		}
		for _, c := range []struct{ offset, length int64 }{
			{0, 11}, {5, 6}, {10, 1}, {11, 0}, {math.MaxInt64 - 10, 10}, {10, math.MaxInt64 - 10}, {math.MaxInt64, 0},
		} {
			if got, err := read(c.offset, c.length); err == nil || !strings.Contains(err.Error(), "outside object of 10 bytes") || got != nil {
				t.Errorf("%d bytes at %d: %q, %v: want an error for a range outside the object", c.length, c.offset, got, err)
			}
		}
	}
}

// endless is the body of a server that does not stop sending.
type endless struct{ sent int64 }

func (e *endless) Read(p []byte) (int, error) { e.sent += int64(len(p)); return len(p), nil }

// ReadBody holds what the request asks for, and no more, whatever the server
// sends or says that it will send.
func TestReadBodyStops(t *testing.T) {
	const kib = 1 << 10
	ranged := Request{Method: "GET", Range: &storage.ByteRange{Offset: 1000 * kib, Length: 10 * kib}}
	for _, c := range []struct {
		name   string
		r      Request
		status int
		length int64
		want   int    // bytes returned
		err    string // or the error
		sent   int64  // the most that is read
	}{
		{"object instead of range", ranged, 200, -1, 10 * kib, "", 1020 * kib},
		{"object instead of range, size stated", ranged, 200, 1 << 50, 10 * kib, "", 1020 * kib},
		{"object without the range", ranged, 200, 1000 * kib, 0, "outside object of 1024000 bytes", 0},
		{"longer range", ranged, 206, -1, 0, "sent more than the 10240 bytes asked for", 20 * kib},
		{"longer range, size stated", ranged, 206, 1 << 50, 0, "sent more than the 10240 bytes asked for", 0},
		{"object over the limit", Request{Method: "GET", MaxSize: 10 * kib}, 200, -1, 0, "sent more than the 10240 bytes asked for", 20 * kib},
		{"object over the limit, size stated", Request{Method: "GET", MaxSize: 10 * kib}, 200, 10*kib + 1, 0, "sent more than the 10240 bytes asked for", 0},
		{"error", ranged, 403, -1, 64 * kib, "", 128 * kib},
		{"error for a whole object", Request{Method: "GET"}, 503, 1 << 50, 64 * kib, "", 128 * kib},
		{"HEAD", Request{Method: "HEAD"}, 200, 1 << 50, 0, "", 0},
	} {
		body := &endless{}
		var before, after runtime.MemStats
		runtime.ReadMemStats(&before)
		got, err := ReadBody(c.r, c.status, c.length, body)
		runtime.ReadMemStats(&after)
		if len(got) != c.want || (err == nil) != (c.err == "") || err != nil && !strings.Contains(err.Error(), c.err) {
			t.Errorf("%s: %d bytes, %v, want %d %s", c.name, len(got), err, c.want, c.err)
		}
		if body.sent > c.sent {
			t.Errorf("%s: read %d bytes, want at most %d", c.name, body.sent, c.sent)
		}
		if n := after.TotalAlloc - before.TotalAlloc; n > 512*kib {
			t.Errorf("%s: allocated %d bytes", c.name, n)
		}
	}
}

// Whole objects and ranges come as they are, also if there is less than the
// server states or the request asks for.
func TestReadBodyAsItIs(t *testing.T) {
	for _, c := range []struct {
		status int
		opts   *storage.GetOptions
		length int64
	}{
		{200, nil, 10}, {200, nil, -1}, {200, &storage.GetOptions{IfMatch: "v"}, 10}, {200, nil, 1 << 50},
		{206, storage.RangeOf(5, 10), 10}, {206, storage.RangeOf(5, 10), -1}, {206, storage.RangeOf(5, 1<<50), 10}, {206, storage.RangeOf(5, 1<<50), 1 << 50},
	} {
		r, err := GetURL("https://example.com/x", c.opts)
		if err != nil {
			t.Fatal(err)
		}
		if got, err := ReadBody(r, c.status, c.length, strings.NewReader("0123456789")); err != nil || string(got) != "0123456789" {
			t.Errorf("status %d with %+v, %d bytes stated: %q, %v", c.status, c.opts, c.length, got, err)
		}
	}
}

func TestPutHeaders(t *testing.T) {
	c := &Config{Bucket: "b", Region: "us-east-1", AccessKeyID: "AK", SecretAccessKey: "SK"}
	r, err := Put(c, "repo", []byte("x"), &storage.PutOptions{IfMatch: `"v"`, StorageClass: "STANDARD_IA",
		Metadata: map[string]string{"icFileType": "repo-info", storage.WriteIDMetadataKey: "w"}}, time.Now())
	if err != nil {
		t.Fatal(err)
	}
	if r.Header["if-match"] != `"v"` || r.Header["x-amz-storage-class"] != "STANDARD_IA" ||
		r.Header["x-amz-meta-icfiletype"] != "repo-info" || r.Header[WriteIDHeader] != "w" {
		t.Errorf("headers = %v", r.Header)
	}
	if !strings.Contains(r.Header["authorization"], "SignedHeaders=host;x-amz-content-sha256;x-amz-date;x-amz-meta-icechunkwriteid;x-amz-meta-icfiletype;x-amz-storage-class,") {
		t.Errorf("authorization = %s", r.Header["authorization"])
	}
	if ConditionalWriteID(&storage.PutOptions{IfNotExists: true, Metadata: map[string]string{storage.WriteIDMetadataKey: "w"}}) != "w" ||
		ConditionalWriteID(&storage.PutOptions{Metadata: map[string]string{storage.WriteIDMetadataKey: "w"}}) != "" ||
		ConditionalWriteID(&storage.PutOptions{IfMatch: "v"}) != "" || ConditionalWriteID(nil) != "" {
		t.Error("ConditionalWriteID")
	}
}

func TestReadBack(t *testing.T) {
	for _, c := range []struct {
		status          int
		stored, etag    string
		version         string
		ours, wantError bool
	}{
		{200, "w", `"e1"`, "e1", true, false},
		{200, "other", `"e1"`, "", false, false},
		{200, "", `"e1"`, "", false, false},
		{404, "", "", "", false, false},
		{200, "w", "", "", false, true},
		{500, "", "", "", false, true},
		{403, "w", `"e1"`, "", false, true},
	} {
		v, ours, err := ReadBack("k", "w", c.status, c.stored, c.etag)
		if v != c.version || ours != c.ours || (err != nil) != c.wantError {
			t.Errorf("ReadBack(%d, %q, %q) = %q, %v, %v", c.status, c.stored, c.etag, v, ours, err)
		}
	}
}

func TestCopy(t *testing.T) {
	c := &Config{Bucket: "b", Prefix: "repos/r", Endpoint: "http://localhost:9000", AccessKeyID: "AK", SecretAccessKey: "SK"}
	r, err := Copy(c, "repo", "overwritten/repo.1.X", &storage.PutOptions{IfMatch: `"e1"`, StorageClass: "STANDARD_IA"}, time.Now())
	if err != nil {
		t.Fatal(err)
	}
	if r.Method != "PUT" || r.URL != "http://localhost:9000/b/repos/r/overwritten/repo.1.X" || r.Header["x-amz-copy-source"] != "/b/repos/r/repo" ||
		r.Header["x-amz-copy-source-if-match"] != `"e1"` || r.Header["x-amz-storage-class"] != "STANDARD_IA" ||
		!strings.Contains(r.Header["authorization"], "x-amz-copy-source;x-amz-copy-source-if-match;") {
		t.Errorf("request = %+v", r)
	}
	for _, tc := range []struct {
		status  int
		body    string
		version string
		err     error
	}{
		{200, `<CopyObjectResult><LastModified>x</LastModified><ETag>&quot;e2&quot;</ETag></CopyObjectResult>`, "e2", nil},
		{412, ``, "", storage.ErrPreconditionFailed},
		{404, ``, "", storage.ErrNotFound},
		{200, `<Error><Code>InternalError</Code></Error>`, "", nil},
		{500, `oops`, "", nil},
	} {
		v, err := CheckCopy("repo", "dst", tc.status, []byte(tc.body))
		if v != tc.version || (tc.err != nil && !errors.Is(err, tc.err)) || (tc.version == "" && err == nil) {
			t.Errorf("CheckCopy(%d, %s) = %q, %v", tc.status, tc.body, v, err)
		}
	}
}

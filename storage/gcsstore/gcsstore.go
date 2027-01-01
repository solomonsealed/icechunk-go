// Package gcsstore stores Icechunk repositories in Google Cloud Storage
// through Google's Go SDK (cloud.google.com/go/storage), with its native
// credentials: service accounts, workload identity, application default
// credentials or a bearer token. It is a module of its own, so that the
// icechunk-go module, and Workers built with it, do not depend on the SDK.
//
// The store implements storage.Writer, storage.Lister, storage.Copier and
// storage.ModTimer. An object's version is its generation: conditional
// writes and copies are generation preconditions, and a write that must
// create its object has ifGenerationMatch=0, as upstream's.
//
// Requests carry the SDK's User-Agent, which option.WithUserAgent sets for
// the client, not the request attribution of a repository's
// Options.Attribution: the SDK's transport replaces any User-Agent a
// request is given.
package gcsstore

import (
	"bytes"
	"context"
	"crypto/fips140"
	"crypto/md5"
	"encoding/hex"
	"errors"
	"fmt"
	"io"
	"net/http"
	"strconv"
	"strings"
	"time"

	gcs "cloud.google.com/go/storage"
	"github.com/googleapis/gax-go/v2/callctx"
	"github.com/solomonsealed/icechunk-go/storage"
	"golang.org/x/oauth2"
	"google.golang.org/api/googleapi"
	"google.golang.org/api/iterator"
	"google.golang.org/api/option"
)

// Config locates a repository in a bucket and says how to authenticate,
// with the names of upstream's gcs_storage. Set at most one of
// ServiceAccountFile, ServiceAccountKey, ApplicationCredentials,
// BearerToken and Anonymous. With none, credentials come from the
// environment, as upstream's from_env: Application Default Credentials
// (GOOGLE_APPLICATION_CREDENTIALS, gcloud's, or the metadata server of
// GCE, GKE and Cloud Run, which covers workload identity).
type Config struct {
	Bucket string
	// Prefix is the key prefix of the repository root within the bucket.
	Prefix string
	// ServiceAccountFile is the path to a service account key file.
	ServiceAccountFile string
	// ServiceAccountKey is a service account key, the JSON itself.
	ServiceAccountKey string
	// ApplicationCredentials is the path to an application credentials
	// file, such as the one gcloud auth application-default login writes.
	ApplicationCredentials string
	// BearerToken is an OAuth 2 access token, used until it expires. For
	// tokens that refresh, pass option.WithTokenSource to New instead.
	BearerToken string
	// Anonymous sends requests without credentials, for public buckets.
	Anonymous bool
}

// options returns the client options cfg asks for.
func (cfg Config) options() ([]option.ClientOption, error) {
	var opts []option.ClientOption
	if cfg.ServiceAccountFile != "" {
		opts = append(opts, option.WithAuthCredentialsFile(option.ServiceAccount, cfg.ServiceAccountFile))
	}
	if cfg.ServiceAccountKey != "" {
		opts = append(opts, option.WithAuthCredentialsJSON(option.ServiceAccount, []byte(cfg.ServiceAccountKey)))
	}
	if cfg.ApplicationCredentials != "" {
		opts = append(opts, option.WithAuthCredentialsFile(option.AuthorizedUser, cfg.ApplicationCredentials))
	}
	if cfg.BearerToken != "" {
		opts = append(opts, option.WithTokenSource(oauth2.StaticTokenSource(&oauth2.Token{AccessToken: cfg.BearerToken})))
	}
	if cfg.Anonymous {
		opts = append(opts, option.WithoutAuthentication())
	}
	if len(opts) > 1 {
		return nil, errors.New("gcsstore: set at most one of ServiceAccountFile, ServiceAccountKey, ApplicationCredentials, BearerToken and Anonymous")
	}
	return opts, nil
}

// Store is a repository in a GCS bucket.
type Store struct {
	bucket *gcs.BucketHandle
	prefix string
}

// New returns a store for cfg, with a client of its own. opts come after
// those cfg sets, so they can add to them or replace them: for example
// option.WithTokenSource for credentials that refresh, or option.WithEndpoint.
// As with any client of the SDK, the STORAGE_EMULATOR_HOST environment
// variable points it at an emulator.
func New(ctx context.Context, cfg Config, opts ...option.ClientOption) (*Store, error) {
	if cfg.Bucket == "" {
		return nil, errors.New("gcsstore: no bucket")
	}
	own, err := cfg.options()
	if err != nil {
		return nil, err
	}
	client, err := gcs.NewClient(ctx, append(own, opts...)...)
	if err != nil {
		return nil, fmt.Errorf("gcsstore: %w", err)
	}
	return NewWithClient(client, cfg.Bucket, cfg.Prefix), nil
}

// NewWithClient returns a store for the repository at prefix in bucket,
// using client. The client's own retries are turned off for the store's
// requests: the store retries as storage.Retry does, as the other
// storages do.
func NewWithClient(client *gcs.Client, bucket, prefix string) *Store {
	return &Store{bucket: client.Bucket(bucket), prefix: strings.Trim(prefix, "/")}
}

func (s *Store) name(key string) string {
	if s.prefix == "" {
		return key
	}
	return s.prefix + "/" + key
}

func (s *Store) object(key string) *gcs.ObjectHandle {
	return s.bucket.Object(s.name(key)).Retryer(gcs.WithPolicy(gcs.RetryNever))
}

// do runs op, again as ctx's retries say while GCS throttles it.
func do[T any](ctx context.Context, op func(ctx context.Context) (T, error)) (T, error) {
	v, err := storage.Retry(ctx, func() (T, error) { return op(ctx) }, func(_ T, err error) bool { return throttled(err) })
	return v, mapErr(err)
}

// throttled reports whether err is an answer upstream retries: HTTP 408,
// 429, 499 or 5xx.
func throttled(err error) bool {
	var e *googleapi.Error
	if !errors.As(err, &e) {
		return false
	}
	return e.Code == 408 || e.Code == 429 || e.Code == 499 || e.Code >= 500
}

// mapErr maps GCS's answers to storage's errors.
func mapErr(err error) error {
	var e *googleapi.Error
	switch {
	case err == nil:
		return nil
	case errors.Is(err, gcs.ErrObjectNotExist), errors.As(err, &e) && e.Code == http.StatusNotFound:
		return fmt.Errorf("%w: gcsstore: %w", storage.ErrNotFound, err)
	case errors.As(err, &e) && e.Code == http.StatusPreconditionFailed:
		return fmt.Errorf("%w: gcsstore: %w", storage.ErrPreconditionFailed, err)
	case errors.As(err, &e) && e.Code == http.StatusNotModified:
		return fmt.Errorf("%w: gcsstore: %w", storage.ErrNotModified, err)
	case throttled(err):
		return fmt.Errorf("gcsstore: %w (%w)", err, storage.ErrThrottled)
	}
	return fmt.Errorf("gcsstore: %w", err)
}

// generation parses a version, which the store's own are, or returns false.
func generation(version string) (int64, bool) {
	g, err := strconv.ParseInt(strings.Trim(strings.TrimPrefix(version, "W/"), `"`), 10, 64)
	return g, err == nil && g > 0
}

func version(g int64) string { return strconv.FormatInt(g, 10) }

func preconditionFailed(key string) error {
	return fmt.Errorf("%w: %s", storage.ErrPreconditionFailed, key)
}

// Get implements storage.Storage. IfMatch matches the object's generation,
// the version the store's writes return. A value that is not a generation
// is matched against the object's ETag, or the hex MD5 that GCS's XML API
// answers as the ETag of an object that is not composite (what upstream
// records for a virtual chunk on GCS), in a request of its own before the
// read. IfUnmodifiedSince is checked against the object's update time, to
// the second, as an HTTP date.
func (s *Store) Get(ctx context.Context, key string, opts *storage.GetOptions) ([]byte, error) {
	obj, err := storage.ReadIfChanged(ctx, s, key, opts, s.get)
	return obj.Data, err
}

func (s *Store) get(ctx context.Context, key string, opts *storage.GetOptions, last storage.Object) (storage.Object, error) {
	if opts == nil {
		opts = &storage.GetOptions{}
	}
	if last.Version != "" && !fips140.Enforced() { // or MD5 would panic
		// The SDK reads through the XML API unless its client is told not to,
		// and has no condition for that on the generation. The ETag there is
		// the MD5 of the content, unless the object is composite.
		ctx = callctx.SetHeaders(ctx, "If-None-Match", fmt.Sprintf(`"%x"`, md5.Sum(last.Data)))
	}
	obj := s.object(key)
	var g int64 // the generation to read, if any
	if opts.IfMatch != "" {
		var ok bool
		g, ok = generation(opts.IfMatch)
		if !ok {
			attrs, err := do(ctx, obj.Attrs)
			if err != nil {
				return storage.Object{}, err
			}
			if !etagMatches(opts.IfMatch, attrs) {
				return storage.Object{}, preconditionFailed(key)
			}
			g = attrs.Generation
		}
		obj = obj.If(gcs.Conditions{GenerationMatch: g})
	}
	offset, length := int64(0), int64(-1)
	if r := opts.Range; r != nil {
		offset, length = r.Offset, r.Length
	}
	return do(ctx, func(ctx context.Context) (storage.Object, error) {
		r, err := obj.NewRangeReader(ctx, offset, length)
		if err != nil {
			return storage.Object{}, err
		}
		defer r.Close()
		// Checked here too, for emulators that ignore the precondition.
		if g != 0 && r.Attrs.Generation != g {
			return storage.Object{}, preconditionFailed(key)
		}
		if t := opts.IfUnmodifiedSince; !t.IsZero() && r.Attrs.LastModified.Truncate(time.Second).After(t) {
			return storage.Object{}, preconditionFailed(key)
		}
		data, err := readAll(r)
		return storage.Object{Data: data, Version: version(r.Attrs.Generation)}, err
	})
}

// readAll reads r to its end, into memory of the size that GCS states.
func readAll(r *gcs.Reader) ([]byte, error) {
	size := r.Remain()
	if size < 0 || size > 64<<20 {
		return io.ReadAll(r)
	}
	buf := bytes.NewBuffer(make([]byte, 0, size+bytes.MinRead)) // with room to find the end
	_, err := buf.ReadFrom(r)
	return buf.Bytes(), err
}

func etagMatches(want string, attrs *gcs.ObjectAttrs) bool {
	want = strings.Trim(strings.TrimPrefix(want, "W/"), `"`)
	return want == strings.Trim(attrs.Etag, `"`) || len(attrs.MD5) > 0 && strings.EqualFold(want, hex.EncodeToString(attrs.MD5))
}

// GetVersion implements storage.Writer: the version is the generation. It
// always reads the object, because one that is written again as it was has
// another generation and the same MD5 (see get).
func (s *Store) GetVersion(ctx context.Context, key string) ([]byte, string, error) {
	obj, err := s.get(ctx, key, nil, storage.Object{})
	return obj.Data, obj.Version, err
}

// Put implements storage.Writer, in one upload. IfMatch is a generation
// precondition, and IfNotExists the precondition that the object does not
// exist. The storage class and user metadata are the object's. A
// conditional write stamped with a write id (storage.WriteIDMetadataKey)
// that fails with a failed condition or no answer, or is throttled until
// the tries run out, reads the object back: if it holds that write id, the
// write landed and its answer was lost.
func (s *Store) Put(ctx context.Context, key string, data []byte, opts *storage.PutOptions) (string, error) {
	if opts == nil {
		opts = &storage.PutOptions{}
	}
	obj := s.object(key)
	var writeID string
	switch {
	case opts.IfNotExists:
		obj = obj.If(gcs.Conditions{DoesNotExist: true})
		writeID = opts.Metadata[storage.WriteIDMetadataKey]
	case opts.IfMatch != "":
		g, ok := generation(opts.IfMatch)
		if !ok {
			return "", preconditionFailed(key)
		}
		obj = obj.If(gcs.Conditions{GenerationMatch: g})
		writeID = opts.Metadata[storage.WriteIDMetadataKey]
	}
	gen, err := do(ctx, func(ctx context.Context) (int64, error) {
		w := obj.NewWriter(ctx)
		w.ChunkSize = 0 // one request
		w.StorageClass = opts.StorageClass
		w.Metadata = opts.Metadata
		if _, err := w.Write(data); err != nil {
			w.Close()
			return 0, err
		}
		if err := w.Close(); err != nil {
			return 0, err
		}
		return w.Attrs().Generation, nil
	})
	if err != nil && writeID != "" && !errors.Is(err, context.Canceled) && !errors.Is(err, storage.ErrNotFound) {
		if v, ours, rerr := s.readBack(ctx, key, writeID); rerr != nil || ours {
			return v, rerr
		}
	}
	if errors.Is(err, storage.ErrNotFound) && opts.IfMatch != "" {
		return "", preconditionFailed(key)
	}
	if err != nil {
		return "", err
	}
	return version(gen), nil
}

// readBack reports whether the object at key holds writeID, and its
// version, after a conditional write whose answer may have been lost.
func (s *Store) readBack(ctx context.Context, key, writeID string) (string, bool, error) {
	attrs, err := do(ctx, s.object(key).Attrs)
	if errors.Is(err, storage.ErrNotFound) {
		return "", false, nil
	}
	if err != nil {
		return "", false, fmt.Errorf("gcsstore: reading back %s: %w", key, err)
	}
	if attrs.Metadata[storage.WriteIDMetadataKey] != writeID {
		return "", false, nil
	}
	return version(attrs.Generation), true, nil
}

// Copy implements storage.Copier with a rewrite, which keeps the source's
// user metadata. IfMatch is a generation precondition on the source.
func (s *Store) Copy(ctx context.Context, src, dst string, opts *storage.PutOptions) (string, error) {
	if opts == nil {
		opts = &storage.PutOptions{}
	}
	from := s.object(src)
	if opts.IfMatch != "" {
		g, ok := generation(opts.IfMatch)
		if !ok {
			return "", preconditionFailed(src)
		}
		from = from.If(gcs.Conditions{GenerationMatch: g})
	}
	c := s.object(dst).CopierFrom(from)
	if opts.StorageClass != "" {
		// A rewrite given attributes for its destination takes them
		// instead of the source's: give it the source's metadata, read
		// at the generation it copies.
		a, err := do(ctx, from.Attrs)
		if err != nil {
			return "", err
		}
		c = s.object(dst).CopierFrom(from.Generation(a.Generation))
		c.ContentType, c.Metadata, c.StorageClass = a.ContentType, a.Metadata, opts.StorageClass
	}
	attrs, err := do(ctx, c.Run)
	if err != nil {
		return "", err
	}
	return version(attrs.Generation), nil
}

// Delete implements storage.Writer. Deleting a missing object is not an
// error.
func (s *Store) Delete(ctx context.Context, key string) error {
	_, err := do(ctx, func(ctx context.Context) (struct{}, error) { return struct{}{}, s.object(key).Delete(ctx) })
	if errors.Is(err, storage.ErrNotFound) {
		return nil
	}
	return err
}

// List implements storage.Lister. A throttled listing starts again.
func (s *Store) List(ctx context.Context, prefix string) ([]string, error) {
	q := &gcs.Query{Prefix: s.name(prefix)}
	if err := q.SetAttrSelection([]string{"Name"}); err != nil {
		return nil, err
	}
	return do(ctx, func(ctx context.Context) ([]string, error) {
		it := s.bucket.Retryer(gcs.WithPolicy(gcs.RetryNever)).Objects(ctx, q)
		var out []string
		for {
			attrs, err := it.Next()
			if errors.Is(err, iterator.Done) {
				return out, nil
			}
			if err != nil {
				return nil, err
			}
			out = append(out, strings.TrimPrefix(attrs.Name, s.name("")))
		}
	})
}

// LastModified implements storage.ModTimer: the object's update time.
func (s *Store) LastModified(ctx context.Context, key string) (time.Time, error) {
	attrs, err := do(ctx, s.object(key).Attrs)
	if err != nil {
		return time.Time{}, err
	}
	return attrs.Updated, nil
}

var (
	_ storage.Writer   = (*Store)(nil)
	_ storage.Lister   = (*Store)(nil)
	_ storage.Copier   = (*Store)(nil)
	_ storage.ModTimer = (*Store)(nil)
)

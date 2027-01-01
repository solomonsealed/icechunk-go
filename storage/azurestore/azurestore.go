// Package azurestore stores Icechunk repositories in Azure Blob Storage
// through Microsoft's Go SDK. The SDK stays in this module so that neither
// the root Icechunk module nor its Worker builds depend on it.
package azurestore

import (
	"bytes"
	"context"
	"crypto/tls"
	"errors"
	"fmt"
	"io"
	"math"
	"net"
	"net/http"
	"net/url"
	"runtime"
	"strings"
	"sync"
	"time"

	"github.com/Azure/azure-sdk-for-go/sdk/azcore"
	"github.com/Azure/azure-sdk-for-go/sdk/azcore/policy"
	"github.com/Azure/azure-sdk-for-go/sdk/azcore/streaming"
	"github.com/Azure/azure-sdk-for-go/sdk/azcore/to"
	"github.com/Azure/azure-sdk-for-go/sdk/azidentity"
	"github.com/Azure/azure-sdk-for-go/sdk/storage/azblob"
	"github.com/Azure/azure-sdk-for-go/sdk/storage/azblob/blob"
	"github.com/Azure/azure-sdk-for-go/sdk/storage/azblob/bloberror"
	"github.com/Azure/azure-sdk-for-go/sdk/storage/azblob/blockblob"
	"github.com/Azure/azure-sdk-for-go/sdk/storage/azblob/container"
	"github.com/solomonsealed/icechunk-go/storage"
)

// Config locates a repository and selects credentials, with the names of
// upstream's azure_storage. Set at most one of AccessKey, SASToken,
// BearerToken and Anonymous. With none, New uses DefaultAzureCredential,
// which can use environment, workload identity, managed identity or local
// Azure CLI credentials.
type Config struct {
	Account   string
	Container string
	// Prefix is the key prefix of the repository root within the container.
	Prefix string
	// Endpoint overrides https://{Account}.blob.core.windows.net. For
	// Azurite include the account in the path.
	Endpoint string

	AccessKey   string
	SASToken    string
	BearerToken string // A static access token, used until it expires.
	Anonymous   bool   // Public containers.
}

// Store is a repository in an Azure Blob Storage container. Blob ETags are
// the versions used for conditional reads, writes and copies.
type Store struct {
	container *container.Client
	prefix    string
}

// New returns a store for cfg. Requests use storage.Retry in place of the
// SDK retry policy. opts can configure the SDK transport and authentication
// audience, among other options.
func New(cfg Config, opts *azblob.ClientOptions) (*Store, error) {
	if cfg.Account == "" || cfg.Container == "" {
		return nil, errors.New("azurestore: account and container are required")
	}
	var n int
	for _, set := range []bool{cfg.AccessKey != "", cfg.SASToken != "", cfg.BearerToken != "", cfg.Anonymous} {
		if set {
			n++
		}
	}
	if n > 1 {
		return nil, errors.New("azurestore: set at most one of AccessKey, SASToken, BearerToken and Anonymous")
	}
	endpoint := cfg.Endpoint
	if endpoint == "" {
		endpoint = "https://" + cfg.Account + ".blob.core.windows.net"
	}
	u, err := url.Parse(endpoint)
	if err != nil || u.Hostname() == "" || (u.Scheme != "https" && u.Scheme != "http") || u.User != nil || u.RawQuery != "" || u.Fragment != "" {
		return nil, errors.New("azurestore: expected an HTTP or HTTPS endpoint without credentials, query or fragment")
	}
	options := azblob.ClientOptions{}
	if opts != nil {
		options = *opts
	}
	options.Retry.MaxRetries = -1
	if options.Transport == nil {
		options.Transport = defaultClient()
	}
	client, err := newClient(u, cfg, &options)
	if err != nil {
		return nil, fmt.Errorf("azurestore: %w", err)
	}
	return NewWithClient(client, cfg.Container, cfg.Prefix), nil
}

// defaultClient is set up as the SDK's own, except that it keeps 100 idle
// connections to a host and not 10: arrays read 16 chunks at a time.
var defaultClient = sync.OnceValue(func() *http.Client {
	t := &http.Transport{
		Proxy:                 http.ProxyFromEnvironment,
		ForceAttemptHTTP2:     true,
		HTTP2:                 &http.HTTP2Config{SendPingTimeout: 10 * time.Second, PingTimeout: 5 * time.Second},
		MaxIdleConnsPerHost:   100,
		IdleConnTimeout:       90 * time.Second,
		TLSHandshakeTimeout:   10 * time.Second,
		ExpectContinueTimeout: time.Second,
		TLSClientConfig:       &tls.Config{MinVersion: tls.VersionTLS12, Renegotiation: tls.RenegotiateFreelyAsClient},
	}
	if runtime.GOARCH != "wasm" { // with a dialer, net/http would not use fetch there
		t.DialContext = (&net.Dialer{Timeout: 30 * time.Second, KeepAlive: 30 * time.Second}).DialContext
	}
	return &http.Client{Transport: t}
})

func newClient(endpoint *url.URL, cfg Config, opts *azblob.ClientOptions) (*azblob.Client, error) {
	switch {
	case cfg.AccessKey != "":
		cred, err := azblob.NewSharedKeyCredential(cfg.Account, cfg.AccessKey)
		if err != nil {
			return nil, err
		}
		return azblob.NewClientWithSharedKeyCredential(endpoint.String(), cred, opts)
	case cfg.SASToken != "":
		// Preserve the token's query encoding, including the signature.
		endpoint.RawQuery = strings.TrimPrefix(cfg.SASToken, "?")
		return azblob.NewClientWithNoCredential(endpoint.String(), opts)
	case cfg.BearerToken != "":
		return azblob.NewClient(endpoint.String(), bearerToken(cfg.BearerToken), opts)
	case cfg.Anonymous:
		return azblob.NewClientWithNoCredential(endpoint.String(), opts)
	default:
		cred, err := azidentity.NewDefaultAzureCredential(nil)
		if err != nil {
			return nil, err
		}
		return azblob.NewClient(endpoint.String(), cred, opts)
	}
}

type bearerToken string

func (t bearerToken) GetToken(context.Context, policy.TokenRequestOptions) (azcore.AccessToken, error) {
	return azcore.AccessToken{Token: string(t)}, nil
}

// NewWithClient uses an existing SDK client, for example with a custom
// azcore.TokenCredential. Disable the client's own retries to use just
// those from storage.Retry, as New does.
func NewWithClient(client *azblob.Client, containerName, prefix string) *Store {
	return &Store{
		container: client.ServiceClient().NewContainerClient(containerName),
		prefix:    strings.Trim(prefix, "/"),
	}
}

func (s *Store) name(key string) string {
	if s.prefix == "" {
		return key
	}
	return s.prefix + "/" + key
}

func (s *Store) object(key string) *blob.Client {
	return s.container.NewBlobClient(s.name(key))
}

func do[T any](ctx context.Context, op func() (T, error)) (T, error) {
	v, err := storage.Retry(ctx, op, func(_ T, err error) bool { return throttled(err) })
	var response *azcore.ResponseError
	if !errors.As(err, &response) {
		var request *url.Error
		if errors.As(err, &request) {
			// A transport error's URL can contain the SAS signature.
			return v, fmt.Errorf("azurestore: %s: %w", request.Op, request.Err)
		}
		return v, err
	}
	switch {
	case response.StatusCode == http.StatusNotFound:
		err = fmt.Errorf("%w: %w", storage.ErrNotFound, err)
	case response.StatusCode == http.StatusPreconditionFailed,
		response.StatusCode == http.StatusConflict && response.ErrorCode == string(bloberror.BlobAlreadyExists):
		err = fmt.Errorf("%w: %w", storage.ErrPreconditionFailed, err)
	case throttled(err):
		err = fmt.Errorf("%w: %w", storage.ErrThrottled, err)
	}
	return v, fmt.Errorf("azurestore: %w", err)
}

func throttled(err error) bool {
	var e *azcore.ResponseError
	return errors.As(err, &e) && (e.StatusCode == 408 || e.StatusCode == 429 || e.StatusCode == 499 || e.StatusCode/100 == 5)
}

func matchETag(version string) *azcore.ETag {
	return to.Ptr(azcore.ETag(`"` + strings.Trim(strings.TrimPrefix(version, "W/"), `"`) + `"`))
}

var errNoETag = errors.New("azurestore: response has no ETag")

func version(etag *azcore.ETag) (string, error) {
	if etag == nil || *etag == "" {
		return "", errNoETag
	}
	return string(*etag), nil
}

// Get implements storage.Storage. Azure checks the ETag and modification
// time on the same request that reads the bytes.
func (s *Store) Get(ctx context.Context, key string, opts *storage.GetOptions) ([]byte, error) {
	obj, err := storage.ReadIfChanged(ctx, s, key, opts, s.get)
	return obj.Data, err
}

func (s *Store) get(ctx context.Context, key string, opts *storage.GetOptions, last storage.Object) (storage.Object, error) {
	obj := s.object(key)
	var download blob.DownloadStreamOptions
	if last.Version != "" {
		cond := &blob.ModifiedAccessConditions{IfNoneMatch: matchETag(last.Version)}
		download.AccessConditions = &blob.AccessConditions{ModifiedAccessConditions: cond}
	}
	if opts != nil && (opts.IfMatch != "" || !opts.IfUnmodifiedSince.IsZero()) {
		cond := &blob.ModifiedAccessConditions{}
		if opts.IfMatch != "" {
			cond.IfMatch = matchETag(opts.IfMatch)
		}
		if !opts.IfUnmodifiedSince.IsZero() {
			cond.IfUnmodifiedSince = to.Ptr(opts.IfUnmodifiedSince.UTC().Truncate(time.Second))
		}
		download.AccessConditions = &blob.AccessConditions{ModifiedAccessConditions: cond}
	}
	if opts != nil && opts.Range != nil {
		r := opts.Range
		if r.Offset < 0 || r.Length < 0 || r.Length > math.MaxInt64-r.Offset {
			return storage.Object{}, fmt.Errorf("azurestore: invalid range %+v", *r)
		}
		if r.Length == 0 {
			// In the SDK, Count: 0 requests every byte after Offset.
			attrs, err := do(ctx, func() (blob.GetPropertiesResponse, error) {
				return obj.GetProperties(ctx, &blob.GetPropertiesOptions{AccessConditions: download.AccessConditions})
			})
			if err != nil {
				return storage.Object{}, err
			}
			if attrs.ContentLength == nil || r.Offset > *attrs.ContentLength {
				return storage.Object{}, fmt.Errorf("azurestore: empty range offset %d outside the blob", r.Offset)
			}
			return storage.Object{Data: []byte{}}, nil
		}
		download.Range = blob.HTTPRange{Offset: r.Offset, Count: r.Length}
	}
	v, err := read(ctx, obj, &download)
	if err == nil && download.Range.Count > 0 && int64(len(v.data)) != download.Range.Count {
		return storage.Object{}, fmt.Errorf("azurestore: ranged read got %d bytes, want %d: %w", len(v.data), download.Range.Count, io.ErrUnexpectedEOF)
	}
	etag, _ := version(v.etag) // "" if there is none
	return storage.Object{Data: v.data, Version: etag}, err
}

type downloadResult struct {
	data []byte
	etag *azcore.ETag
}

func read(ctx context.Context, obj *blob.Client, opts *blob.DownloadStreamOptions) (downloadResult, error) {
	return do(ctx, func() (downloadResult, error) {
		r, err := obj.DownloadStream(ctx, opts)
		if err != nil {
			return downloadResult{}, err
		}
		if r.Body == nil { // the SDK reports 304 Not Modified without an error
			return downloadResult{}, storage.ErrNotModified
		}
		defer r.Body.Close()
		data, err := readAll(r.Body, r.ContentLength)
		if err != nil {
			return downloadResult{}, err
		}
		return downloadResult{data: data, etag: r.ETag}, nil
	})
}

// readAll reads body to its end, into memory of the size that Azure states.
func readAll(body io.Reader, size *int64) ([]byte, error) {
	if size == nil || *size < 0 || *size > 64<<20 {
		return io.ReadAll(body)
	}
	buf := bytes.NewBuffer(make([]byte, 0, *size+bytes.MinRead)) // with room to find the end
	_, err := buf.ReadFrom(body)
	return buf.Bytes(), err
}

// GetVersion implements storage.Writer, with the ETag from the read itself.
func (s *Store) GetVersion(ctx context.Context, key string) ([]byte, string, error) {
	obj, err := storage.ReadIfChanged(ctx, s, key, nil, s.get)
	if err != nil {
		return nil, "", err
	}
	if obj.Version == "" {
		return nil, "", errNoETag
	}
	return obj.Data, obj.Version, nil
}

// Put implements storage.Writer in one block-blob upload. StorageClass
// selects the Azure access tier. A write stamped with a write ID that
// lost its response can be recognized by reading the blob metadata back.
func (s *Store) Put(ctx context.Context, key string, data []byte, opts *storage.PutOptions) (string, error) {
	var upload blockblob.UploadOptions
	var writeID string
	if opts != nil {
		if opts.StorageClass != "" {
			upload.Tier = to.Ptr(blob.AccessTier(opts.StorageClass))
		}
		if len(opts.Metadata) > 0 {
			upload.Metadata = make(map[string]*string, len(opts.Metadata))
			for name, value := range opts.Metadata {
				upload.Metadata[name] = to.Ptr(value)
			}
		}
		var cond *blob.ModifiedAccessConditions
		if opts.IfNotExists {
			cond = &blob.ModifiedAccessConditions{IfNoneMatch: to.Ptr(azcore.ETagAny)}
		} else if opts.IfMatch != "" {
			cond = &blob.ModifiedAccessConditions{IfMatch: matchETag(opts.IfMatch)}
		}
		if cond != nil {
			upload.AccessConditions = &blob.AccessConditions{ModifiedAccessConditions: cond}
			writeID = opts.Metadata[storage.WriteIDMetadataKey]
		}
	}
	obj := s.container.NewBlockBlobClient(s.name(key))
	r, err := do(ctx, func() (blockblob.UploadResponse, error) {
		return obj.Upload(ctx, streaming.NopCloser(bytes.NewReader(data)), &upload)
	})
	if err != nil && writeID != "" && ctx.Err() == nil && !errors.Is(err, storage.ErrNotFound) {
		attrs, readErr := s.properties(ctx, key)
		if readErr != nil && !errors.Is(readErr, storage.ErrNotFound) {
			return "", fmt.Errorf("azurestore: reading back %q: %w", key, errors.Join(err, readErr))
		}
		for name, id := range attrs.Metadata {
			if strings.EqualFold(name, storage.WriteIDMetadataKey) && id != nil && *id == writeID {
				return version(attrs.ETag)
			}
		}
	}
	if errors.Is(err, storage.ErrNotFound) && opts != nil && opts.IfMatch != "" {
		if bloberror.HasCode(err, bloberror.BlobNotFound) {
			return "", fmt.Errorf("%w: %w", storage.ErrPreconditionFailed, err)
		}
	}
	if err != nil {
		return "", err
	}
	return version(r.ETag)
}

// Delete implements storage.Writer. Deleting a missing blob succeeds.
func (s *Store) Delete(ctx context.Context, key string) error {
	_, err := do(ctx, func() (blob.DeleteResponse, error) { return s.object(key).Delete(ctx, nil) })
	if errors.Is(err, storage.ErrNotFound) {
		return nil
	}
	return err
}

// List implements storage.Lister, retrying each page at its own marker.
func (s *Store) List(ctx context.Context, prefix string) ([]string, error) {
	opts := &container.ListBlobsFlatOptions{Prefix: to.Ptr(s.name(prefix))}
	var keys []string
	for {
		page, err := do(ctx, func() (container.ListBlobsFlatResponse, error) {
			// An SDK pager keeps the first error and cannot retry it.
			return s.container.NewListBlobsFlatPager(opts).NextPage(ctx)
		})
		if err != nil {
			return nil, err
		}
		for _, item := range page.Segment.BlobItems {
			keys = append(keys, strings.TrimPrefix(*item.Name, s.name("")))
		}
		if page.NextMarker == nil || *page.NextMarker == "" {
			return keys, nil
		}
		opts.Marker = page.NextMarker
	}
}

// LastModified implements storage.ModTimer using the blob's timestamp.
func (s *Store) LastModified(ctx context.Context, key string) (time.Time, error) {
	a, err := s.properties(ctx, key)
	if err != nil {
		return time.Time{}, err
	}
	if a.LastModified == nil {
		return time.Time{}, errors.New("azurestore: response has no Last-Modified")
	}
	return *a.LastModified, nil
}

func (s *Store) properties(ctx context.Context, key string) (blob.GetPropertiesResponse, error) {
	return do(ctx, func() (blob.GetPropertiesResponse, error) { return s.object(key).GetProperties(ctx, nil) })
}

// Copy implements storage.Copier. Azure preserves the source metadata and
// checks IfMatch on the source. Same-account copies normally finish in the
// start request. If Azure schedules the copy, Copy waits for that operation
// to finish, or for ctx to end.
func (s *Store) Copy(ctx context.Context, src, dst string, opts *storage.PutOptions) (string, error) {
	var copyOpts blob.StartCopyFromURLOptions
	if opts != nil && opts.IfMatch != "" {
		copyOpts.SourceModifiedAccessConditions = &blob.SourceModifiedAccessConditions{SourceIfMatch: matchETag(opts.IfMatch)}
	}
	if opts != nil && opts.StorageClass != "" {
		copyOpts.Tier = to.Ptr(blob.AccessTier(opts.StorageClass))
	}
	from, destination := s.object(src), s.object(dst)
	r, err := do(ctx, func() (blob.StartCopyFromURLResponse, error) {
		return destination.StartCopyFromURL(ctx, from.URL(), &copyOpts)
	})
	if err != nil {
		return "", err
	}
	if r.CopyStatus != nil && *r.CopyStatus == blob.CopyStatusTypeSuccess {
		return version(r.ETag)
	}
	if r.CopyID == nil || r.CopyStatus == nil || *r.CopyStatus != blob.CopyStatusTypePending {
		return "", errors.New("azurestore: copy did not start successfully")
	}
	tick := time.NewTicker(250 * time.Millisecond)
	defer tick.Stop()
	for {
		select {
		case <-ctx.Done():
			return "", ctx.Err()
		case <-tick.C:
		}
		a, err := s.properties(ctx, dst)
		if err != nil {
			return "", err
		}
		if a.CopyID == nil || *a.CopyID != *r.CopyID || a.CopyStatus == nil {
			return "", fmt.Errorf("%w: azurestore: destination changed during copy", storage.ErrPreconditionFailed)
		}
		switch *a.CopyStatus {
		case blob.CopyStatusTypeSuccess:
			return version(a.ETag)
		case blob.CopyStatusTypePending:
		default:
			return "", fmt.Errorf("azurestore: copy %s", *a.CopyStatus)
		}
	}
}

var (
	_ storage.Writer   = (*Store)(nil)
	_ storage.Lister   = (*Store)(nil)
	_ storage.Copier   = (*Store)(nil)
	_ storage.ModTimer = (*Store)(nil)
)

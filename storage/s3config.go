package storage

// S3Config describes a repository stored under a prefix of an
// S3-compatible bucket (AWS S3, Cloudflare R2's S3 API, MinIO, GCS
// interoperability, Tigris, ...). It is used by storage/httpstore.NewS3 and
// cfworker.NewS3.
type S3Config struct {
	Bucket string
	// Prefix is the key prefix of the repository root within the bucket.
	// The special value "/" reads repositories created at the bucket root by
	// Icechunk < 2.1, whose keys start with a slash (upstream's
	// legacy_rooted_keys layout).
	Prefix string
	// Region defaults to "us-east-1"; use "auto" for Cloudflare R2.
	Region string
	// Endpoint overrides the AWS endpoint, e.g.
	// "https://<account>.r2.cloudflarestorage.com" or "http://localhost:9000".
	// Custom endpoints are addressed path-style, unless the host name starts
	// with the bucket's name and a dot: the bucket is then taken to be part of
	// it ("https://bucket.s3.example.com"). ForcePathStyle prevents that.
	Endpoint string
	// ForcePathStyle addresses buckets path-style, as
	// s3.<region>.amazonaws.com/<bucket>. Buckets on AWS with a dot in their
	// name always are, since no certificate covers their host names.
	ForcePathStyle bool
	// Anonymous sends unsigned requests (public buckets). Requests are also
	// unsigned when AccessKeyID is empty.
	Anonymous       bool
	AccessKeyID     string
	SecretAccessKey string
	SessionToken    string
}

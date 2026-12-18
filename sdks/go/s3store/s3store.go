// Package s3store is an Amazon S3 (or S3-compatible) store for the pushq Go
// client's fallback (pushq.WithFallback). It satisfies pushq.Store without
// importing the pushq module, so the core client stays dependency-free.
//
//	st, err := s3store.New(ctx, "my-bucket", s3store.Options{Client: s3.NewFromConfig(cfg)})
//	pq := pushq.New(url, key, pushq.WithFallback(pushq.FallbackConfig{Store: st}))
//
// Records are kept at <prefix>pending/<key>.json and claims at
// <prefix>locks/<key>.lock. Claims use conditional writes (If-None-Match /
// If-Match); on a backend without them a claim always succeeds, and
// correctness then rests on pushq's task-id dedup.
package s3store

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"strings"
	"time"

	"github.com/aws/aws-sdk-go-v2/aws"
	"github.com/aws/aws-sdk-go-v2/config"
	"github.com/aws/aws-sdk-go-v2/service/s3"
	"github.com/aws/aws-sdk-go-v2/service/s3/types"
	"github.com/aws/smithy-go"
)

// API is the part of *s3.Client the store uses.
type API interface {
	PutObject(context.Context, *s3.PutObjectInput, ...func(*s3.Options)) (*s3.PutObjectOutput, error)
	GetObject(context.Context, *s3.GetObjectInput, ...func(*s3.Options)) (*s3.GetObjectOutput, error)
	DeleteObject(context.Context, *s3.DeleteObjectInput, ...func(*s3.Options)) (*s3.DeleteObjectOutput, error)
	ListObjectsV2(context.Context, *s3.ListObjectsV2Input, ...func(*s3.Options)) (*s3.ListObjectsV2Output, error)
}

// Options configure a Store.
type Options struct {
	// Client is the S3 client (an *s3.Client). Nil builds one from the
	// standard AWS credential and region chain (config.LoadDefaultConfig).
	Client API
	// Prefix is prepended to every object key (default "pushq/"; a missing
	// trailing "/" is added).
	Prefix string
	// SSE is the server-side encryption for written objects: "" (bucket
	// default), "AES256" or "aws:kms" (with KMSKeyID, or the AWS managed
	// key when empty).
	SSE      string
	KMSKeyID string
	// MaxRecords caps the number of records (0: unlimited). Checked with a
	// List on every Put of a new key.
	MaxRecords int
}

// Store is a pushq fallback store in an S3 bucket.
type Store struct {
	client     API
	bucket     string
	prefix     string
	sse        types.ServerSideEncryption
	kmsKeyID   string
	maxRecords int
	pageSize   int32 // ListObjectsV2 MaxKeys; 0 = server default (tests)
}

type storeFullError struct{}

func (storeFullError) Error() string   { return "s3store: fallback store is full" }
func (storeFullError) StoreFull() bool { return true }

// ErrStoreFull is returned (wrapped) by Put when MaxRecords is reached.
// pushq.IsStoreFull recognises it.
var ErrStoreFull error = storeFullError{}

// New returns a store in bucket.
func New(ctx context.Context, bucket string, opts Options) (*Store, error) {
	if bucket == "" {
		return nil, errors.New("s3store: bucket is required")
	}
	s := &Store{client: opts.Client, bucket: bucket, prefix: opts.Prefix, kmsKeyID: opts.KMSKeyID, maxRecords: opts.MaxRecords}
	if s.prefix == "" {
		s.prefix = "pushq/"
	}
	if !strings.HasSuffix(s.prefix, "/") {
		s.prefix += "/"
	}
	switch opts.SSE {
	case "":
	case "AES256":
		s.sse = types.ServerSideEncryptionAes256
	case "aws:kms":
		s.sse = types.ServerSideEncryptionAwsKms
	default:
		return nil, fmt.Errorf("s3store: unsupported SSE %q (want \"AES256\" or \"aws:kms\")", opts.SSE)
	}
	if opts.KMSKeyID != "" && s.sse != types.ServerSideEncryptionAwsKms {
		return nil, errors.New(`s3store: KMSKeyID needs SSE "aws:kms"`)
	}
	if s.client == nil {
		cfg, err := config.LoadDefaultConfig(ctx)
		if err != nil {
			return nil, fmt.Errorf("s3store: loading AWS config: %w", err)
		}
		s.client = s3.NewFromConfig(cfg)
	}
	return s, nil
}

func checkKey(key string) error {
	if key == "" || strings.ContainsAny(key, "/\\") || strings.HasPrefix(key, ".") {
		return fmt.Errorf("s3store: invalid key %q", key)
	}
	return nil
}

func (s *Store) recordKey(key string) string { return s.prefix + "pending/" + key + ".json" }
func (s *Store) lockKey(key string) string   { return s.prefix + "locks/" + key + ".lock" }

func (s *Store) putInput(objKey string, data []byte) *s3.PutObjectInput {
	in := &s3.PutObjectInput{
		Bucket:      aws.String(s.bucket),
		Key:         aws.String(objKey),
		Body:        bytes.NewReader(data),
		ContentType: aws.String("application/json"),
	}
	if s.sse != "" {
		in.ServerSideEncryption = s.sse
		if s.kmsKeyID != "" {
			in.SSEKMSKeyId = aws.String(s.kmsKeyID)
		}
	}
	return in
}

// Put creates or replaces a record. With MaxRecords set, a new key fails
// with ErrStoreFull once the limit is reached.
func (s *Store) Put(ctx context.Context, key string, data []byte) error {
	if err := checkKey(key); err != nil {
		return err
	}
	if s.maxRecords > 0 {
		keys, err := s.List(ctx)
		if err != nil {
			return err
		}
		exists := false
		for _, k := range keys {
			if k == key {
				exists = true
				break
			}
		}
		if !exists && len(keys) >= s.maxRecords {
			return fmt.Errorf("%w (%d records)", ErrStoreFull, len(keys))
		}
	}
	_, err := s.client.PutObject(ctx, s.putInput(s.recordKey(key), data))
	return err
}

// Get returns a record, or nil when it doesn't exist.
func (s *Store) Get(ctx context.Context, key string) ([]byte, error) {
	if err := checkKey(key); err != nil {
		return nil, err
	}
	obj, err := s.get(ctx, s.recordKey(key))
	return obj.data, err
}

// object is a fetched object; data is nil when it doesn't exist.
type object struct {
	data     []byte
	etag     string
	modified time.Time
}

// get reads an object.
func (s *Store) get(ctx context.Context, objKey string) (object, error) {
	out, err := s.client.GetObject(ctx, &s3.GetObjectInput{Bucket: aws.String(s.bucket), Key: aws.String(objKey)})
	if err != nil {
		var nsk *types.NoSuchKey
		if errors.As(err, &nsk) || httpStatus(err) == http.StatusNotFound {
			return object{}, nil
		}
		return object{}, err
	}
	defer out.Body.Close()
	data, err := io.ReadAll(out.Body)
	if err != nil {
		return object{}, err
	}
	if data == nil {
		data = []byte{}
	}
	return object{data: data, etag: aws.ToString(out.ETag), modified: aws.ToTime(out.LastModified)}, nil
}

// List returns every record key.
func (s *Store) List(ctx context.Context) ([]string, error) {
	pfx := s.prefix + "pending/"
	in := &s3.ListObjectsV2Input{Bucket: aws.String(s.bucket), Prefix: aws.String(pfx)}
	if s.pageSize > 0 {
		in.MaxKeys = aws.Int32(s.pageSize)
	}
	keys := []string{}
	p := s3.NewListObjectsV2Paginator(s.client, in)
	for p.HasMorePages() {
		page, err := p.NextPage(ctx)
		if err != nil {
			return nil, err
		}
		for _, o := range page.Contents {
			k := strings.TrimPrefix(aws.ToString(o.Key), pfx)
			if strings.HasSuffix(k, ".json") && !strings.Contains(k, "/") {
				keys = append(keys, strings.TrimSuffix(k, ".json"))
			}
		}
	}
	return keys, nil
}

// Delete removes a record and its lock (missing is fine).
func (s *Store) Delete(ctx context.Context, key string) error {
	if err := checkKey(key); err != nil {
		return err
	}
	for _, k := range []string{s.recordKey(key), s.lockKey(key)} {
		if _, err := s.client.DeleteObject(ctx, &s3.DeleteObjectInput{Bucket: aws.String(s.bucket), Key: aws.String(k)}); err != nil &&
			httpStatus(err) != http.StatusNotFound {
			return err
		}
	}
	return nil
}

type lockObject struct {
	Owner     string `json:"owner"`
	ExpiresAt string `json:"expires_at"`
}

// TryClaim creates the lock with If-None-Match: *. If a lock exists and has
// expired, it is replaced with If-Match on its ETag, so of two clients
// taking over the same lock only one wins.
func (s *Store) TryClaim(ctx context.Context, key, owner string, lease time.Duration) (bool, error) {
	if err := checkKey(key); err != nil {
		return false, err
	}
	data, err := json.Marshal(lockObject{Owner: owner, ExpiresAt: time.Now().Add(lease).UTC().Format("2006-01-02T15:04:05.999Z07:00")})
	if err != nil {
		return false, err
	}
	lk := s.lockKey(key)
	for try := 0; ; try++ {
		in := s.putInput(lk, data)
		in.IfNoneMatch = aws.String("*")
		_, err := s.client.PutObject(ctx, in)
		switch {
		case err == nil:
			return true, nil
		case conditionalUnsupported(err):
			return s.plainPut(ctx, lk, data)
		case !conflict(err):
			return false, err
		}
		cur, err := s.get(ctx, lk)
		if err != nil {
			return false, err
		}
		if cur.data == nil {
			if try == 0 {
				continue // released meanwhile: create it once more
			}
			return false, nil
		}
		// A lock that isn't valid JSON expires one lease after it was
		// written.
		exp := cur.modified.Add(lease)
		var l lockObject
		if json.Unmarshal(cur.data, &l) == nil {
			if t, err := time.Parse(time.RFC3339Nano, l.ExpiresAt); err == nil {
				exp = t
			}
		}
		if time.Now().Before(exp) {
			return false, nil
		}
		// Expired: take it over if nobody else did first.
		in = s.putInput(lk, data)
		in.IfMatch = aws.String(cur.etag)
		_, err = s.client.PutObject(ctx, in)
		switch {
		case err == nil:
			return true, nil
		case conditionalUnsupported(err):
			return s.plainPut(ctx, lk, data)
		case conflict(err) || httpStatus(err) == http.StatusNotFound:
			return false, nil
		default:
			return false, err
		}
	}
}

// plainPut writes the lock unconditionally, for backends without
// conditional writes.
func (s *Store) plainPut(ctx context.Context, lk string, data []byte) (bool, error) {
	if _, err := s.client.PutObject(ctx, s.putInput(lk, data)); err != nil {
		return false, err
	}
	return true, nil
}

// Release deletes the lock if owner holds it (best effort).
func (s *Store) Release(ctx context.Context, key, owner string) error {
	if err := checkKey(key); err != nil {
		return err
	}
	lk := s.lockKey(key)
	cur, err := s.get(ctx, lk)
	if err != nil || cur.data == nil {
		return err
	}
	var l lockObject
	if json.Unmarshal(cur.data, &l) != nil || l.Owner != owner {
		return nil
	}
	_, err = s.client.DeleteObject(ctx, &s3.DeleteObjectInput{Bucket: aws.String(s.bucket), Key: aws.String(lk)})
	if httpStatus(err) == http.StatusNotFound {
		return nil
	}
	return err
}

func httpStatus(err error) int {
	var re interface{ HTTPStatusCode() int }
	if errors.As(err, &re) {
		return re.HTTPStatusCode()
	}
	return 0
}

func apiCode(err error) string {
	var ae smithy.APIError
	if errors.As(err, &ae) {
		return ae.ErrorCode()
	}
	return ""
}

// conflict: a conditional write lost (412, or 409 for a concurrent
// conditional write in progress).
func conflict(err error) bool {
	st := httpStatus(err)
	return st == http.StatusPreconditionFailed || st == http.StatusConflict ||
		apiCode(err) == "PreconditionFailed" || apiCode(err) == "ConditionalRequestConflict"
}

// conditionalUnsupported: the backend rejected the conditional header.
func conditionalUnsupported(err error) bool {
	return httpStatus(err) == http.StatusNotImplemented || apiCode(err) == "NotImplemented" ||
		(httpStatus(err) == http.StatusBadRequest && apiCode(err) == "InvalidArgument")
}

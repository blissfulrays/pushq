// Package e2es3 runs the pushq fallback end-to-end scenarios with the S3
// store, against a real pushq server and an S3 endpoint. Skipped unless
// PUSHQ_BIN and PUSHQ_S3_ENDPOINT are set, e.g.
//
//	moto_server -p 5000 &
//	PUSHQ_BIN=/tmp/pushq PUSHQ_S3_ENDPOINT=http://127.0.0.1:5000 go test ./...
package e2es3

import (
	"context"
	"crypto/rand"
	"encoding/hex"
	"os"
	"testing"

	"github.com/aws/aws-sdk-go-v2/aws"
	"github.com/aws/aws-sdk-go-v2/service/s3"

	pushq "github.com/blissfulrays/pushq/sdks/go"
	"github.com/blissfulrays/pushq/sdks/go/internal/fallbacktest"
	"github.com/blissfulrays/pushq/sdks/go/s3store"
)

var _ pushq.Store = (*s3store.Store)(nil)

func newClient(ep string) *s3.Client {
	return s3.New(s3.Options{
		Region:       "us-east-1",
		BaseEndpoint: aws.String(ep),
		UsePathStyle: true,
		Credentials: aws.CredentialsProviderFunc(func(context.Context) (aws.Credentials, error) {
			return aws.Credentials{AccessKeyID: "test", SecretAccessKey: "test"}, nil
		}),
	})
}

func TestE2EFallbackS3Store(t *testing.T) {
	ep := os.Getenv("PUSHQ_S3_ENDPOINT")
	if ep == "" {
		t.Skip("PUSHQ_S3_ENDPOINT not set")
	}
	b := make([]byte, 6)
	rand.Read(b)
	bucket := "pushq-go-e2e-" + hex.EncodeToString(b)
	if _, err := newClient(ep).CreateBucket(context.Background(), &s3.CreateBucketInput{Bucket: aws.String(bucket)}); err != nil {
		t.Fatal(err)
	}
	fallbacktest.RunE2E(t, func(t *testing.T) func() pushq.Store {
		rand.Read(b)
		prefix := "t-" + hex.EncodeToString(b)
		return func() pushq.Store {
			// A client per store, as separate processes would have.
			st, err := s3store.New(context.Background(), bucket, s3store.Options{Client: newClient(ep), Prefix: prefix, SSE: "AES256"})
			if err != nil {
				t.Fatal(err)
			}
			return st
		}
	})
}

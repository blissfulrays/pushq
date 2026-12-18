package s3store

// Tests against an S3 emulator (moto) or S3 itself. Skipped unless
// PUSHQ_S3_ENDPOINT is set, e.g.
//
//	moto_server -p 5000 & PUSHQ_S3_ENDPOINT=http://127.0.0.1:5000 go test ./...

import (
	"context"
	"crypto/rand"
	"encoding/hex"
	"errors"
	"fmt"
	"os"
	"reflect"
	"sort"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/aws/aws-sdk-go-v2/aws"
	"github.com/aws/aws-sdk-go-v2/service/s3"
	"github.com/aws/smithy-go"
)

// pushqStore is pushq.Store, restated so this module needn't import pushq.
type pushqStore interface {
	Put(ctx context.Context, key string, data []byte) error
	Get(ctx context.Context, key string) ([]byte, error)
	List(ctx context.Context) ([]string, error)
	Delete(ctx context.Context, key string) error
	TryClaim(ctx context.Context, key, owner string, lease time.Duration) (bool, error)
	Release(ctx context.Context, key, owner string) error
}

var _ pushqStore = (*Store)(nil)

// testClient returns an S3 client for PUSHQ_S3_ENDPOINT and a fresh bucket.
func testClient(t *testing.T) (*s3.Client, string) {
	ep := os.Getenv("PUSHQ_S3_ENDPOINT")
	if ep == "" {
		t.Skip("PUSHQ_S3_ENDPOINT not set")
	}
	c := s3.New(s3.Options{
		Region:       "us-east-1",
		BaseEndpoint: aws.String(ep),
		UsePathStyle: true,
		Credentials: aws.CredentialsProviderFunc(func(context.Context) (aws.Credentials, error) {
			return aws.Credentials{AccessKeyID: "test", SecretAccessKey: "test"}, nil
		}),
	})
	b := make([]byte, 6)
	rand.Read(b)
	bucket := "pushq-go-" + hex.EncodeToString(b)
	if _, err := c.CreateBucket(context.Background(), &s3.CreateBucketInput{Bucket: aws.String(bucket)}); err != nil {
		t.Fatal(err)
	}
	return c, bucket
}

func TestStore(t *testing.T) {
	client, bucket := testClient(t)
	ctx := context.Background()
	st, err := New(ctx, bucket, Options{Client: client, Prefix: "app", SSE: "AES256"})
	if err != nil {
		t.Fatal(err)
	}
	if st.prefix != "app/" {
		t.Errorf("prefix = %q", st.prefix)
	}
	if got, err := st.Get(ctx, "nope"); got != nil || err != nil {
		t.Errorf("missing: %q %v", got, err)
	}
	for i := 0; i < 5; i++ {
		if err := st.Put(ctx, fmt.Sprintf("k%d", i), []byte(fmt.Sprintf(`{"i":%d}`, i))); err != nil {
			t.Fatal(err)
		}
	}
	if err := st.Put(ctx, "k1", []byte(`{"i":"one"}`)); err != nil {
		t.Fatal(err)
	}
	if got, err := st.Get(ctx, "k1"); string(got) != `{"i":"one"}` || err != nil {
		t.Errorf("get: %s %v", got, err)
	}
	head, err := client.HeadObject(ctx, &s3.HeadObjectInput{Bucket: aws.String(bucket), Key: aws.String("app/pending/k1.json")})
	if err != nil || aws.ToString(head.ContentType) != "application/json" || head.ServerSideEncryption != "AES256" {
		t.Errorf("head: %+v %v", head, err)
	}
	// Locks don't show up as records; pagination is followed.
	st.TryClaim(ctx, "k0", "a", time.Minute)
	st.pageSize = 2
	keys, err := st.List(ctx)
	sort.Strings(keys)
	if err != nil || !reflect.DeepEqual(keys, []string{"k0", "k1", "k2", "k3", "k4"}) {
		t.Errorf("list: %v %v", keys, err)
	}
	if err := st.Delete(ctx, "k0"); err != nil {
		t.Fatal(err)
	}
	if err := st.Delete(ctx, "k0"); err != nil {
		t.Errorf("delete missing: %v", err)
	}
	if got, _ := st.get(ctx, st.lockKey("k0")); got.data != nil {
		t.Error("lock not deleted with record")
	}
	if keys, _ := st.List(ctx); len(keys) != 4 {
		t.Errorf("after delete: %v", keys)
	}
	if err := st.Put(ctx, "../x", nil); err == nil {
		t.Error("bad key accepted")
	}
}

func TestClaims(t *testing.T) {
	client, bucket := testClient(t)
	ctx := context.Background()
	st, err := New(ctx, bucket, Options{Client: client})
	if err != nil {
		t.Fatal(err)
	}
	st.Put(ctx, "k", []byte("{}"))
	if ok, err := st.TryClaim(ctx, "k", "a", time.Minute); !ok || err != nil {
		t.Fatalf("claim: %v %v", ok, err)
	}
	if ok, err := st.TryClaim(ctx, "k", "b", time.Minute); ok || err != nil {
		t.Errorf("held lock claimed: %v %v", ok, err)
	}
	if ok, _ := st.TryClaim(ctx, "k", "a", time.Minute); ok {
		t.Error("held lock claimed again by its owner")
	}
	st.Release(ctx, "k", "b") // not the owner
	if ok, _ := st.TryClaim(ctx, "k", "b", time.Minute); ok {
		t.Error("released by non-owner")
	}
	if err := st.Release(ctx, "k", "a"); err != nil {
		t.Fatal(err)
	}
	if ok, _ := st.TryClaim(ctx, "k", "b", -time.Second); !ok { // expired at once
		t.Fatal("claim after release failed")
	}
	if ok, _ := st.TryClaim(ctx, "k", "c", time.Minute); !ok {
		t.Error("expired lock not taken over")
	}
	if ok, _ := st.TryClaim(ctx, "k", "d", time.Minute); ok {
		t.Error("taken-over lock claimed again")
	}

	// A lock that isn't JSON expires one lease after LastModified.
	st.Release(ctx, "k", "c")
	client.PutObject(ctx, &s3.PutObjectInput{Bucket: aws.String(bucket), Key: aws.String(st.lockKey("k")), Body: strings.NewReader("garbage")})
	if ok, _ := st.TryClaim(ctx, "k", "e", time.Minute); ok {
		t.Error("fresh non-JSON lock taken over")
	}
	if ok, _ := st.TryClaim(ctx, "k", "e", -time.Minute); !ok {
		t.Error("old non-JSON lock not taken over")
	}
	st.Release(ctx, "k", "e")

	// Racing takeovers of one expired lock: exactly one wins.
	st.TryClaim(ctx, "k", "old", -time.Second)
	var wins atomic.Int32
	var wg sync.WaitGroup
	for i := 0; i < 8; i++ {
		wg.Add(1)
		go func(i int) {
			defer wg.Done()
			if ok, err := st.TryClaim(ctx, "k", fmt.Sprint("r", i), time.Minute); ok {
				wins.Add(1)
			} else if err != nil {
				t.Error(err)
			}
		}(i)
	}
	wg.Wait()
	if wins.Load() != 1 {
		t.Errorf("%d takeovers won", wins.Load())
	}
}

func TestMaxRecords(t *testing.T) {
	client, bucket := testClient(t)
	ctx := context.Background()
	st, err := New(ctx, bucket, Options{Client: client, MaxRecords: 2})
	if err != nil {
		t.Fatal(err)
	}
	st.Put(ctx, "a", []byte("{}"))
	st.Put(ctx, "b", []byte("{}"))
	err = st.Put(ctx, "c", []byte("{}"))
	var sf interface{ StoreFull() bool }
	if !errors.Is(err, ErrStoreFull) || !errors.As(err, &sf) || !sf.StoreFull() {
		t.Errorf("err = %v", err)
	}
	if err := st.Put(ctx, "a", []byte(`{"x":1}`)); err != nil {
		t.Errorf("replace: %v", err)
	}
}

func TestOptions(t *testing.T) {
	ctx := context.Background()
	if _, err := New(ctx, "", Options{Client: &fakeAPI{}}); err == nil {
		t.Error("empty bucket accepted")
	}
	if _, err := New(ctx, "b", Options{Client: &fakeAPI{}, SSE: "rot13"}); err == nil {
		t.Error("bad SSE accepted")
	}
	if _, err := New(ctx, "b", Options{Client: &fakeAPI{}, KMSKeyID: "k"}); err == nil {
		t.Error("KMSKeyID without aws:kms accepted")
	}
	st, err := New(ctx, "b", Options{Client: &fakeAPI{}, SSE: "aws:kms", KMSKeyID: "key-1"})
	if err != nil || st.prefix != "pushq/" {
		t.Fatalf("%+v %v", st, err)
	}
	in := st.putInput("x", nil)
	if in.ServerSideEncryption != "aws:kms" || aws.ToString(in.SSEKMSKeyId) != "key-1" {
		t.Errorf("sse: %+v", in)
	}
}

// fakeAPI rejects conditional writes like a backend without them.
type fakeAPI struct {
	API
	mu   sync.Mutex
	puts int
}

func (f *fakeAPI) PutObject(_ context.Context, in *s3.PutObjectInput, _ ...func(*s3.Options)) (*s3.PutObjectOutput, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	if in.IfNoneMatch != nil || in.IfMatch != nil {
		return nil, &smithy.GenericAPIError{Code: "NotImplemented", Message: "conditional writes"}
	}
	if !strings.HasSuffix(aws.ToString(in.Key), ".lock") {
		return nil, errors.New("unexpected put")
	}
	f.puts++
	return &s3.PutObjectOutput{}, nil
}

func TestClaimWithoutConditionalWrites(t *testing.T) {
	f := &fakeAPI{}
	st, _ := New(context.Background(), "b", Options{Client: f})
	for i := 0; i < 2; i++ {
		if ok, err := st.TryClaim(context.Background(), "k", "a", time.Minute); !ok || err != nil {
			t.Fatalf("claim: %v %v", ok, err)
		}
	}
	if f.puts != 2 {
		t.Errorf("plain puts = %d", f.puts)
	}
}

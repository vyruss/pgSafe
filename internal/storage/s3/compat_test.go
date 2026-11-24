package s3_test

import (
	"bytes"
	"context"
	"encoding/xml"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"slices"
	"strings"
	"sync"
	"testing"

	"github.com/aws/aws-sdk-go-v2/aws"
	awsconfig "github.com/aws/aws-sdk-go-v2/config"
	"github.com/aws/aws-sdk-go-v2/credentials"
	awss3 "github.com/aws/aws-sdk-go-v2/service/s3"

	"github.com/vyruss/pgsafe/internal/storage/s3"
)

// TestS3PutOmitsAWSChecksumExtensions sends a Put through the real
// SDK against an httptest server and asserts the request does NOT
// carry the AWS-only checksum negotiation headers that some
// S3-compatibles reject (Linode Object Storage, older MinIO,
// some-GCS-interop). Catches an SDK upgrade that flips the default
// of either RequestChecksumCalculation or ResponseChecksumValidation
// past the unit-test pin in cmd/pgsafe/s3_client_test.go.
//
// What we look for on the wire:
//
//   - x-amz-sdk-checksum-algorithm header (request)
//   - aws-chunked Content-Encoding (request, indicates trailing CRC32)
//   - x-amz-trailer header (request)
//   - x-amz-checksum-mode header (request, asks server for response checksum)
func TestS3PutOmitsAWSChecksumExtensions(t *testing.T) {
	t.Parallel()
	stub := newS3CaptureStub(t)
	defer stub.Close()

	client := newCompatTestClient(t, stub.URL)
	b, err := s3.New(s3.Options{
		Client: client,
		Bucket: "pgsafe-compat",
		Prefix: "",
	})
	if err != nil {
		t.Fatalf("s3.New: %v", err)
	}
	w, err := b.Put(context.Background(), "hello")
	if err != nil {
		t.Fatalf("Put: %v", err)
	}
	if _, err := w.Write([]byte("world")); err != nil {
		t.Fatalf("Write: %v", err)
	}
	_ = w.Close()

	bad := []string{
		"X-Amz-Sdk-Checksum-Algorithm",
		"X-Amz-Trailer",
		"X-Amz-Checksum-Mode",
	}
	for _, req := range stub.requests() {
		for _, h := range bad {
			if v := req.Header.Get(h); v != "" {
				t.Errorf("request %s %s carried %s=%q (AWS-only extension; rejected by some S3-compatibles)",
					req.Method, req.URL.Path, h, v)
			}
		}
		// aws-chunked indicates trailing-CRC32 framing — incompatible
		// with WhenRequired semantics.
		if ce := req.Header.Get("Content-Encoding"); strings.Contains(ce, "aws-chunked") {
			t.Errorf("request %s %s used aws-chunked encoding (trailing checksum framing)",
				req.Method, req.URL.Path)
		}
	}
}

// TestS3DeleteManySendsOneRequestPer1000Keys: 2,500 paths go out as
// three DeleteObjects requests of 1,000, 1,000 and 500 keys, in order,
// each key under the storage prefix, in quiet mode.
func TestS3DeleteManySendsOneRequestPer1000Keys(t *testing.T) {
	t.Parallel()
	stub := newDeleteObjectsStub(t, emptyDeleteResult)
	b := newDeleteTestBackend(t, stub.URL)

	paths := make([]string, 2500)
	for i := range paths {
		paths[i] = fmt.Sprintf("wal/00000001/%024X", i)
	}
	if err := b.DeleteMany(context.Background(), paths); err != nil {
		t.Fatalf("DeleteMany: %v", err)
	}

	reqs := stub.batches()
	if len(reqs) != 3 {
		t.Fatalf("DeleteObjects requests = %d, want 3", len(reqs))
	}
	var sent []string
	for i, want := range []int{1000, 1000, 500} {
		if got := len(reqs[i].Objects); got != want {
			t.Errorf("request %d has %d keys, want %d", i, got, want)
		}
		if !reqs[i].Quiet {
			t.Errorf("request %d is not in quiet mode", i)
		}
		for _, o := range reqs[i].Objects {
			sent = append(sent, o.Key)
		}
	}
	for i, p := range paths {
		if sent[i] != "pfx/"+p {
			t.Fatalf("key %d = %q, want %q", i, sent[i], "pfx/"+p)
		}
	}
}

func TestS3DeleteManyWithNoPathsSendsNothing(t *testing.T) {
	t.Parallel()
	stub := newDeleteObjectsStub(t, emptyDeleteResult)
	b := newDeleteTestBackend(t, stub.URL)
	if err := b.DeleteMany(context.Background(), nil); err != nil {
		t.Fatalf("DeleteMany: %v", err)
	}
	if n := len(stub.batches()); n != 0 {
		t.Errorf("DeleteObjects requests = %d, want 0", n)
	}
}

// TestS3DeleteManyReturnsPerKeyFailures: a 200 response listing failed
// keys is an error naming the storage-relative path and the S3 code.
func TestS3DeleteManyReturnsPerKeyFailures(t *testing.T) {
	t.Parallel()
	stub := newDeleteObjectsStub(t, `<?xml version="1.0" encoding="UTF-8"?>
<DeleteResult xmlns="http://s3.amazonaws.com/doc/2006-03-01/"><Error><Key>pfx/b</Key><Code>AccessDenied</Code><Message>Access Denied</Message></Error></DeleteResult>`)
	b := newDeleteTestBackend(t, stub.URL)
	err := b.DeleteMany(context.Background(), []string{"a", "b"})
	if err == nil {
		t.Fatal("DeleteMany returned nil; want the per-key failure")
	}
	for _, want := range []string{`"b"`, "AccessDenied"} {
		if !strings.Contains(err.Error(), want) {
			t.Errorf("error %q does not mention %s", err, want)
		}
	}
}

const emptyDeleteResult = `<?xml version="1.0" encoding="UTF-8"?>
<DeleteResult xmlns="http://s3.amazonaws.com/doc/2006-03-01/"></DeleteResult>`

// deleteRequest is the XML body of one DeleteObjects request.
type deleteRequest struct {
	Objects []struct {
		Key string `xml:"Key"`
	} `xml:"Object"`
	Quiet bool `xml:"Quiet"`
}

// deleteObjectsStub answers POST ?delete with a fixed DeleteResult body
// and records each parsed request.
type deleteObjectsStub struct {
	*httptest.Server
	mu   sync.Mutex
	reqs []deleteRequest
}

func newDeleteObjectsStub(t *testing.T, result string) *deleteObjectsStub {
	t.Helper()
	s := &deleteObjectsStub{}
	s.Server = httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.Method != http.MethodPost || !r.URL.Query().Has("delete") {
			t.Errorf("unexpected request %s %s", r.Method, r.URL)
			w.WriteHeader(http.StatusBadRequest)
			return
		}
		var req deleteRequest
		if err := xml.NewDecoder(r.Body).Decode(&req); err != nil {
			t.Errorf("decode DeleteObjects body: %v", err)
		}
		s.mu.Lock()
		s.reqs = append(s.reqs, req)
		s.mu.Unlock()
		w.Header().Set("Content-Type", "application/xml")
		_, _ = io.WriteString(w, result)
	}))
	t.Cleanup(s.Close)
	return s
}

func (s *deleteObjectsStub) batches() []deleteRequest {
	s.mu.Lock()
	defer s.mu.Unlock()
	return slices.Clone(s.reqs)
}

func newDeleteTestBackend(t *testing.T, endpoint string) *s3.Backend {
	t.Helper()
	b, err := s3.New(s3.Options{Client: newCompatTestClient(t, endpoint), Bucket: "pgsafe-compat", Prefix: "pfx"})
	if err != nil {
		t.Fatalf("s3.New: %v", err)
	}
	return b
}

// s3CaptureStub is an httptest.Server that records every incoming
// request (headers + body) and replies with a benign 200 so the SDK
// doesn't retry/error in ways that hide the original request shape.
type s3CaptureStub struct {
	*httptest.Server
	mu   sync.Mutex
	reqs []*http.Request
}

func newS3CaptureStub(t *testing.T) *s3CaptureStub {
	t.Helper()
	s := &s3CaptureStub{}
	s.Server = httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		body, _ := io.ReadAll(r.Body)
		_ = r.Body.Close()
		// Re-attach the body in case anything inspects it after we record.
		r.Body = io.NopCloser(bytes.NewReader(body))
		s.mu.Lock()
		s.reqs = append(s.reqs, r)
		s.mu.Unlock()
		// Reply that the bucket exists for HeadBucket (Open's probe)
		// and that PutObject/HeadObject succeed.
		w.WriteHeader(http.StatusOK)
	}))
	return s
}

func (s *s3CaptureStub) requests() []*http.Request {
	s.mu.Lock()
	defer s.mu.Unlock()
	out := make([]*http.Request, len(s.reqs))
	copy(out, s.reqs)
	return out
}

// newCompatTestClient builds an S3 client wired at the stub server,
// applying the SAME compat-default knobs the production
// newS3Client helper does. Mirrors cmd/pgsafe/s3_client.go's option
// choices; if the production helper changes its defaults this test
// must update too (and that's the point — drift surfaces as test
// failures, not silent regression in production).
func newCompatTestClient(t *testing.T, endpoint string) *awss3.Client {
	t.Helper()
	cfg, err := awsconfig.LoadDefaultConfig(context.Background(),
		awsconfig.WithRegion("us-east-1"),
		awsconfig.WithCredentialsProvider(credentials.NewStaticCredentialsProvider("AKIAEXAMPLE", "secretEXAMPLE", "")),
	)
	if err != nil {
		t.Fatalf("LoadDefaultConfig: %v", err)
	}
	return awss3.NewFromConfig(cfg, func(o *awss3.Options) {
		o.BaseEndpoint = &endpoint
		o.UsePathStyle = true
		o.RequestChecksumCalculation = aws.RequestChecksumCalculationWhenRequired
		o.ResponseChecksumValidation = aws.ResponseChecksumValidationWhenRequired
	})
}

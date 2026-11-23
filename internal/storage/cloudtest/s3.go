package cloudtest

import (
	"context"
	"fmt"
	"testing"
	"time"

	"github.com/aws/aws-sdk-go-v2/aws"
	"github.com/aws/aws-sdk-go-v2/credentials"
	"github.com/aws/aws-sdk-go-v2/service/s3"
	"github.com/testcontainers/testcontainers-go"
	"github.com/testcontainers/testcontainers-go/wait"
)

// S3Endpoint carries the connection details for the spun-up RustFS container.
// RustFS speaks the S3 protocol, so the production S3 driver (which uses
// aws-sdk-go-v2/service/s3) talks to this without changes — the operator
// only sees a different endpoint URL.
type S3Endpoint struct {
	URL       string // http://host:port (no path)
	AccessKey string
	SecretKey string
	Region    string // arbitrary; RustFS accepts anything but the SDK requires a value
	Bucket    string // pre-created
}

// StartS3 launches a RustFS container, creates a fresh bucket, and returns
// the endpoint. The container terminates when the test ends.
func StartS3(t *testing.T) S3Endpoint {
	t.Helper()
	ctx := context.Background()

	const containerPort = "9000/tcp"
	ep := S3Endpoint{ //nolint:gosec // throwaway credentials for a local test container
		AccessKey: "pgsafe-test-access",
		SecretKey: "pgsafe-test-secret",
		Region:    "us-east-1",
		Bucket:    "pgsafe-test",
	}
	c, err := testcontainers.GenericContainer(ctx, testcontainers.GenericContainerRequest{
		ContainerRequest: testcontainers.ContainerRequest{
			Image:        "rustfs/rustfs:1.0.6",
			ExposedPorts: []string{containerPort},
			Env: map[string]string{
				"RUSTFS_ACCESS_KEY": ep.AccessKey,
				"RUSTFS_SECRET_KEY": ep.SecretKey,
			},
			WaitingFor: wait.ForHTTP("/health/ready").WithPort(containerPort).
				WithStartupTimeout(60 * time.Second),
		},
		Started: true,
	})
	if err != nil {
		t.Fatalf("rustfs start: %v", err)
	}
	t.Cleanup(func() { _ = c.Terminate(context.Background()) })

	host, err := c.Host(ctx)
	if err != nil {
		t.Fatalf("Host: %v", err)
	}
	port, err := c.MappedPort(ctx, containerPort)
	if err != nil {
		t.Fatalf("MappedPort: %v", err)
	}
	ep.URL = fmt.Sprintf("http://%s:%s", host, port.Port())

	// Pre-create the bucket so tests don't have to.
	client := NewS3Client(ep)
	if _, err := client.CreateBucket(ctx, &s3.CreateBucketInput{
		Bucket: aws.String(ep.Bucket),
	}); err != nil {
		t.Fatalf("CreateBucket: %v", err)
	}

	return ep
}

// NewS3Client returns a path-style S3 client wired to the given emulator
// endpoint. Path-style is required because the emulator has no
// virtual-host DNS.
func NewS3Client(ep S3Endpoint) *s3.Client {
	return s3.NewFromConfig(aws.Config{
		Region: ep.Region,
		Credentials: credentials.NewStaticCredentialsProvider(
			ep.AccessKey, ep.SecretKey, "",
		),
	}, func(o *s3.Options) {
		o.BaseEndpoint = aws.String(ep.URL)
		o.UsePathStyle = true
	})
}

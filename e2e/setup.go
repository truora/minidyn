package e2e

import (
	"context"
	"errors"
	"fmt"
	"net"
	"net/http"
	"net/http/httptest"
	"os"
	"os/exec"
	"sync"
	"testing"
	"time"

	"github.com/aws/aws-sdk-go-v2/aws"
	"github.com/aws/aws-sdk-go-v2/config"
	"github.com/aws/aws-sdk-go-v2/credentials"
	"github.com/aws/aws-sdk-go-v2/service/dynamodb"
	"github.com/aws/smithy-go"
	"github.com/aws/smithy-go/logging"
	"github.com/stretchr/testify/require"
	"github.com/testcontainers/testcontainers-go"
	"github.com/testcontainers/testcontainers-go/wait"
	"github.com/truora/minidyn/server"
)

// dynamoDBLocalImage is pinned by digest, so a new upstream release cannot change the parity
// reference under a CI run (#341). It is the multi-arch index of the 3.3.2 image that
// amazon/dynamodb-local:latest pointed to when it was pinned. To move to a newer Local, pull
// it, check the suite against it, and replace the digest.
const dynamoDBLocalImage = "amazon/dynamodb-local@sha256:6ada631ec7aa5fc83446855eb17233e3dad184fec47477e8140c6c569cfe0c86"

// setupMinidynEndpoint starts an httptest.Server with server.NewServer and returns its URL.
func setupMinidynEndpoint(t *testing.T) string {
	t.Helper()

	srv := server.NewServer()
	srv.SetIndexActivationDelay(5 * time.Millisecond)
	ts := httptest.NewServer(srv)
	t.Cleanup(ts.Close)

	return ts.URL
}

// localEndpointEnv lets a child test process (see runKnownIssue) reuse the parent's
// DynamoDB Local container instead of starting another one.
const localEndpointEnv = "MINIDYN_E2E_LOCAL_ENDPOINT"

// childEnv marks the child process that executes a known-issue case for real (see
// RunE2EKnown in known_issue_test.go). It lives here because setup.go is not a test file.
const childEnv = "MINIDYN_E2E_KNOWN_CHILD"

var (
	localOnce      sync.Once
	localEndpoint  string
	localStartErr  error
	localContainer testcontainers.Container
)

// sharedDynamoDBLocalEndpoint returns the endpoint of a DynamoDB Local container that is
// started once per test process and reused by every parity test. Starting a container per
// subtest dominated the suite's runtime. The container is stopped by TestMain through
// terminateSharedDynamoDBLocal (testcontainers' reaper is the fallback if the process dies).
func sharedDynamoDBLocalEndpoint(t *testing.T) string {
	t.Helper()

	// Only a known-issue child process reuses its parent's container; a stale value exported
	// in a developer's shell is ignored.
	if ep := os.Getenv(localEndpointEnv); ep != "" && os.Getenv(childEnv) != "" {
		return ep
	}

	skipIfDockerUnavailable(t)

	localOnce.Do(func() {
		ctx := context.Background()

		ctr, err := testcontainers.Run(ctx, dynamoDBLocalImage,
			testcontainers.WithExposedPorts("8000/tcp"),
			testcontainers.WithWaitStrategy(
				wait.ForListeningPort("8000/tcp").WithStartupTimeout(2*time.Minute),
			),
		)
		if err != nil {
			localStartErr = err

			return
		}

		localContainer = ctr

		host, err := ctr.Host(ctx)
		if err != nil {
			localStartErr = err

			return
		}

		mapped, err := ctr.MappedPort(ctx, "8000")
		if err != nil {
			localStartErr = err

			return
		}

		localEndpoint = fmt.Sprintf("http://%s:%s", host, mapped.Port())

		// Child processes spawned for known-issue checks inherit this.
		_ = os.Setenv(localEndpointEnv, localEndpoint)
	})

	require.NoError(t, localStartErr, "start dynamodb-local")

	return localEndpoint
}

// terminateSharedDynamoDBLocal stops the shared container, if this process started one.
func terminateSharedDynamoDBLocal() {
	if localContainer == nil {
		return
	}

	if err := testcontainers.TerminateContainer(localContainer); err != nil {
		fmt.Fprintf(os.Stderr, "terminate dynamodb-local: %v\n", err)
	}
}

// setupDynamoDBLocalEndpoint returns the shared DynamoDB Local endpoint with all tables
// removed, so each test starts from an empty database like a fresh container.
func setupDynamoDBLocalEndpoint(t *testing.T) string {
	t.Helper()

	endpoint := sharedDynamoDBLocalEndpoint(t)
	client := newSDKClient(t, endpoint)

	dropAllTables(t, client)
	t.Cleanup(func() { dropAllTables(t, client) })

	return endpoint
}

// dropAllTables deletes every table in the database behind client.
func dropAllTables(t *testing.T, client *dynamodb.Client) {
	t.Helper()

	ctx := context.Background()

	for {
		out, err := client.ListTables(ctx, &dynamodb.ListTablesInput{})
		require.NoError(t, err)

		if len(out.TableNames) == 0 {
			return
		}

		for _, name := range out.TableNames {
			// a test may leave a table with deletion protection, which DeleteTable refuses
			described, err := client.DescribeTable(ctx, &dynamodb.DescribeTableInput{TableName: aws.String(name)})
			require.NoError(t, err, "describe table %q", name)

			if aws.ToBool(described.Table.DeletionProtectionEnabled) {
				_, err = client.UpdateTable(ctx, &dynamodb.UpdateTableInput{TableName: aws.String(name), DeletionProtectionEnabled: aws.Bool(false)})
				require.NoError(t, err, "unprotect table %q", name)
			}

			deleteTableRetrying(ctx, t, client, name)
		}
	}
}

// deleteTableRetrying deletes a table, retrying a few times when DynamoDB Local answers with an
// InternalFailure (HTTP 500). Local has twice done so in CI (runs 47685889907 and 47877239056);
// the cause was not reproduced locally, so the retry is a defensive measure. A retry that finds
// the table gone counts as deleted: the failed attempt may have succeeded.
func deleteTableRetrying(ctx context.Context, t *testing.T, client *dynamodb.Client, name string) {
	t.Helper()

	const attempts = 5

	var err error

	for attempt := 0; attempt < attempts; attempt++ {
		_, err = client.DeleteTable(ctx, &dynamodb.DeleteTableInput{TableName: aws.String(name)})
		if err == nil {
			return
		}

		var apiErr smithy.APIError
		if !errors.As(err, &apiErr) {
			break
		}

		if attempt > 0 && apiErr.ErrorCode() == "ResourceNotFoundException" {
			return
		}

		if apiErr.ErrorCode() != "InternalFailure" {
			break
		}

		if attempt == attempts-1 {
			break
		}

		t.Logf("delete table %q: attempt %d got %v, retrying", name, attempt+1, err)
		time.Sleep(time.Duration(attempt+1) * 100 * time.Millisecond)
	}

	require.NoError(t, err, "delete table %q", name)
}

func newSDKClient(t *testing.T, baseURL string) *dynamodb.Client {
	t.Helper()

	return newWrappedSDKClient(t, baseURL, nil)
}

// newWrappedSDKClient is newSDKClient with the HTTP transport wrapped by wrap (if non-nil),
// which lets parity tests record raw responses.
func newWrappedSDKClient(t *testing.T, baseURL string, wrap func(http.RoundTripper) http.RoundTripper) *dynamodb.Client {
	t.Helper()

	ctx := context.Background()

	base := &http.Transport{
		DisableCompression:  true,
		MaxIdleConns:        1,
		MaxIdleConnsPerHost: 1,
		// Close an idle connection well before Local could, so a reused one is never stale:
		// the SDK does not retry, and its requests cannot be replayed.
		IdleConnTimeout: time.Second,
		DialContext: (&net.Dialer{
			Timeout:   5 * time.Second,
			KeepAlive: 5 * time.Second,
		}).DialContext,
	}
	// Each subtest builds its own clients, so close their idle connections when it ends instead of
	// leaving them to the timeout. Cleanups run last in, first out: the dropAllTables cleanup of
	// setupDynamoDBLocalEndpoint, registered after this client, still reuses the connection.
	t.Cleanup(base.CloseIdleConnections)

	var transport http.RoundTripper = base
	if wrap != nil {
		transport = wrap(transport)
	}

	httpClient := &http.Client{Transport: transport}

	cfg, err := config.LoadDefaultConfig(ctx,
		config.WithRegion("us-east-1"),
		config.WithHTTPClient(httpClient),
		config.WithLogger(logging.Nop{}),
		config.WithClientLogMode(0),
		config.WithCredentialsProvider(credentials.StaticCredentialsProvider{
			Value: aws.Credentials{
				AccessKeyID:     "test",
				SecretAccessKey: "test",
				SessionToken:    "test",
				Source:          "test",
			},
		}),
		config.WithRetryer(func() aws.Retryer { return aws.NopRetryer{} }),
	)
	require.NoError(t, err)

	return dynamodb.NewFromConfig(cfg, func(o *dynamodb.Options) {
		o.BaseEndpoint = aws.String(baseURL)
	})
}

// requireDockerEnv makes a missing Docker fail the parity tests instead of skipping them.
// tools/run-e2e sets it to 1: a parity run that skipped every comparison must not look green.
// A plain go test run (without it) still skips, so unit runs work without Docker.
const requireDockerEnv = "MINIDYN_E2E_REQUIRE_DOCKER"

func skipIfDockerUnavailable(t testing.TB) {
	t.Helper()

	cmd := exec.Command("docker", "info")
	cmd.Stdout = nil

	cmd.Stderr = nil
	if err := cmd.Run(); err != nil {
		if os.Getenv(requireDockerEnv) == "1" {
			t.Fatalf("docker unavailable (needed for DynamoDB Local): %v; start Docker, or set %s=0 to skip the comparisons", err, requireDockerEnv)

			return
		}

		t.Skipf("docker unavailable (needed for DynamoDB Local): %v", err)
	}
}

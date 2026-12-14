package server

import (
	"context"
	"testing"

	"github.com/aws/aws-sdk-go-v2/aws"
	"github.com/stretchr/testify/require"
)

// NewServer builds the client its handlers call. A server with none would fail on its first
// request, and a test that reaches it through the handler fails the whole test binary with a panic,
// so this one checks the client first and answers one call in process.
func TestNewServerBuildsTheClientItsHandlersCall(t *testing.T) {
	srv := NewServer()
	require.NotNil(t, srv.client)

	listed, err := srv.client.ListTables(context.Background(), &ListTablesInput{Limit: aws.Int32(1)})
	require.NoError(t, err)
	require.Empty(t, listed.TableNames)
}

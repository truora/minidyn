package client

import (
	"context"
	"testing"
	"time"

	"github.com/aws/aws-sdk-go-v2/aws"
	"github.com/aws/aws-sdk-go-v2/service/dynamodb"
	dynamodbtypes "github.com/aws/aws-sdk-go-v2/service/dynamodb/types"
	"github.com/stretchr/testify/require"
	"github.com/truora/minidyn/core"
)

// tokenClock is a clock the test moves by hand.
type tokenClock struct{ now time.Time }

func (c *tokenClock) Now() time.Time { return c.now }

func newTokenClient(t *testing.T) (*Client, *tokenClock) {
	t.Helper()

	client := NewClient()
	require.NoError(t, ensurePokemonTable(client))

	clock := &tokenClock{now: time.Date(2026, 12, 4, 10, 0, 0, 0, time.UTC)}
	SetClientRequestTokenClock(client, clock.Now)

	return client, clock
}

func tokenInput(token string, items ...dynamodbtypes.TransactWriteItem) *dynamodb.TransactWriteItemsInput {
	return &dynamodb.TransactWriteItemsInput{ClientRequestToken: aws.String(token), TransactItems: items}
}

func requireIdempotentMismatch(t *testing.T, err error) {
	t.Helper()

	var mismatch *dynamodbtypes.IdempotentParameterMismatchException

	require.ErrorAs(t, err, &mismatch)
	// real DynamoDB's text (#470); DynamoDB Local's is empty (e2e/README.md)
	require.Equal(t, "Specified idempotent token was used with different request parameters within the idempotency window",
		core.CancellationReasonMessage(errString(aws.ToString(mismatch.Message))))
}

type errString string

func (e errString) Error() string { return string(e) }

func TestSetClientRequestTokenClockNilRestoresTheWallClock(t *testing.T) {
	client := NewClient()
	require.NoError(t, ensurePokemonTable(client))

	SetClientRequestTokenClock(client, func() time.Time { return time.Unix(0, 0) })
	SetClientRequestTokenClock(client, nil)

	ctx := context.Background()
	_, err := client.TransactWriteItems(ctx, tokenInput("tok", putTransactItem(tableName, "001")))
	require.NoError(t, err)

	// With the wall clock the token is live now; with the 1970 clock it would have expired.
	_, err = client.TransactWriteItems(ctx, tokenInput("tok", putTransactItem(tableName, "002")))
	requireIdempotentMismatch(t, err)

	require.Panics(t, func() { SetClientRequestTokenClock(nil, nil) })
}

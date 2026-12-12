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
	// DynamoDB Local answers it with an empty message (e2e/README.md).
	require.Empty(t, core.CancellationReasonMessage(errString(aws.ToString(mismatch.Message))))
}

type errString string

func (e errString) Error() string { return string(e) }

func pokemonExists(t *testing.T, client *Client, id string) bool {
	t.Helper()

	out, err := client.GetItem(context.Background(), &dynamodb.GetItemInput{TableName: aws.String(tableName), Key: keyID(id)})
	require.NoError(t, err)

	return len(out.Item) > 0
}

// A token that is repeated with the same parameters returns success and does not apply the
// writes again (#345).
func TestTransactWriteItemsClientRequestTokenReplays(t *testing.T) {
	client, _ := newTokenClient(t)
	ctx := context.Background()

	_, err := client.TransactWriteItems(ctx, tokenInput("tok", putTransactItem(tableName, "001")))
	require.NoError(t, err)

	_, err = client.DeleteItem(ctx, &dynamodb.DeleteItemInput{TableName: aws.String(tableName), Key: keyID("001")})
	require.NoError(t, err)

	_, err = client.TransactWriteItems(ctx, tokenInput("tok", putTransactItem(tableName, "001")))
	require.NoError(t, err)
	require.False(t, pokemonExists(t, client, "001"), "the repeat must not write the item again")
}

func TestTransactWriteItemsClientRequestTokenMismatch(t *testing.T) {
	client, _ := newTokenClient(t)
	ctx := context.Background()

	_, err := client.TransactWriteItems(ctx, tokenInput("tok", putTransactItem(tableName, "001")))
	require.NoError(t, err)

	t.Run("OtherItem", func(t *testing.T) {
		_, err := client.TransactWriteItems(ctx, tokenInput("tok", putTransactItem(tableName, "002")))

		requireIdempotentMismatch(t, err)
		require.False(t, pokemonExists(t, client, "002"))
	})

	t.Run("MoreItems", func(t *testing.T) {
		_, err := client.TransactWriteItems(ctx, tokenInput("tok",
			putTransactItem(tableName, "001"), putTransactItem(tableName, "003")))

		requireIdempotentMismatch(t, err)
		require.False(t, pokemonExists(t, client, "003"))
	})

	// DynamoDB Local answers the mismatch before it looks at the items (e2e/README.md).
	t.Run("BeforeItemChecks", func(t *testing.T) {
		_, err := client.TransactWriteItems(ctx, tokenInput("tok", dynamodbtypes.TransactWriteItem{
			Put: &dynamodbtypes.Put{TableName: aws.String(tableName), Item: map[string]dynamodbtypes.AttributeValue{}},
		}))
		requireIdempotentMismatch(t, err)

		_, err = client.TransactWriteItems(ctx, tokenInput("tok", putTransactItem("missing", "001")))
		requireIdempotentMismatch(t, err)
	})

	t.Run("ReturnValuesOnConditionCheckFailureIsCompared", func(t *testing.T) {
		item := putTransactItem(tableName, "001")
		item.Put.ReturnValuesOnConditionCheckFailure = dynamodbtypes.ReturnValuesOnConditionCheckFailureNone

		_, err := client.TransactWriteItems(ctx, tokenInput("tok", item))

		requireIdempotentMismatch(t, err)
	})

	t.Run("OtherTokenIsFree", func(t *testing.T) {
		_, err := client.TransactWriteItems(ctx, tokenInput("tok-2", putTransactItem(tableName, "002")))

		require.NoError(t, err)
	})
}

// The consumed capacity mode and ReturnItemCollectionMetrics are not parameters the token is
// bound to (DynamoDB Local does not compare them).
func TestTransactWriteItemsClientRequestTokenIgnoresCallLevelOptions(t *testing.T) {
	client, _ := newTokenClient(t)
	ctx := context.Background()
	item := putTransactItem(tableName, "001")

	_, err := client.TransactWriteItems(ctx, tokenInput("tok", item))
	require.NoError(t, err)

	input := tokenInput("tok", item)
	input.ReturnConsumedCapacity = dynamodbtypes.ReturnConsumedCapacityTotal
	input.ReturnItemCollectionMetrics = dynamodbtypes.ReturnItemCollectionMetricsSize

	_, err = client.TransactWriteItems(ctx, input)
	require.NoError(t, err)
}

// Only a call that applied its writes is remembered: a cancelled transaction, a rejected request
// and an emulated failure leave the token free (DynamoDB Local does the same).
func TestTransactWriteItemsClientRequestTokenIsKeptOnlyOnSuccess(t *testing.T) {
	ctx := context.Background()

	t.Run("Cancelled", func(t *testing.T) {
		client, _ := newTokenClient(t)

		check := dynamodbtypes.TransactWriteItem{ConditionCheck: &dynamodbtypes.ConditionCheck{
			TableName:           aws.String(tableName),
			Key:                 keyID("zzz"),
			ConditionExpression: aws.String("attribute_exists(id)"),
		}}

		_, err := client.TransactWriteItems(ctx, tokenInput("tok", check))
		require.Error(t, err)

		_, err = client.TransactWriteItems(ctx, tokenInput("tok", putTransactItem(tableName, "001")))
		require.NoError(t, err)
		require.True(t, pokemonExists(t, client, "001"))
	})

	t.Run("Rejected", func(t *testing.T) {
		client, _ := newTokenClient(t)

		_, err := client.TransactWriteItems(ctx, tokenInput("tok", putTransactItem("missing", "001")))
		require.Error(t, err)

		_, err = client.TransactWriteItems(ctx, tokenInput("tok", putTransactItem(tableName, "001")))
		require.NoError(t, err)
	})

	for _, scope := range transactFailureScopes {
		t.Run("Emulated"+scope.name, func(t *testing.T) {
			client, _ := newTokenClient(t)
			item := putTransactItem(tableName, "001")

			scope.arm(client)

			_, err := client.TransactWriteItems(ctx, tokenInput("tok", item))
			require.Error(t, err)

			EmulateFailure(client, FailureConditionNone)
			EmulateFailureForTable(client, tableName, FailureConditionNone)

			// The retry of the failed call applies it.
			_, err = client.TransactWriteItems(ctx, tokenInput("tok", item))
			require.NoError(t, err)
			require.True(t, pokemonExists(t, client, "001"))

			// An emulated failure still comes first when the call is a repeat.
			scope.arm(client)

			_, err = client.TransactWriteItems(ctx, tokenInput("tok", item))
			require.Error(t, err)
			require.NotContains(t, err.Error(), "IdempotentParameterMismatch")
		})
	}

	t.Run("NoToken", func(t *testing.T) {
		client, _ := newTokenClient(t)

		for _, id := range []string{"001", "002"} {
			_, err := client.TransactWriteItems(ctx, &dynamodb.TransactWriteItemsInput{
				TransactItems: []dynamodbtypes.TransactWriteItem{putTransactItem(tableName, id)},
			})
			require.NoError(t, err)
			require.True(t, pokemonExists(t, client, id))
		}

		require.Zero(t, client.engine.Tokens().Len())
	})
}

// A token is valid for 10 minutes (#345).
func TestTransactWriteItemsClientRequestTokenExpires(t *testing.T) {
	client, clock := newTokenClient(t)
	ctx := context.Background()

	_, err := client.TransactWriteItems(ctx, tokenInput("tok", putTransactItem(tableName, "001")))
	require.NoError(t, err)

	_, err = client.DeleteItem(ctx, &dynamodb.DeleteItemInput{TableName: aws.String(tableName), Key: keyID("001")})
	require.NoError(t, err)

	clock.now = clock.now.Add(core.ClientRequestTokenWindow - time.Second)

	_, err = client.TransactWriteItems(ctx, tokenInput("tok", putTransactItem(tableName, "001")))
	require.NoError(t, err)
	require.False(t, pokemonExists(t, client, "001"), "still a replay just before ten minutes")

	clock.now = clock.now.Add(time.Second)

	_, err = client.TransactWriteItems(ctx, tokenInput("tok", putTransactItem(tableName, "002")))
	require.NoError(t, err, "the token is free once the window has passed")
	require.True(t, pokemonExists(t, client, "002"))

	// The window of the call that applied the writes starts again.
	_, err = client.TransactWriteItems(ctx, tokenInput("tok", putTransactItem(tableName, "003")))
	requireIdempotentMismatch(t, err)
}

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

// A repeat bills read capacity (the API reference), DynamoDB Local does too: two reads of the item
// the request targets, as stored now. Local bills a repeat of several items of one table flat,
// minidyn sums them (e2e/README.md).
func TestTransactWriteItemsClientRequestTokenReplayBillsReads(t *testing.T) {
	client, _ := newTokenClient(t)
	ctx := context.Background()
	put := dynamodbtypes.TransactWriteItem{Put: &dynamodbtypes.Put{TableName: aws.String(tableName), Item: bigPokemon("big", 20000)}}

	first := tokenInput("tok", put)
	first.ReturnConsumedCapacity = dynamodbtypes.ReturnConsumedCapacityTotal

	out, err := client.TransactWriteItems(ctx, first)
	require.NoError(t, err)
	require.Len(t, out.ConsumedCapacity, 1)
	require.Equal(t, 40.0, aws.ToFloat64(out.ConsumedCapacity[0].CapacityUnits), "the first call bills the write")

	repeat := tokenInput("tok", put)
	repeat.ReturnConsumedCapacity = dynamodbtypes.ReturnConsumedCapacityTotal

	out, err = client.TransactWriteItems(ctx, repeat)
	require.NoError(t, err)
	require.Len(t, out.ConsumedCapacity, 1)
	require.Equal(t, tableName, aws.ToString(out.ConsumedCapacity[0].TableName))
	require.Equal(t, 10.0, aws.ToFloat64(out.ConsumedCapacity[0].CapacityUnits), "two reads of a 5 block item")
	require.Nil(t, out.ConsumedCapacity[0].WriteCapacityUnits)

	// The item as stored now is what the repeat reads.
	_, err = client.DeleteItem(ctx, &dynamodb.DeleteItemInput{TableName: aws.String(tableName), Key: keyID("big")})
	require.NoError(t, err)

	out, err = client.TransactWriteItems(ctx, repeat)
	require.NoError(t, err)
	require.Equal(t, 2.0, aws.ToFloat64(out.ConsumedCapacity[0].CapacityUnits), "two reads of the minimum size")

	// The mode of the repeat is the one that counts.
	repeat.ReturnConsumedCapacity = dynamodbtypes.ReturnConsumedCapacityIndexes

	out, err = client.TransactWriteItems(ctx, repeat)
	require.NoError(t, err)
	require.Equal(t, 2.0, aws.ToFloat64(out.ConsumedCapacity[0].Table.CapacityUnits))

	repeat.ReturnConsumedCapacity = dynamodbtypes.ReturnConsumedCapacityNone

	out, err = client.TransactWriteItems(ctx, repeat)
	require.NoError(t, err)
	require.Empty(t, out.ConsumedCapacity)
}

func TestTransactWriteItemsClientRequestTokenReplayBillsEveryItem(t *testing.T) {
	client, _ := newTokenClient(t)
	ctx := context.Background()
	items := []dynamodbtypes.TransactWriteItem{
		putTransactItem(tableName, "001"),
		{Delete: &dynamodbtypes.Delete{TableName: aws.String(tableName), Key: keyID("002")}},
		{ConditionCheck: &dynamodbtypes.ConditionCheck{
			TableName: aws.String(tableName), Key: keyID("003"), ConditionExpression: aws.String("attribute_not_exists(id)"),
		}},
	}

	_, err := client.TransactWriteItems(ctx, tokenInput("tok", items...))
	require.NoError(t, err)

	repeat := tokenInput("tok", items...)
	repeat.ReturnConsumedCapacity = dynamodbtypes.ReturnConsumedCapacityTotal

	out, err := client.TransactWriteItems(ctx, repeat)
	require.NoError(t, err)
	require.Len(t, out.ConsumedCapacity, 1)
	// Three keys, two reads each of the minimum size.
	require.Equal(t, 6.0, aws.ToFloat64(out.ConsumedCapacity[0].CapacityUnits))
}

// The items of the request are part of what the token is bound to: an empty item, or one item
// that sets two operations, is not the request of the operations alone (#384 review).
func TestTransactWriteItemsClientRequestTokenKeepsItemBoundaries(t *testing.T) {
	ctx := context.Background()
	del := func(id string) dynamodbtypes.TransactWriteItem {
		return dynamodbtypes.TransactWriteItem{Delete: &dynamodbtypes.Delete{TableName: aws.String(tableName), Key: keyID(id)}}
	}

	t.Run("EmptyItemIsNotDropped", func(t *testing.T) {
		client, _ := newTokenClient(t)

		_, err := client.TransactWriteItems(ctx, tokenInput("tok", putTransactItem(tableName, "001")))
		require.NoError(t, err)

		_, err = client.TransactWriteItems(ctx, tokenInput("tok", putTransactItem(tableName, "001"), dynamodbtypes.TransactWriteItem{}))
		// Not a replay and not a mismatch: DynamoDB Local answers the shape error before the token.
		require.ErrorContains(t, err, "ValidationException: Invalid Request: TransactWriteRequest should contain Delete or Put or Update request")
	})

	t.Run("OneItemWithTwoOperationsIsNotTwoItems", func(t *testing.T) {
		client, _ := newTokenClient(t)

		_, err := client.TransactWriteItems(ctx, tokenInput("tok", putTransactItem(tableName, "001"), del("002")))
		require.NoError(t, err)

		merged := putTransactItem(tableName, "001")
		merged.Delete = del("002").Delete

		_, err = client.TransactWriteItems(ctx, tokenInput("tok", merged))
		require.ErrorContains(t, err, "ValidationException: TransactItems can only contain one of Check, Put, Update or Delete")
	})
}

func TestTransactWriteItemsClientRequestTokenComparesEmptyValues(t *testing.T) {
	client, _ := newTokenClient(t)
	ctx := context.Background()
	put := func(v dynamodbtypes.AttributeValue) *dynamodb.TransactWriteItemsInput {
		item := keyID("001")
		item["v"] = v

		return tokenInput("tok", dynamodbtypes.TransactWriteItem{Put: &dynamodbtypes.Put{TableName: aws.String(tableName), Item: item}})
	}

	_, err := client.TransactWriteItems(ctx, put(&dynamodbtypes.AttributeValueMemberL{Value: []dynamodbtypes.AttributeValue{}}))
	require.NoError(t, err)

	_, err = client.TransactWriteItems(ctx, put(&dynamodbtypes.AttributeValueMemberM{Value: map[string]dynamodbtypes.AttributeValue{}}))
	requireIdempotentMismatch(t, err)

	_, err = client.TransactWriteItems(ctx, put(&dynamodbtypes.AttributeValueMemberB{Value: []byte{}}))
	requireIdempotentMismatch(t, err)

	_, err = client.TransactWriteItems(ctx, put(&dynamodbtypes.AttributeValueMemberL{Value: []dynamodbtypes.AttributeValue{}}))
	require.NoError(t, err)
}

// The clock can be set forward and restored by a test: the entries made in the future must not
// keep the later ones from expiring.
func TestTransactWriteItemsClientRequestTokenSurvivesAClockSetBack(t *testing.T) {
	client, clock := newTokenClient(t)
	ctx := context.Background()
	base := clock.now

	clock.now = base.Add(time.Hour)

	_, err := client.TransactWriteItems(ctx, tokenInput("future", putTransactItem(tableName, "001")))
	require.NoError(t, err)

	clock.now = base

	_, err = client.TransactWriteItems(ctx, tokenInput("soon", putTransactItem(tableName, "002")))
	require.NoError(t, err)

	clock.now = base.Add(core.ClientRequestTokenWindow + time.Second)

	_, err = client.TransactWriteItems(ctx, tokenInput("soon", putTransactItem(tableName, "003")))
	require.NoError(t, err, "the token of 'soon' expired and is free again")
	require.True(t, pokemonExists(t, client, "003"))
}

// DynamoDB Local validates the items of the request, one by one, before it looks the token up: the
// operations of an item, then its numbers, names, expression values and sizes. A used token does
// not change that answer, and a token that is new does not either (#384 review).
func TestTransactWriteItemsClientRequestTokenAnswersItemValidationFirst(t *testing.T) {
	ctx := context.Background()
	badNumber := putTransactItem(tableName, "009")
	badNumber.Put.Item["n"] = &dynamodbtypes.AttributeValueMemberN{Value: "abc"}

	badName := putTransactItem(tableName, "002")
	badName.Put.ConditionExpression = aws.String("attribute_not_exists(#n)")
	badName.Put.ExpressionAttributeNames = map[string]string{"#n": ""}

	empty := dynamodbtypes.TransactWriteItem{}

	tests := []struct {
		name  string
		items []dynamodbtypes.TransactWriteItem
		want  string
	}{
		{"EmptyItemAfterAPut", []dynamodbtypes.TransactWriteItem{putTransactItem(tableName, "001"), empty}, "should contain Delete or Put or Update request"},
		{"NumberBeforeALaterEmptyItem", []dynamodbtypes.TransactWriteItem{badNumber, empty}, "A value provided cannot be converted into a number"},
		{"EmptyItemBeforeALaterNumber", []dynamodbtypes.TransactWriteItem{empty, badNumber}, "should contain Delete or Put or Update request"},
		{"EmptyNameValue", []dynamodbtypes.TransactWriteItem{badName}, "ExpressionAttributeNames contains invalid value"},
	}

	for _, tt := range tests {
		for _, state := range []string{"UsedToken", "NewToken", "NoToken"} {
			t.Run(tt.name+"/"+state, func(t *testing.T) {
				client, _ := newTokenClient(t)

				_, err := client.TransactWriteItems(ctx, tokenInput("tok", putTransactItem(tableName, "001")))
				require.NoError(t, err)

				input := tokenInput("tok", tt.items...)

				switch state {
				case "NewToken":
					input.ClientRequestToken = aws.String("fresh")
				case "NoToken":
					input.ClientRequestToken = nil
				}

				_, err = client.TransactWriteItems(ctx, input)

				require.ErrorContains(t, err, "ValidationException")
				require.ErrorContains(t, err, tt.want)
			})
		}
	}
}

const pokemonsTableARN = "arn:aws:dynamodb:us-east-1:123456789012:table/" + tableName

// A token is bound to the table references of the request as they were written, as DynamoDB Local
// does: the name and the ARN of one table are other parameters (#345, #348). A replay by ARN reports
// its capacity under the plain name of the table.
func TestTransactWriteItemsClientRequestTokenReplayByTableARN(t *testing.T) {
	ctx := context.Background()

	for _, mode := range []dynamodbtypes.ReturnConsumedCapacity{
		dynamodbtypes.ReturnConsumedCapacityTotal, dynamodbtypes.ReturnConsumedCapacityIndexes,
	} {
		t.Run(string(mode), func(t *testing.T) {
			client, _ := newTokenClient(t)

			_, err := client.TransactWriteItems(ctx, tokenInput("tok", putTransactItem(pokemonsTableARN, "001")))
			require.NoError(t, err)

			repeat := tokenInput("tok", putTransactItem(pokemonsTableARN, "001"))
			repeat.ReturnConsumedCapacity = mode

			out, err := client.TransactWriteItems(ctx, repeat)
			require.NoError(t, err)
			require.Len(t, out.ConsumedCapacity, 1)
			require.Equal(t, tableName, aws.ToString(out.ConsumedCapacity[0].TableName))
			require.Equal(t, 2.0, aws.ToFloat64(out.ConsumedCapacity[0].CapacityUnits))
		})
	}
}

func TestTransactWriteItemsClientRequestTokenTakesTheNameAndTheARNAsOtherParameters(t *testing.T) {
	ctx := context.Background()

	for _, tc := range []struct{ name, first, second string }{
		{"NameThenARN", tableName, pokemonsTableARN},
		{"ARNThenName", pokemonsTableARN, tableName},
	} {
		t.Run(tc.name, func(t *testing.T) {
			client, _ := newTokenClient(t)

			_, err := client.TransactWriteItems(ctx, tokenInput("tok", putTransactItem(tc.first, "001")))
			require.NoError(t, err)

			repeat := tokenInput("tok", putTransactItem(tc.second, "001"))
			repeat.ReturnConsumedCapacity = dynamodbtypes.ReturnConsumedCapacityTotal

			_, err = client.TransactWriteItems(ctx, repeat)
			requireIdempotentMismatch(t, err)
		})
	}
}

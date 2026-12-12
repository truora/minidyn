package server

import (
	"context"
	"errors"
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	"github.com/aws/aws-sdk-go-v2/aws"
	ddbtypes "github.com/aws/aws-sdk-go-v2/service/dynamodb/types"
	"github.com/stretchr/testify/require"
	"github.com/truora/minidyn/core"
)

// tokenClock is a clock the test moves by hand.
type tokenClock struct{ now time.Time }

func (c *tokenClock) Now() time.Time { return c.now }

func newTokenClient(t *testing.T) (*Client, *tokenClock) {
	t.Helper()

	client := newServerWithPokemonTable(t)
	clock := &tokenClock{now: time.Date(2026, 12, 4, 10, 0, 0, 0, time.UTC)}
	client.setClientRequestTokenClock(clock.Now)

	return client, clock
}

func tokenInput(token string, items ...TransactWriteItem) *TransactWriteItemsInput {
	return &TransactWriteItemsInput{ClientRequestToken: aws.String(token), TransactItems: items}
}

func requireIdempotentMismatch(t *testing.T, err error) {
	t.Helper()

	var mismatch *ddbtypes.IdempotentParameterMismatchException

	require.ErrorAs(t, err, &mismatch)
	// DynamoDB Local answers it with an empty message (e2e/README.md).
	require.Equal(t, "", core.CancellationReasonMessage(errors.New(aws.ToString(mismatch.Message))))
}

func pokemonExists(t *testing.T, client *Client, id string) bool {
	t.Helper()

	out, err := client.GetItem(context.Background(), &GetItemInput{TableName: aws.String("pokemons"), Key: idKey(id)})
	require.NoError(t, err)

	return len(out.Item) > 0
}

// A token that is repeated with the same parameters returns success and does not apply the
// writes again (#345).
func TestServerTransactWriteItemsClientRequestTokenReplays(t *testing.T) {
	client, _ := newTokenClient(t)
	ctx := context.Background()

	_, err := client.TransactWriteItems(ctx, tokenInput("tok", putTransactItem("pokemons", "001")))
	require.NoError(t, err)

	_, err = client.DeleteItem(ctx, &DeleteItemInput{TableName: aws.String("pokemons"), Key: idKey("001")})
	require.NoError(t, err)

	_, err = client.TransactWriteItems(ctx, tokenInput("tok", putTransactItem("pokemons", "001")))
	require.NoError(t, err)
	require.False(t, pokemonExists(t, client, "001"), "the repeat must not write the item again")
}

func TestServerTransactWriteItemsClientRequestTokenMismatch(t *testing.T) {
	client, _ := newTokenClient(t)
	ctx := context.Background()

	_, err := client.TransactWriteItems(ctx, tokenInput("tok", putTransactItem("pokemons", "001")))
	require.NoError(t, err)

	t.Run("OtherItem", func(t *testing.T) {
		_, err := client.TransactWriteItems(ctx, tokenInput("tok", putTransactItem("pokemons", "002")))

		requireIdempotentMismatch(t, err)
		require.False(t, pokemonExists(t, client, "002"))
	})

	t.Run("MoreItems", func(t *testing.T) {
		_, err := client.TransactWriteItems(ctx, tokenInput("tok",
			putTransactItem("pokemons", "001"), putTransactItem("pokemons", "003")))

		requireIdempotentMismatch(t, err)
		require.False(t, pokemonExists(t, client, "003"))
	})

	// DynamoDB Local answers the mismatch before it looks at the items (e2e/README.md).
	t.Run("BeforeItemChecks", func(t *testing.T) {
		_, err := client.TransactWriteItems(ctx, tokenInput("tok",
			TransactWriteItem{Put: &Put{TableName: aws.String("pokemons"), Item: map[string]*AttributeValue{}}}))
		requireIdempotentMismatch(t, err)

		_, err = client.TransactWriteItems(ctx, tokenInput("tok", putTransactItem("missing", "001")))
		requireIdempotentMismatch(t, err)
	})

	t.Run("ReturnValuesOnConditionCheckFailureIsCompared", func(t *testing.T) {
		item := putTransactItem("pokemons", "001")
		item.Put.ReturnValuesOnConditionCheckFailure = ddbtypes.ReturnValuesOnConditionCheckFailureNone

		_, err := client.TransactWriteItems(ctx, tokenInput("tok", item))

		requireIdempotentMismatch(t, err)
	})

	t.Run("OtherTokenIsFree", func(t *testing.T) {
		_, err := client.TransactWriteItems(ctx, tokenInput("tok-2", putTransactItem("pokemons", "002")))

		require.NoError(t, err)
	})
}

// The consumed capacity mode and ReturnItemCollectionMetrics are not parameters the token is
// bound to (DynamoDB Local does not compare them).
func TestServerTransactWriteItemsClientRequestTokenIgnoresCallLevelOptions(t *testing.T) {
	client, _ := newTokenClient(t)
	ctx := context.Background()
	item := putTransactItem("pokemons", "001")

	_, err := client.TransactWriteItems(ctx, tokenInput("tok", item))
	require.NoError(t, err)

	input := tokenInput("tok", item)
	input.ReturnConsumedCapacity = ddbtypes.ReturnConsumedCapacityTotal
	input.ReturnItemCollectionMetrics = ddbtypes.ReturnItemCollectionMetricsSize

	_, err = client.TransactWriteItems(ctx, input)
	require.NoError(t, err)
}

// Only a call that applied its writes is remembered: a cancelled transaction, a rejected request
// and an emulated failure leave the token free (DynamoDB Local does the same).
func TestServerTransactWriteItemsClientRequestTokenIsKeptOnlyOnSuccess(t *testing.T) {
	ctx := context.Background()

	t.Run("Cancelled", func(t *testing.T) {
		client, _ := newTokenClient(t)

		check := TransactWriteItem{ConditionCheck: &ConditionCheck{
			TableName:           aws.String("pokemons"),
			Key:                 idKey("zzz"),
			ConditionExpression: aws.String("attribute_exists(id)"),
		}}

		_, err := client.TransactWriteItems(ctx, tokenInput("tok", check))
		require.Error(t, err)

		_, err = client.TransactWriteItems(ctx, tokenInput("tok", putTransactItem("pokemons", "001")))
		require.NoError(t, err)
		require.True(t, pokemonExists(t, client, "001"))
	})

	t.Run("Rejected", func(t *testing.T) {
		client, _ := newTokenClient(t)

		_, err := client.TransactWriteItems(ctx, tokenInput("tok", putTransactItem("missing", "001")))
		require.Error(t, err)

		_, err = client.TransactWriteItems(ctx, tokenInput("tok", putTransactItem("pokemons", "001")))
		require.NoError(t, err)
	})

	for _, scope := range transactFailureScopes {
		t.Run("Emulated"+scope.name, func(t *testing.T) {
			client, _ := newTokenClient(t)
			item := putTransactItem("pokemons", "001")

			scope.arm(client)

			_, err := client.TransactWriteItems(ctx, tokenInput("tok", item))
			require.ErrorIs(t, err, emulatedInternalServerError)

			client.setFailureCondition(nil)
			client.setTableFailureCondition("pokemons", "", nil)

			// The retry of the failed call applies it.
			_, err = client.TransactWriteItems(ctx, tokenInput("tok", item))
			require.NoError(t, err)
			require.True(t, pokemonExists(t, client, "001"))

			// An emulated failure still comes first when the call is a repeat.
			scope.arm(client)

			_, err = client.TransactWriteItems(ctx, tokenInput("tok", item))
			require.ErrorIs(t, err, emulatedInternalServerError)
		})
	}

	t.Run("NoToken", func(t *testing.T) {
		client, _ := newTokenClient(t)

		for _, id := range []string{"001", "002"} {
			_, err := client.TransactWriteItems(ctx, &TransactWriteItemsInput{
				TransactItems: []TransactWriteItem{putTransactItem("pokemons", id)},
			})
			require.NoError(t, err)
			require.True(t, pokemonExists(t, client, id))
		}

		require.Zero(t, client.engine.Tokens().Len())
	})
}

// A token is valid for 10 minutes (#345).
func TestServerTransactWriteItemsClientRequestTokenExpires(t *testing.T) {
	client, clock := newTokenClient(t)
	ctx := context.Background()

	_, err := client.TransactWriteItems(ctx, tokenInput("tok", putTransactItem("pokemons", "001")))
	require.NoError(t, err)

	_, err = client.DeleteItem(ctx, &DeleteItemInput{TableName: aws.String("pokemons"), Key: idKey("001")})
	require.NoError(t, err)

	clock.now = clock.now.Add(core.ClientRequestTokenWindow - time.Second)

	_, err = client.TransactWriteItems(ctx, tokenInput("tok", putTransactItem("pokemons", "001")))
	require.NoError(t, err)
	require.False(t, pokemonExists(t, client, "001"), "still a replay just before ten minutes")

	clock.now = clock.now.Add(time.Second)

	_, err = client.TransactWriteItems(ctx, tokenInput("tok", putTransactItem("pokemons", "002")))
	require.NoError(t, err, "the token is free once the window has passed")
	require.True(t, pokemonExists(t, client, "002"))

	// The window of the call that applied the writes starts again.
	_, err = client.TransactWriteItems(ctx, tokenInput("tok", putTransactItem("pokemons", "003")))
	requireIdempotentMismatch(t, err)
}

func TestServerResetForgetsClientRequestTokens(t *testing.T) {
	client, _ := newTokenClient(t)

	_, err := client.TransactWriteItems(context.Background(), tokenInput("tok", putTransactItem("pokemons", "001")))
	require.NoError(t, err)

	client.Reset()

	require.Zero(t, client.engine.Tokens().Len())
}

// A repeat bills read capacity (the API reference), DynamoDB Local does too: two reads of the item
// the request targets, as stored now. Local bills a repeat of several items of one table flat,
// minidyn sums them (e2e/README.md).
func TestServerTransactWriteItemsClientRequestTokenReplayBillsReads(t *testing.T) {
	client, _ := newTokenClient(t)
	ctx := context.Background()
	put := TransactWriteItem{Put: &Put{TableName: aws.String("pokemons"), Item: bigPokemonItem("big", 20000)}}

	first := tokenInput("tok", put)
	first.ReturnConsumedCapacity = ddbtypes.ReturnConsumedCapacityTotal

	out, err := client.TransactWriteItems(ctx, first)
	require.NoError(t, err)
	require.Len(t, out.ConsumedCapacity, 1)
	require.Equal(t, 40.0, aws.ToFloat64(out.ConsumedCapacity[0].CapacityUnits), "the first call bills the write")

	repeat := tokenInput("tok", put)
	repeat.ReturnConsumedCapacity = ddbtypes.ReturnConsumedCapacityTotal

	out, err = client.TransactWriteItems(ctx, repeat)
	require.NoError(t, err)
	require.Len(t, out.ConsumedCapacity, 1)
	require.Equal(t, "pokemons", out.ConsumedCapacity[0].TableName)
	require.Equal(t, 10.0, aws.ToFloat64(out.ConsumedCapacity[0].CapacityUnits), "two reads of a 5 block item")
	require.Nil(t, out.ConsumedCapacity[0].WriteCapacityUnits)

	// The item as stored now is what the repeat reads.
	_, err = client.DeleteItem(ctx, &DeleteItemInput{TableName: aws.String("pokemons"), Key: idKey("big")})
	require.NoError(t, err)

	out, err = client.TransactWriteItems(ctx, repeat)
	require.NoError(t, err)
	require.Equal(t, 2.0, aws.ToFloat64(out.ConsumedCapacity[0].CapacityUnits), "two reads of the minimum size")

	// The mode of the repeat is the one that counts.
	repeat.ReturnConsumedCapacity = ddbtypes.ReturnConsumedCapacityIndexes

	out, err = client.TransactWriteItems(ctx, repeat)
	require.NoError(t, err)
	require.Equal(t, 2.0, aws.ToFloat64(out.ConsumedCapacity[0].Table.CapacityUnits))

	repeat.ReturnConsumedCapacity = ddbtypes.ReturnConsumedCapacityNone

	out, err = client.TransactWriteItems(ctx, repeat)
	require.NoError(t, err)
	require.Empty(t, out.ConsumedCapacity)
}

func TestServerTransactWriteItemsClientRequestTokenReplayBillsEveryItem(t *testing.T) {
	client, _ := newTokenClient(t)
	ctx := context.Background()
	items := []TransactWriteItem{
		putTransactItem("pokemons", "001"),
		{Delete: &Delete{TableName: aws.String("pokemons"), Key: idKey("002")}},
		{ConditionCheck: &ConditionCheck{TableName: aws.String("pokemons"), Key: idKey("003"), ConditionExpression: aws.String("attribute_not_exists(id)")}},
	}

	_, err := client.TransactWriteItems(ctx, tokenInput("tok", items...))
	require.NoError(t, err)

	repeat := tokenInput("tok", items...)
	repeat.ReturnConsumedCapacity = ddbtypes.ReturnConsumedCapacityTotal

	out, err := client.TransactWriteItems(ctx, repeat)
	require.NoError(t, err)
	require.Len(t, out.ConsumedCapacity, 1)
	// Three keys, two reads each of the minimum size.
	require.Equal(t, 6.0, aws.ToFloat64(out.ConsumedCapacity[0].CapacityUnits))
}

// On the wire the mismatch is a 400 with the type, and "message" carries only the D4 detail after an empty DynamoDB text prefix (DynamoDB Local answers the text with no message).
func TestServerWireClientRequestTokenMismatch(t *testing.T) {
	srv := NewServer()
	ts := httptest.NewServer(srv)

	t.Cleanup(ts.Close)

	post := func(target, body string) (int, string) {
		req, err := http.NewRequest(http.MethodPost, ts.URL, strings.NewReader(body))
		require.NoError(t, err)

		req.Header.Set("X-Amz-Target", "DynamoDB_20120810."+target)

		resp, err := http.DefaultClient.Do(req)
		require.NoError(t, err)

		defer resp.Body.Close()

		b, err := io.ReadAll(resp.Body)
		require.NoError(t, err)

		return resp.StatusCode, string(b)
	}

	status, body := post("CreateTable", `{"TableName":"pokemons","BillingMode":"PAY_PER_REQUEST",`+
		`"AttributeDefinitions":[{"AttributeName":"id","AttributeType":"S"}],`+
		`"KeySchema":[{"AttributeName":"id","KeyType":"HASH"}]}`)
	require.Equal(t, http.StatusOK, status, body)

	put := func(v string) string {
		return `{"ClientRequestToken":"wire","TransactItems":[{"Put":{"TableName":"pokemons",` +
			`"Item":{"id":{"S":"1"},"v":{"S":"` + v + `"}}}}]}`
	}

	status, body = post("TransactWriteItems", put("a"))
	require.Equal(t, http.StatusOK, status, body)

	status, body = post("TransactWriteItems", put("a"))
	require.Equal(t, http.StatusOK, status, body)

	status, body = post("TransactWriteItems", put("b"))
	require.Equal(t, http.StatusBadRequest, status)
	require.Contains(t, body, `"__type":"IdempotentParameterMismatchException"`)
}

func TestServerSetClientRequestTokenClockTolerantOfNil(t *testing.T) {
	var srv *Server

	require.NotPanics(t, func() { srv.SetClientRequestTokenClock(nil) })

	live := NewServer()
	live.SetClientRequestTokenClock(func() time.Time { return time.Unix(0, 0) })
	live.SetClientRequestTokenClock(nil)
}

// The items of the request are part of what the token is bound to: an empty item, or one item
// that sets two operations, is not the request of the operations alone (#384 review).
func TestServerTransactWriteItemsClientRequestTokenKeepsItemBoundaries(t *testing.T) {
	ctx := context.Background()
	del := func(id string) TransactWriteItem {
		return TransactWriteItem{Delete: &Delete{TableName: aws.String("pokemons"), Key: idKey(id)}}
	}

	t.Run("EmptyItemIsNotDropped", func(t *testing.T) {
		client, _ := newTokenClient(t)

		_, err := client.TransactWriteItems(ctx, tokenInput("tok", putTransactItem("pokemons", "001")))
		require.NoError(t, err)

		_, err = client.TransactWriteItems(ctx, tokenInput("tok", putTransactItem("pokemons", "001"), TransactWriteItem{}))
		// Not a replay and not a mismatch: DynamoDB Local answers the shape error before the token.
		require.ErrorContains(t, err, "ValidationException: Invalid Request: TransactWriteRequest should contain Delete or Put or Update request")
	})

	t.Run("OneItemWithTwoOperationsIsNotTwoItems", func(t *testing.T) {
		client, _ := newTokenClient(t)

		_, err := client.TransactWriteItems(ctx, tokenInput("tok", putTransactItem("pokemons", "001"), del("002")))
		require.NoError(t, err)

		merged := putTransactItem("pokemons", "001")
		merged.Delete = del("002").Delete

		_, err = client.TransactWriteItems(ctx, tokenInput("tok", merged))
		require.ErrorContains(t, err, "ValidationException: TransactItems can only contain one of Check, Put, Update or Delete")
	})
}

func TestServerTransactWriteItemsClientRequestTokenComparesEmptyValues(t *testing.T) {
	client, _ := newTokenClient(t)
	ctx := context.Background()
	put := func(v *AttributeValue) *TransactWriteItemsInput {
		item := idKey("001")
		item["v"] = v

		return tokenInput("tok", TransactWriteItem{Put: &Put{TableName: aws.String("pokemons"), Item: item}})
	}

	_, err := client.TransactWriteItems(ctx, put(&AttributeValue{L: []*AttributeValue{}}))
	require.NoError(t, err)

	_, err = client.TransactWriteItems(ctx, put(&AttributeValue{M: map[string]*AttributeValue{}}))
	requireIdempotentMismatch(t, err)

	_, err = client.TransactWriteItems(ctx, put(&AttributeValue{B: []byte{}}))
	requireIdempotentMismatch(t, err)

	_, err = client.TransactWriteItems(ctx, put(&AttributeValue{L: []*AttributeValue{}}))
	require.NoError(t, err)
}

// The clock can be set forward and restored by a test: the entries made in the future must not
// keep the later ones from expiring.
func TestServerTransactWriteItemsClientRequestTokenSurvivesAClockSetBack(t *testing.T) {
	client, clock := newTokenClient(t)
	ctx := context.Background()
	base := clock.now

	clock.now = base.Add(time.Hour)

	_, err := client.TransactWriteItems(ctx, tokenInput("future", putTransactItem("pokemons", "001")))
	require.NoError(t, err)

	clock.now = base

	_, err = client.TransactWriteItems(ctx, tokenInput("soon", putTransactItem("pokemons", "002")))
	require.NoError(t, err)

	clock.now = base.Add(core.ClientRequestTokenWindow + time.Second)

	_, err = client.TransactWriteItems(ctx, tokenInput("soon", putTransactItem("pokemons", "003")))
	require.NoError(t, err, "the token of 'soon' expired and is free again")
	require.True(t, pokemonExists(t, client, "003"))
}

// DynamoDB Local validates the items of the request, one by one, before it looks the token up: the
// operations of an item, then its numbers, names, expression values and sizes. A used token does
// not change that answer, and a token that is new does not either (#384 review).
func TestServerTransactWriteItemsClientRequestTokenAnswersItemValidationFirst(t *testing.T) {
	ctx := context.Background()
	badNumber := putTransactItem("pokemons", "009")
	badNumber.Put.Item["n"] = &AttributeValue{N: aws.String("abc")}

	badName := putTransactItem("pokemons", "002")
	badName.Put.ConditionExpression = aws.String("attribute_not_exists(#n)")
	badName.Put.ExpressionAttributeNames = map[string]string{"#n": ""}

	tests := []struct {
		name  string
		items []TransactWriteItem
		want  string
	}{
		{"EmptyItemAfterAPut", []TransactWriteItem{putTransactItem("pokemons", "001"), {}}, "should contain Delete or Put or Update request"},
		{"NumberBeforeALaterEmptyItem", []TransactWriteItem{badNumber, {}}, "A value provided cannot be converted into a number"},
		{"EmptyItemBeforeALaterNumber", []TransactWriteItem{{}, badNumber}, "should contain Delete or Put or Update request"},
		{"EmptyNameValue", []TransactWriteItem{badName}, "ExpressionAttributeNames contains invalid value"},
	}

	for _, tt := range tests {
		for _, state := range []string{"UsedToken", "NewToken", "NoToken"} {
			t.Run(tt.name+"/"+state, func(t *testing.T) {
				client, _ := newTokenClient(t)

				_, err := client.TransactWriteItems(ctx, tokenInput("tok", putTransactItem("pokemons", "001")))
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

const pokemonsTableARN = "arn:aws:dynamodb:us-east-1:123456789012:table/pokemons"

// A token is bound to the table references of the request as they were written, as DynamoDB Local
// does: the name and the ARN of one table are other parameters (#345, #348). A replay by ARN reports
// its capacity under the plain name of the table.
func TestServerTransactWriteItemsClientRequestTokenReplayByTableARN(t *testing.T) {
	ctx := context.Background()

	for _, mode := range []ddbtypes.ReturnConsumedCapacity{
		ddbtypes.ReturnConsumedCapacityTotal, ddbtypes.ReturnConsumedCapacityIndexes,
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
			require.Equal(t, "pokemons", out.ConsumedCapacity[0].TableName)
			require.Equal(t, 2.0, aws.ToFloat64(out.ConsumedCapacity[0].CapacityUnits))
		})
	}
}

func TestServerTransactWriteItemsClientRequestTokenTakesTheNameAndTheARNAsOtherParameters(t *testing.T) {
	ctx := context.Background()

	for _, tc := range []struct{ name, first, second string }{
		{"NameThenARN", "pokemons", pokemonsTableARN},
		{"ARNThenName", pokemonsTableARN, "pokemons"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			client, _ := newTokenClient(t)

			_, err := client.TransactWriteItems(ctx, tokenInput("tok", putTransactItem(tc.first, "001")))
			require.NoError(t, err)

			repeat := tokenInput("tok", putTransactItem(tc.second, "001"))
			repeat.ReturnConsumedCapacity = ddbtypes.ReturnConsumedCapacityTotal

			_, err = client.TransactWriteItems(ctx, repeat)
			requireIdempotentMismatch(t, err)
		})
	}
}

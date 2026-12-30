package e2e

import (
	"context"
	"fmt"
	"os"
	"strings"
	"testing"
	"time"

	"github.com/aws/aws-sdk-go-v2/aws"
	"github.com/aws/aws-sdk-go-v2/service/dynamodb"
	dynamodbtypes "github.com/aws/aws-sdk-go-v2/service/dynamodb/types"
	"github.com/aws/smithy-go"
	"github.com/stretchr/testify/require"
)

// tokenCallResult is what a TransactWriteItems with a ClientRequestToken answered: the error with
// minidyn's detail stripped, and the consumed capacity of each table.
type tokenCallResult struct {
	Err   string
	Units map[string]float64
}

// uniqueToken returns a ClientRequestToken no other call of the run uses: DynamoDB Local keeps
// every token for the whole process, whatever the table, so tests that share a container must not
// share a token.
func uniqueToken(prefix string) string {
	return fmt.Sprintf("%s-%d", prefix, time.Now().UnixNano())
}

func tokenCall(
	ctx context.Context, client *dynamodb.Client, token string, mode dynamodbtypes.ReturnConsumedCapacity,
	items ...dynamodbtypes.TransactWriteItem,
) tokenCallResult {
	out, err := client.TransactWriteItems(ctx, &dynamodb.TransactWriteItemsInput{
		ClientRequestToken: aws.String(token), TransactItems: items, ReturnConsumedCapacity: mode,
	})

	res := tokenCallResult{Err: fuzzErrString(err), Units: map[string]float64{}}

	if out != nil {
		for _, cc := range out.ConsumedCapacity {
			res.Units[aws.ToString(cc.TableName)] = aws.ToFloat64(cc.CapacityUnits)
		}
	}

	return res
}

func tokenPut(id string, attrs map[string]dynamodbtypes.AttributeValue) dynamodbtypes.TransactWriteItem {
	item := map[string]dynamodbtypes.AttributeValue{"id": &dynamodbtypes.AttributeValueMemberS{Value: id}}
	for k, v := range attrs {
		item[k] = v
	}

	return dynamodbtypes.TransactWriteItem{Put: &dynamodbtypes.Put{TableName: aws.String(parityPokemonTable), Item: item}}
}

func tokenDeleteItem(id string) dynamodbtypes.TransactWriteItem {
	return dynamodbtypes.TransactWriteItem{Delete: &dynamodbtypes.Delete{
		TableName: aws.String(parityPokemonTable),
		Key:       map[string]dynamodbtypes.AttributeValue{"id": &dynamodbtypes.AttributeValueMemberS{Value: id}},
	}}
}

// tokenPutAndDelete is one item that sets two operations.
func tokenPutAndDelete(putID, deleteID string) dynamodbtypes.TransactWriteItem {
	item := tokenPut(putID, nil)
	item.Delete = tokenDeleteItem(deleteID).Delete

	return item
}

func tokenCount(ctx context.Context, t *testing.T, client *dynamodb.Client) int32 {
	t.Helper()

	scan, err := client.Scan(ctx, &dynamodb.ScanInput{TableName: aws.String(parityPokemonTable), ConsistentRead: aws.Bool(true)})
	require.NoError(t, err)

	return scan.Count
}

func tokenDelete(ctx context.Context, t *testing.T, client *dynamodb.Client, id string) {
	t.Helper()

	_, err := client.DeleteItem(ctx, &dynamodb.DeleteItemInput{
		TableName: aws.String(parityPokemonTable),
		Key:       map[string]dynamodbtypes.AttributeValue{"id": &dynamodbtypes.AttributeValueMemberS{Value: id}},
	})
	require.NoError(t, err)
}

// A repeated ClientRequestToken with the same parameters answers success and does not apply the
// writes again, whatever happened to the items in between (#345).
func TestE2E_TransactWriteClientRequestTokenReplay(t *testing.T) {
	RunE2E(t, func(t *testing.T, client *dynamodb.Client) any {
		t.Helper()
		ctx := context.Background()

		parityCreatePokemonTable(ctx, t, client)

		token := uniqueToken("e2e")

		first := tokenCall(ctx, client, token, "", tokenPut("1", nil))
		tokenDelete(ctx, t, client, "1")
		repeat := tokenCall(ctx, client, token, "", tokenPut("1", nil))

		return map[string]any{"first": first, "repeat": repeat, "items": tokenCount(ctx, t, client)}
	})
}

// msgE2ETokenMismatch is the message real DynamoDB gives an IdempotentParameterMismatchException,
// which minidyn follows (#470); DynamoDB Local's is empty.
const msgE2ETokenMismatch = "Specified idempotent token was used with different request parameters within the idempotency window" //nolint:gosec // a message, not a credential

// The same token with other parameters is an IdempotentParameterMismatchException. Its message is
// real DynamoDB's on minidyn and empty on Local, so the cases compare without it and the last
// subtest asserts it on each engine. What counts as other parameters is DynamoDB Local's: the items in order, each field of
// each, compared as sent (a number's text, a set's order, an expression's spaces) and
// ReturnValuesOnConditionCheckFailure NONE against omitted.
func TestE2E_TransactWriteClientRequestTokenMismatch(t *testing.T) {
	str := func(s string) dynamodbtypes.AttributeValue { return &dynamodbtypes.AttributeValueMemberS{Value: s} }
	num := func(s string) dynamodbtypes.AttributeValue { return &dynamodbtypes.AttributeValueMemberN{Value: s} }
	strSet := func(a ...string) dynamodbtypes.AttributeValue { return &dynamodbtypes.AttributeValueMemberSS{Value: a} }

	update := func(expr string, mutate func(u *dynamodbtypes.Update)) dynamodbtypes.TransactWriteItem {
		u := &dynamodbtypes.Update{
			TableName:                 aws.String(parityPokemonTable),
			Key:                       map[string]dynamodbtypes.AttributeValue{"id": str("u")},
			UpdateExpression:          aws.String(expr),
			ExpressionAttributeValues: map[string]dynamodbtypes.AttributeValue{":v": str("1")},
		}
		if mutate != nil {
			mutate(u)
		}

		return dynamodbtypes.TransactWriteItem{Update: u}
	}

	withRV := func(rv dynamodbtypes.ReturnValuesOnConditionCheckFailure) dynamodbtypes.TransactWriteItem {
		item := tokenPut("1", nil)
		item.Put.ReturnValuesOnConditionCheckFailure = rv

		return item
	}

	tests := []struct {
		name          string
		first, second []dynamodbtypes.TransactWriteItem
	}{
		{"SameParameters", []dynamodbtypes.TransactWriteItem{tokenPut("1", nil)}, []dynamodbtypes.TransactWriteItem{tokenPut("1", nil)}},
		{"OtherKey", []dynamodbtypes.TransactWriteItem{tokenPut("1", nil)}, []dynamodbtypes.TransactWriteItem{tokenPut("2", nil)}},
		{
			"OtherValue",
			[]dynamodbtypes.TransactWriteItem{tokenPut("1", map[string]dynamodbtypes.AttributeValue{"v": str("a")})},
			[]dynamodbtypes.TransactWriteItem{tokenPut("1", map[string]dynamodbtypes.AttributeValue{"v": str("b")})},
		},
		{"ExtraItem", []dynamodbtypes.TransactWriteItem{tokenPut("1", nil)}, []dynamodbtypes.TransactWriteItem{tokenPut("1", nil), tokenPut("2", nil)}},
		// Local validates the items before it looks the token up: an empty item or an item with two
		// operations is its ValidationException, not a mismatch (#384 review).
		{"EmptyItemAppended", []dynamodbtypes.TransactWriteItem{tokenPut("1", nil)}, []dynamodbtypes.TransactWriteItem{tokenPut("1", nil), {}}},
		{
			"TwoOperationsInOneItem",
			[]dynamodbtypes.TransactWriteItem{tokenPut("1", nil), tokenDeleteItem("2")},
			[]dynamodbtypes.TransactWriteItem{tokenPutAndDelete("1", "2")},
		},
		{
			"NumberBeforeALaterEmptyItem",
			[]dynamodbtypes.TransactWriteItem{tokenPut("1", nil)},
			[]dynamodbtypes.TransactWriteItem{tokenPut("1", map[string]dynamodbtypes.AttributeValue{"n": num("abc")}), {}},
		},
		{
			"EmptyNameValue",
			[]dynamodbtypes.TransactWriteItem{tokenPut("1", nil)},
			[]dynamodbtypes.TransactWriteItem{{Put: &dynamodbtypes.Put{
				TableName: aws.String(parityPokemonTable), Item: map[string]dynamodbtypes.AttributeValue{"id": str("1")},
				ConditionExpression: aws.String("attribute_not_exists(#n)"), ExpressionAttributeNames: map[string]string{"#n": ""},
			}}},
		},
		{
			"EmptyItemBeforeALaterNumber",
			[]dynamodbtypes.TransactWriteItem{tokenPut("1", nil)},
			[]dynamodbtypes.TransactWriteItem{{}, tokenPut("1", map[string]dynamodbtypes.AttributeValue{"n": num("abc")})},
		},
		{
			"ItemOrder",
			[]dynamodbtypes.TransactWriteItem{tokenPut("1", nil), tokenPut("2", nil)},
			[]dynamodbtypes.TransactWriteItem{tokenPut("2", nil), tokenPut("1", nil)},
		},
		{
			"AttributeOrderIsFree",
			[]dynamodbtypes.TransactWriteItem{tokenPut("1", map[string]dynamodbtypes.AttributeValue{"a": str("1"), "b": str("2")})},
			[]dynamodbtypes.TransactWriteItem{tokenPut("1", map[string]dynamodbtypes.AttributeValue{"b": str("2"), "a": str("1")})},
		},
		{
			"NumberText",
			[]dynamodbtypes.TransactWriteItem{tokenPut("1", map[string]dynamodbtypes.AttributeValue{"n": num("1")})},
			[]dynamodbtypes.TransactWriteItem{tokenPut("1", map[string]dynamodbtypes.AttributeValue{"n": num("1.0")})},
		},
		{
			"SetOrder",
			[]dynamodbtypes.TransactWriteItem{tokenPut("1", map[string]dynamodbtypes.AttributeValue{"s": strSet("a", "b")})},
			[]dynamodbtypes.TransactWriteItem{tokenPut("1", map[string]dynamodbtypes.AttributeValue{"s": strSet("b", "a")})},
		},
		// The empty values of a Put are different requests (#384 review).
		{
			"EmptyListAgainstEmptyMap",
			[]dynamodbtypes.TransactWriteItem{tokenPut("1", map[string]dynamodbtypes.AttributeValue{"v": &dynamodbtypes.AttributeValueMemberL{}})},
			[]dynamodbtypes.TransactWriteItem{tokenPut("1", map[string]dynamodbtypes.AttributeValue{"v": &dynamodbtypes.AttributeValueMemberM{}})},
		},
		{
			"EmptyBinaryAgainstEmptyList",
			[]dynamodbtypes.TransactWriteItem{tokenPut("1", map[string]dynamodbtypes.AttributeValue{"v": &dynamodbtypes.AttributeValueMemberB{Value: []byte{}}})},
			[]dynamodbtypes.TransactWriteItem{tokenPut("1", map[string]dynamodbtypes.AttributeValue{"v": &dynamodbtypes.AttributeValueMemberL{}})},
		},
		{"UpdateExpressionSpaces", []dynamodbtypes.TransactWriteItem{update("SET v = :v", nil)}, []dynamodbtypes.TransactWriteItem{update("SET  v = :v", nil)}},
		{
			"UpdateValue",
			[]dynamodbtypes.TransactWriteItem{update("SET v = :v", nil)},
			[]dynamodbtypes.TransactWriteItem{update("SET v = :v", func(u *dynamodbtypes.Update) {
				u.ExpressionAttributeValues[":v"] = str("2")
			})},
		},
		{
			"ReturnValuesNoneAgainstOmitted",
			[]dynamodbtypes.TransactWriteItem{withRV("")},
			[]dynamodbtypes.TransactWriteItem{withRV(dynamodbtypes.ReturnValuesOnConditionCheckFailureNone)},
		},
		{
			"ReturnValuesAllOld",
			[]dynamodbtypes.TransactWriteItem{withRV(dynamodbtypes.ReturnValuesOnConditionCheckFailureNone)},
			[]dynamodbtypes.TransactWriteItem{withRV(dynamodbtypes.ReturnValuesOnConditionCheckFailureAllOld)},
		},
		// The mismatch is answered before the items are looked at.
		{
			"BeatsAMissingTable",
			[]dynamodbtypes.TransactWriteItem{tokenPut("1", nil)},
			[]dynamodbtypes.TransactWriteItem{{Put: &dynamodbtypes.Put{
				TableName: aws.String("no-such-table"), Item: map[string]dynamodbtypes.AttributeValue{"id": str("1")},
			}}},
		},
		{
			"BeatsAMissingKey",
			[]dynamodbtypes.TransactWriteItem{tokenPut("1", nil)},
			[]dynamodbtypes.TransactWriteItem{{Put: &dynamodbtypes.Put{
				TableName: aws.String(parityPokemonTable), Item: map[string]dynamodbtypes.AttributeValue{"name": str("x")},
			}}},
		},
		{
			"BeatsAFailingCondition",
			[]dynamodbtypes.TransactWriteItem{tokenPut("1", nil)},
			[]dynamodbtypes.TransactWriteItem{{ConditionCheck: &dynamodbtypes.ConditionCheck{
				TableName:           aws.String(parityPokemonTable),
				Key:                 map[string]dynamodbtypes.AttributeValue{"id": str("zzz")},
				ConditionExpression: aws.String("attribute_exists(id)"),
			}}},
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			RunE2E(t, recordedTexts(func(t *testing.T, client *dynamodb.Client) any {
				t.Helper()
				ctx := context.Background()

				parityCreatePokemonTable(ctx, t, client)

				token := uniqueToken("e2e")

				// The updates of the cases above need their item.
				_, err := client.PutItem(ctx, &dynamodb.PutItemInput{
					TableName: aws.String(parityPokemonTable),
					Item:      map[string]dynamodbtypes.AttributeValue{"id": str("u")},
				})
				require.NoError(t, err)

				first := tokenCall(ctx, client, token, "", tt.first...)
				second := tokenCall(ctx, client, token, "", tt.second...)
				second.Err = strings.Replace(second.Err, " "+msgE2ETokenMismatch, "", 1)

				return map[string]any{"first": first, "second": second, "items": tokenCount(ctx, t, client)}
			}))
		})
	}

	mismatch := func(t *testing.T, client *dynamodb.Client) string {
		t.Helper()

		ctx := context.Background()
		parityCreatePokemonTable(ctx, t, client)

		token := uniqueToken("e2e")
		require.Equal(t, "ok", tokenCall(ctx, client, token, "", tokenPut("1", nil)).Err)

		return arnAnswer(tokenCallError(ctx, client, token, tokenPut("2", nil)))
	}

	t.Run("Message", func(t *testing.T) {
		defOnEach(t, nil, mismatch,
			equals("IdempotentParameterMismatchException: "+msgE2ETokenMismatch), equals("IdempotentParameterMismatchException:"))
	})
}

// tokenCallError is the error of a TransactWriteItems of one item under token.
func tokenCallError(ctx context.Context, client *dynamodb.Client, token string, item dynamodbtypes.TransactWriteItem) error {
	_, err := client.TransactWriteItems(ctx, &dynamodb.TransactWriteItemsInput{
		ClientRequestToken: aws.String(token), TransactItems: []dynamodbtypes.TransactWriteItem{item},
	})

	return err
}

// ReturnItemCollectionMetrics is not a parameter the token is bound to, on either engine. Real
// DynamoDB binds it to ReturnConsumedCapacity, which minidyn follows (#470) and Local does not, so
// that part asserts each engine.
func TestE2E_TransactWriteClientRequestTokenIgnoresCallLevelOptions(t *testing.T) {
	repeatWith := func(
		t *testing.T, client *dynamodb.Client, mode dynamodbtypes.ReturnConsumedCapacity, metrics dynamodbtypes.ReturnItemCollectionMetrics,
	) (string, int) {
		t.Helper()

		ctx := context.Background()
		parityCreatePokemonTable(ctx, t, client)

		token := uniqueToken("e2e")

		first, err := client.TransactWriteItems(ctx, &dynamodb.TransactWriteItemsInput{
			ClientRequestToken: aws.String(token), TransactItems: []dynamodbtypes.TransactWriteItem{tokenPut("1", nil)},
			ReturnConsumedCapacity: dynamodbtypes.ReturnConsumedCapacityNone, ReturnItemCollectionMetrics: dynamodbtypes.ReturnItemCollectionMetricsNone,
		})
		require.NoError(t, err)
		require.Empty(t, first.ConsumedCapacity)

		repeat, err := client.TransactWriteItems(ctx, &dynamodb.TransactWriteItemsInput{
			ClientRequestToken: aws.String(token), TransactItems: []dynamodbtypes.TransactWriteItem{tokenPut("1", nil)},
			ReturnConsumedCapacity: mode, ReturnItemCollectionMetrics: metrics,
		})

		units := 0
		if repeat != nil {
			units = len(repeat.ConsumedCapacity)
		}

		return arnAnswer(err), units
	}

	t.Run("ItemCollectionMetrics", func(t *testing.T) {
		RunE2E(t, func(t *testing.T, client *dynamodb.Client) any {
			t.Helper()

			err, units := repeatWith(t, client, dynamodbtypes.ReturnConsumedCapacityNone, dynamodbtypes.ReturnItemCollectionMetricsSize)

			return map[string]any{"err": err, "units": units}
		})
	})

	consumedCapacity := func(t *testing.T, client *dynamodb.Client) string {
		t.Helper()

		err, units := repeatWith(t, client, dynamodbtypes.ReturnConsumedCapacityTotal, dynamodbtypes.ReturnItemCollectionMetricsNone)

		return fmt.Sprintf("%s %d", err, units)
	}

	t.Run("ConsumedCapacity", func(t *testing.T) {
		defOnEach(t, nil, consumedCapacity,
			equals("IdempotentParameterMismatchException: "+msgE2ETokenMismatch+" 0"), equals("OK 1"))
	})
}

// A call that did not apply its writes leaves its token free: a cancelled transaction and a
// rejected request, and the retry applies.
func TestE2E_TransactWriteClientRequestTokenIsKeptOnlyOnSuccess(t *testing.T) {
	failing := dynamodbtypes.TransactWriteItem{ConditionCheck: &dynamodbtypes.ConditionCheck{
		TableName:           aws.String(parityPokemonTable),
		Key:                 map[string]dynamodbtypes.AttributeValue{"id": &dynamodbtypes.AttributeValueMemberS{Value: "zzz"}},
		ConditionExpression: aws.String("attribute_exists(id)"),
	}}
	missingTable := dynamodbtypes.TransactWriteItem{Put: &dynamodbtypes.Put{
		TableName: aws.String("no-such-table"),
		Item:      map[string]dynamodbtypes.AttributeValue{"id": &dynamodbtypes.AttributeValueMemberS{Value: "1"}},
	}}
	noKey := dynamodbtypes.TransactWriteItem{Put: &dynamodbtypes.Put{
		TableName: aws.String(parityPokemonTable),
		Item:      map[string]dynamodbtypes.AttributeValue{"name": &dynamodbtypes.AttributeValueMemberS{Value: "x"}},
	}}

	for name, failed := range map[string]dynamodbtypes.TransactWriteItem{
		"Cancelled": failing, "MissingTable": missingTable, "MissingKey": noKey,
	} {
		t.Run(name, func(t *testing.T) {
			RunE2E(t, func(t *testing.T, client *dynamodb.Client) any {
				t.Helper()
				ctx := context.Background()

				parityCreatePokemonTable(ctx, t, client)

				token := uniqueToken("e2e")

				first := tokenCall(ctx, client, token, "", failed)
				retry := tokenCall(ctx, client, token, "", tokenPut("1", nil))
				again := tokenCall(ctx, client, token, "", tokenPut("1", nil))

				return map[string]any{"first": first, "retry": retry, "again": again, "items": tokenCount(ctx, t, client)}
			})
		})
	}
}

// A repeat reports read capacity: two strongly consistent reads of the item the request targets as
// it is stored now (the API reference). One item, any size: both engines agree.
func TestE2E_TransactWriteClientRequestTokenReplayBillsReads(t *testing.T) {
	RunE2E(t, func(t *testing.T, client *dynamodb.Client) any {
		t.Helper()
		ctx := context.Background()

		parityCreatePokemonTable(ctx, t, client)

		token := uniqueToken("e2e")

		big := tokenPut("1", map[string]dynamodbtypes.AttributeValue{
			"name": &dynamodbtypes.AttributeValueMemberS{Value: strings.Repeat("x", 5000)},
		})

		first := tokenCall(ctx, client, token, dynamodbtypes.ReturnConsumedCapacityTotal, big)
		repeat := tokenCall(ctx, client, token, dynamodbtypes.ReturnConsumedCapacityTotal, big)

		// The mode is a parameter of the token on minidyn (#470), so each mode has its own.
		noneToken, indexesToken := uniqueToken("e2e-none"), uniqueToken("e2e-indexes")

		tokenCall(ctx, client, noneToken, dynamodbtypes.ReturnConsumedCapacityNone, big)
		none := tokenCall(ctx, client, noneToken, dynamodbtypes.ReturnConsumedCapacityNone, big)

		tokenCall(ctx, client, indexesToken, dynamodbtypes.ReturnConsumedCapacityIndexes, big)

		indexes, err := client.TransactWriteItems(ctx, &dynamodb.TransactWriteItemsInput{
			ClientRequestToken: aws.String(indexesToken), TransactItems: []dynamodbtypes.TransactWriteItem{big},
			ReturnConsumedCapacity: dynamodbtypes.ReturnConsumedCapacityIndexes,
		})
		require.NoError(t, err)
		require.Len(t, indexes.ConsumedCapacity, 1)

		tokenDelete(ctx, t, client, "1")

		afterDelete := tokenCall(ctx, client, token, dynamodbtypes.ReturnConsumedCapacityTotal, big)

		return map[string]any{
			"first": first, "repeat": repeat, "none": none, "afterDelete": afterDelete,
			"indexesTotal": aws.ToFloat64(indexes.ConsumedCapacity[0].CapacityUnits),
			"indexesTable": aws.ToFloat64(indexes.ConsumedCapacity[0].Table.CapacityUnits),
		}
	})
}

// A repeat of several items of one table: the API reference says DynamoDB performs two reads of
// every item, and minidyn bills that (6 for three small items). DynamoDB Local bills the table
// once, 2, as it does the first call of such a transaction (see the transactional billing entry
// in e2e/README.md). The test asserts each engine.
func TestE2E_TransactWriteClientRequestTokenReplayBillsEveryItem(t *testing.T) {
	run := func(t *testing.T, endpoint string) float64 {
		t.Helper()

		ctx := context.Background()
		client := newTracedSDKClient(t, endpoint, &traceRecorder{})
		parityCreatePokemonTable(ctx, t, client)

		token := uniqueToken("e2e")

		items := []dynamodbtypes.TransactWriteItem{tokenPut("1", nil), tokenPut("2", nil), tokenPut("3", nil)}

		tokenCall(ctx, client, token, dynamodbtypes.ReturnConsumedCapacityTotal, items...)

		repeat := tokenCall(ctx, client, token, dynamodbtypes.ReturnConsumedCapacityTotal, items...)
		require.Equal(t, "ok", repeat.Err)

		return repeat.Units[parityPokemonTable]
	}

	t.Run("minidyn", func(t *testing.T) {
		require.Equal(t, 6.0, run(t, setupMinidynEndpoint(t)))
	})

	t.Run("dynamodb-local", func(t *testing.T) {
		require.Equal(t, 2.0, run(t, setupDynamoDBLocalEndpoint(t)))
	})
}

// A repeat of a token with other parameters and an unused name or value, or a placeholder key
// without its '#': both engines answer that ValidationException, before they look the token up, as
// real DynamoDB does (#470).
func TestE2E_TransactWriteClientRequestTokenMismatchVersusUnusedName(t *testing.T) {
	cases := map[string]func(put *dynamodbtypes.Put){
		"UnusedName": func(put *dynamodbtypes.Put) { put.ExpressionAttributeNames = map[string]string{"#n": "name"} },
		"UnusedValue": func(put *dynamodbtypes.Put) {
			put.ExpressionAttributeValues = map[string]dynamodbtypes.AttributeValue{":v": &dynamodbtypes.AttributeValueMemberS{Value: "x"}}
		},
		"NameKeyWithoutHash": func(put *dynamodbtypes.Put) { put.ExpressionAttributeNames = map[string]string{"n": "name"} },
	}

	for name, mutate := range cases {
		t.Run(name, func(t *testing.T) {
			RunE2E(t, func(t *testing.T, client *dynamodb.Client) string {
				t.Helper()

				ctx := context.Background()
				parityCreatePokemonTable(ctx, t, client)

				token := uniqueToken("e2e-unused-name")

				require.Equal(t, "ok", tokenCall(ctx, client, token, "", tokenPut("1", nil)).Err)

				other := tokenPut("2", nil)
				other.Put.ConditionExpression = aws.String("attribute_not_exists(id)")
				mutate(other.Put)

				return arnAnswer(tokenCallError(ctx, client, token, other))
			})
		})
	}
}

// slowTokenExpiryEnv enables the test of the end of the 10 minute window, which waits for it.
const slowTokenExpiryEnv = "MINIDYN_E2E_SLOW_TOKEN_EXPIRY" //nolint:gosec // an environment variable name, not a credential

// After its 10 minutes a token is free: the API reference says "any request with the same client
// token is treated as a new request". DynamoDB Local answers such a request with success and
// applies nothing, whatever its parameters, and never rejects it. minidyn follows the reference.
// The unit tests of core, server and aws-v2/client cover minidyn's window with an injected clock;
// this test waits for the real one on Local, so it runs only with MINIDYN_E2E_SLOW_TOKEN_EXPIRY=1
// (it takes about eleven minutes).
func TestE2E_TransactWriteClientRequestTokenExpiryOnLocal(t *testing.T) {
	if os.Getenv(slowTokenExpiryEnv) == "" {
		t.Skipf("takes about eleven minutes, set %s=1 and pass -timeout 20m to run it", slowTokenExpiryEnv)
	}

	ctx := context.Background()
	client := newTracedSDKClient(t, setupDynamoDBLocalEndpoint(t), &traceRecorder{})
	parityCreatePokemonTable(ctx, t, client)

	token := uniqueToken("e2e-expiry")

	require.Equal(t, "ok", tokenCall(ctx, client, token, "", tokenPut("1", nil)).Err)
	tokenDelete(ctx, t, client, "1")

	time.Sleep(core10MinutesAndABit)

	// Other parameters would be a mismatch inside the window; the reference says a new request.
	other := tokenCall(ctx, client, token, "", tokenPut("2", nil))

	// Local answers success and writes nothing.
	require.Equal(t, "ok", other.Err)
	require.Equal(t, int32(0), tokenCount(ctx, t, client), fmt.Sprintf("expired token on Local: %v", other))

	var apiErr smithy.APIError

	_, err := client.TransactWriteItems(ctx, &dynamodb.TransactWriteItemsInput{
		ClientRequestToken: aws.String(token), TransactItems: []dynamodbtypes.TransactWriteItem{tokenPut("3", nil)},
	})
	require.NotErrorAs(t, err, &apiErr)
}

const core10MinutesAndABit = 10*time.Minute + 30*time.Second

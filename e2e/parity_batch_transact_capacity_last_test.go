package e2e

import (
	"context"
	"strconv"
	"strings"
	"testing"

	"github.com/aws/aws-sdk-go-v2/aws"
	"github.com/aws/aws-sdk-go-v2/service/dynamodb"
	dynamodbtypes "github.com/aws/aws-sdk-go-v2/service/dynamodb/types"
	"github.com/stretchr/testify/require"
)

// bctlRun runs one call on the pokemons table, seeded with the item k1, and reports what it answered
// and the items stored afterwards.
func bctlRun(call func(ctx context.Context, c *dynamodb.Client) error) func(t *testing.T, client *dynamodb.Client) any {
	return func(t *testing.T, client *dynamodb.Client) any {
		t.Helper()

		ctx := context.Background()
		parityCreatePokemonTable(ctx, t, client)
		parityCreatePokemon(ctx, t, client, parityPokemon{ID: "k1", Type: "grass", Name: "x"})

		err := call(ctx, client)

		scan, scanErr := client.Scan(ctx, &dynamodb.ScanInput{TableName: aws.String(parityPokemonTable)})
		require.NoError(t, scanErr)

		return map[string]any{"error": fuzzErrString(err), "items": scan.Count}
	}
}

// DynamoDB Local accepts a ReturnConsumedCapacity outside INDEXES, TOTAL and NONE and answers as if it
// were NONE; minidyn rejects it, as the docs say (TestE2E_ConsumedCapacityInvalidMode, "Intentional
// divergences" in e2e/README.md), but only when nothing else in the request fails (#243, #448). Each
// case pairs the invalid value with another problem of a BatchWriteItem or a TransactWriteItems, and
// the answer is the one of that problem, with nothing written.
func TestE2E_BatchTransactWriteCapacityModeIsCheckedLast(t *testing.T) {
	bad := dynamodbtypes.ReturnConsumedCapacity("FOO")
	tbl := aws.String(parityPokemonTable)
	key := capacityKey
	text := map[string]dynamodbtypes.AttributeValue{":v": capacityStrValue("y")}

	missingTable := transactPut("m")
	missingTable.Put.TableName = aws.String("missing-table")

	badNumber := transactPut("n")
	badNumber.Put.Item["n"] = &dynamodbtypes.AttributeValueMemberN{Value: "abc"}

	conditionFails := transactPut("k1")
	conditionFails.Put.ConditionExpression = aws.String("attribute_not_exists(id)")

	unusedName := transactPut("u")
	unusedName.Put.ExpressionAttributeNames = map[string]string{"#n": "name"}

	unusedValue := transactPut("u")
	unusedValue.Put.ConditionExpression = aws.String("attribute_not_exists(id)")
	unusedValue.Put.ExpressionAttributeValues = text

	twoOperations := transactPut("two")
	twoOperations.Delete = &dynamodbtypes.Delete{TableName: tbl, Key: key("two")}

	checkFails := dynamodbtypes.TransactWriteItem{ConditionCheck: &dynamodbtypes.ConditionCheck{
		TableName: tbl, Key: key("k1"), ConditionExpression: aws.String("attribute_not_exists(id)"),
	}}
	updateFails := dynamodbtypes.TransactWriteItem{Update: &dynamodbtypes.Update{
		TableName: tbl, Key: key("k1"), UpdateExpression: aws.String("SET a = :v"),
		ConditionExpression:       aws.String("attribute_not_exists(id)"),
		ExpressionAttributeValues: text,
	}}
	deleteFails := dynamodbtypes.TransactWriteItem{Delete: &dynamodbtypes.Delete{
		TableName: tbl, Key: key("k1"), ConditionExpression: aws.String("attribute_not_exists(id)"),
	}}

	manyPuts := make([]dynamodbtypes.TransactWriteItem, 101)
	for i := range manyPuts {
		manyPuts[i] = transactPut(strconv.Itoa(i))
	}

	transact := func(items ...dynamodbtypes.TransactWriteItem) func(ctx context.Context, c *dynamodb.Client) error {
		return func(ctx context.Context, c *dynamodb.Client) error {
			_, err := c.TransactWriteItems(ctx, &dynamodb.TransactWriteItemsInput{TransactItems: items, ReturnConsumedCapacity: bad})

			return err
		}
	}

	put := func(id string) dynamodbtypes.WriteRequest {
		return dynamodbtypes.WriteRequest{PutRequest: &dynamodbtypes.PutRequest{Item: key(id)}}
	}
	del := func(id string) dynamodbtypes.WriteRequest {
		return dynamodbtypes.WriteRequest{DeleteRequest: &dynamodbtypes.DeleteRequest{Key: key(id)}}
	}
	batch := func(table string, reqs ...dynamodbtypes.WriteRequest) func(ctx context.Context, c *dynamodb.Client) error {
		return func(ctx context.Context, c *dynamodb.Client) error {
			_, err := c.BatchWriteItem(ctx, &dynamodb.BatchWriteItemInput{
				RequestItems:           map[string][]dynamodbtypes.WriteRequest{table: reqs},
				ReturnConsumedCapacity: bad,
			})

			return err
		}
	}

	noKey := dynamodbtypes.WriteRequest{PutRequest: &dynamodbtypes.PutRequest{
		Item: map[string]dynamodbtypes.AttributeValue{"name": capacityStrValue("x")},
	}}
	wrongKeyType := dynamodbtypes.WriteRequest{DeleteRequest: &dynamodbtypes.DeleteRequest{
		Key: map[string]dynamodbtypes.AttributeValue{"id": &dynamodbtypes.AttributeValueMemberN{Value: "1"}},
	}}

	tooMany := make([]dynamodbtypes.WriteRequest, 26)
	for i := range tooMany {
		tooMany[i] = put(strconv.Itoa(i))
	}

	tests := []struct {
		name string
		call func(ctx context.Context, c *dynamodb.Client) error
	}{
		{"TransactInvalidNumber", transact(transactPut("ok"), badNumber)},
		{"TransactMissingTable", transact(transactPut("ok"), missingTable)},
		{"TransactPutConditionFails", transact(transactPut("ok"), conditionFails)},
		{"TransactConditionCheckFails", transact(transactPut("ok"), checkFails)},
		{"TransactUpdateConditionFails", transact(transactPut("ok"), updateFails)},
		{"TransactDeleteConditionFails", transact(transactPut("ok"), deleteFails)},
		{"TransactUnusedName", transact(transactPut("ok"), unusedName)},
		{"TransactUnusedValue", transact(transactPut("ok"), unusedValue)},
		{"TransactDuplicateTarget", transact(transactPut("d"), transactPut("d"))},
		{"TransactTwoOperationsInOneItem", transact(transactPut("ok"), twoOperations)},
		{"TransactTooManyItems", transact(manyPuts...)},
		{"TransactEmptyList", transact()},
		{"BatchItemWithoutKey", batch(parityPokemonTable, put("ok"), noKey)},
		{"BatchDeleteWrongKeyType", batch(parityPokemonTable, put("ok"), wrongKeyType)},
		{"BatchMissingTable", batch("missing-table", put("ok"))},
		{"BatchDuplicateKeys", batch(parityPokemonTable, put("d"), del("d"))},
		{"BatchTooManyItems", batch(parityPokemonTable, tooMany...)},
		{"BatchEmptyRequests", batch(parityPokemonTable)},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) { RunE2E(t, bctlRun(tt.call)) })
	}
}

// A ClientRequestToken used before with other items is an IdempotentParameterMismatchException, and
// that wins over an invalid ReturnConsumedCapacity (#448). The message, empty on Local, is not compared
// (#470).
func TestE2E_TransactWriteTokenMismatchBeatsInvalidCapacityMode(t *testing.T) {
	RunE2E(t, func(t *testing.T, client *dynamodb.Client) any {
		t.Helper()

		ctx := context.Background()
		parityCreatePokemonTable(ctx, t, client)

		token := aws.String("capacity-last-token")

		_, err := client.TransactWriteItems(ctx, &dynamodb.TransactWriteItemsInput{
			ClientRequestToken: token, TransactItems: []dynamodbtypes.TransactWriteItem{transactPut("1")},
		})
		require.NoError(t, err)

		_, err = client.TransactWriteItems(ctx, &dynamodb.TransactWriteItemsInput{
			ClientRequestToken: token, TransactItems: []dynamodbtypes.TransactWriteItem{transactPut("2")},
			ReturnConsumedCapacity: dynamodbtypes.ReturnConsumedCapacity("FOO"),
		})

		scan, scanErr := client.Scan(ctx, &dynamodb.ScanInput{TableName: aws.String(parityPokemonTable)})
		require.NoError(t, scanErr)

		mismatch := strings.Replace(fuzzErrString(err), " "+msgE2ETokenMismatch, "", 1)

		return map[string]any{"error": mismatch, "items": scan.Count}
	})
}

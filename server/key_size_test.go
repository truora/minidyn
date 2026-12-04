package server

import (
	"context"
	"strings"
	"testing"

	"github.com/aws/aws-sdk-go-v2/aws"
	ddbtypes "github.com/aws/aws-sdk-go-v2/service/dynamodb/types"
	"github.com/stretchr/testify/require"
)

// A partition key value is at most 2048 bytes, a sort key value at most 1024, and the same limits
// apply to the key attributes of an index (#274). The texts are DynamoDB Local's.
const (
	primaryKeySizeText = "Hash primary key values must be under 2048 bytes, and range primary key values must be under 1024 bytes"
	indexKeySizeText   = "One or more parameter values were invalid: Size limit exceeded"
	rangeKeySizeText   = "One or more parameter values were invalid: Aggregated size of all range keys has exceeded the size limit of 1024 bytes"
)

func keySizeS(n int) *AttributeValue { return &AttributeValue{S: aws.String(strings.Repeat("a", n))} }

func keySizeB(n int) *AttributeValue { return &AttributeValue{B: make([]byte, n)} }

func keySizeClient(t *testing.T) *Client {
	t.Helper()

	client := NewClient()
	hash, rng := ddbtypes.KeyTypeHash, ddbtypes.KeyTypeRange
	all := &ddbtypes.Projection{ProjectionType: ddbtypes.ProjectionTypeAll}
	attr := func(name string) ddbtypes.AttributeDefinition {
		return ddbtypes.AttributeDefinition{AttributeName: aws.String(name), AttributeType: ddbtypes.ScalarAttributeTypeS}
	}
	key := func(name string, kt ddbtypes.KeyType) ddbtypes.KeySchemaElement {
		return ddbtypes.KeySchemaElement{AttributeName: aws.String(name), KeyType: kt}
	}

	_, err := client.CreateTable(context.Background(), &CreateTableInput{
		TableName:            aws.String("keysz"),
		BillingMode:          ddbtypes.BillingModePayPerRequest,
		KeySchema:            []ddbtypes.KeySchemaElement{key("pk", hash), key("sk", rng)},
		AttributeDefinitions: []ddbtypes.AttributeDefinition{attr("pk"), attr("sk"), attr("g"), attr("gs"), attr("l")},
		GlobalSecondaryIndexes: []ddbtypes.GlobalSecondaryIndex{{
			IndexName: aws.String("by-g"), KeySchema: []ddbtypes.KeySchemaElement{key("g", hash), key("gs", rng)}, Projection: all,
		}},
		LocalSecondaryIndexes: []ddbtypes.LocalSecondaryIndex{{
			IndexName: aws.String("by-l"), KeySchema: []ddbtypes.KeySchemaElement{key("pk", hash), key("l", rng)}, Projection: all,
		}},
	})
	require.NoError(t, err)

	return client
}

func keySizeItem(extra map[string]*AttributeValue) map[string]*AttributeValue {
	item := map[string]*AttributeValue{"pk": {S: aws.String("p")}, "sk": {S: aws.String("s")}}
	for k, v := range extra {
		item[k] = v
	}

	return item
}

func requireCancelled(t *testing.T, err error, reason, message string) {
	t.Helper()

	var tce *ddbtypes.TransactionCanceledException

	require.ErrorAs(t, err, &tce)
	require.Len(t, tce.CancellationReasons, 1)
	require.Equal(t, reason, aws.ToString(tce.CancellationReasons[0].Code))
	require.Equal(t, message, aws.ToString(tce.CancellationReasons[0].Message))
}

func TestServerKeySizeLimits(t *testing.T) {
	ctx := context.Background()
	client := keySizeClient(t)
	table := aws.String("keysz")

	// at the limits everything works
	atLimit := keySizeItem(map[string]*AttributeValue{"pk": keySizeS(2048), "sk": keySizeS(1024), "g": keySizeS(2048), "gs": keySizeS(1024), "l": keySizeS(1024)})
	_, err := client.PutItem(ctx, &PutItemInput{TableName: table, Item: atLimit})
	require.NoError(t, err)

	got, err := client.GetItem(ctx, &GetItemInput{TableName: table, Key: map[string]*AttributeValue{"pk": keySizeS(2048), "sk": keySizeS(1024)}})
	require.NoError(t, err)
	require.Len(t, got.Item, 5)

	// over the limit, a put is rejected with Local's text and nothing is stored
	over := map[string]struct {
		extra map[string]*AttributeValue
		want  string
	}{
		"hash":         {map[string]*AttributeValue{"pk": keySizeS(2049)}, primaryKeySizeText},
		"range":        {map[string]*AttributeValue{"sk": keySizeS(1025)}, primaryKeySizeText},
		"binary hash":  {map[string]*AttributeValue{"pk": keySizeB(2049)}, "One or more parameter values were invalid: Type mismatch for key"},
		"global hash":  {map[string]*AttributeValue{"g": keySizeS(2049)}, indexKeySizeText},
		"global range": {map[string]*AttributeValue{"g": keySizeS(1), "gs": keySizeS(1025)}, indexKeySizeText},
		"local range":  {map[string]*AttributeValue{"l": keySizeS(1025)}, indexKeySizeText},
	}

	for name, tt := range over {
		t.Run("Put "+name, func(t *testing.T) {
			_, putErr := client.PutItem(ctx, &PutItemInput{TableName: table, Item: keySizeItem(tt.extra)})
			require.Error(t, putErr)
			requireErrorMessagePrefix(t, putErr, "ValidationException", tt.want)
		})
	}

	scan, err := client.Scan(ctx, &ScanInput{TableName: table})
	require.NoError(t, err)
	require.Len(t, scan.Items, 1, "the rejected items are not stored")

	t.Run("Get, Delete, Update and BatchGet keys", func(t *testing.T) {
		for _, key := range []map[string]*AttributeValue{
			{"pk": keySizeS(2049), "sk": {S: aws.String("s")}},
			{"pk": {S: aws.String("p")}, "sk": keySizeS(1025)},
		} {
			_, err := client.GetItem(ctx, &GetItemInput{TableName: table, Key: key})
			requireErrorMessagePrefix(t, err, "ValidationException", primaryKeySizeText)

			_, err = client.DeleteItem(ctx, &DeleteItemInput{TableName: table, Key: key})
			requireErrorMessagePrefix(t, err, "ValidationException", primaryKeySizeText)

			_, err = client.UpdateItem(ctx, &UpdateItemInput{
				TableName: table, Key: key, UpdateExpression: aws.String("SET x = :v"),
				ExpressionAttributeValues: map[string]*AttributeValue{":v": {S: aws.String("1")}},
			})
			requireErrorMessagePrefix(t, err, "ValidationException", primaryKeySizeText)

			_, err = client.BatchGetItem(ctx, &BatchGetItemInput{RequestItems: map[string]KeysAndAttributes{"keysz": {Keys: []map[string]*AttributeValue{key}}}})
			requireErrorMessagePrefix(t, err, "ValidationException", primaryKeySizeText)
		}
	})

	t.Run("Update of an index key", func(t *testing.T) {
		key := map[string]*AttributeValue{"pk": keySizeS(2048), "sk": keySizeS(1024)}

		for attr, size := range map[string]int{"g": 2049, "gs": 1025, "l": 1025} {
			_, err := client.UpdateItem(ctx, &UpdateItemInput{
				TableName: table, Key: key, UpdateExpression: aws.String("SET " + attr + " = :v"),
				ExpressionAttributeValues: map[string]*AttributeValue{":v": keySizeS(size)},
			})
			requireErrorMessagePrefix(t, err, "ValidationException", indexKeySizeText)
		}

		_, err := client.UpdateItem(ctx, &UpdateItemInput{
			TableName: table, Key: key, UpdateExpression: aws.String("SET x = :v"),
			ExpressionAttributeValues: map[string]*AttributeValue{":v": keySizeS(5000)},
		})
		require.NoError(t, err, "a non key attribute has no key limit")
	})

	t.Run("BatchWriteItem", func(t *testing.T) {
		put := func(extra map[string]*AttributeValue) WriteRequest {
			return WriteRequest{PutRequest: &PutRequest{Item: keySizeItem(extra)}}
		}
		del := func(key map[string]*AttributeValue) WriteRequest {
			return WriteRequest{DeleteRequest: &DeleteRequest{Key: key}}
		}

		for name, req := range map[string]struct {
			req  WriteRequest
			want string
		}{
			"put hash":     {put(map[string]*AttributeValue{"pk": keySizeS(2049)}), primaryKeySizeText},
			"put range":    {put(map[string]*AttributeValue{"sk": keySizeS(1025)}), primaryKeySizeText},
			"put index":    {put(map[string]*AttributeValue{"g": keySizeS(2049)}), indexKeySizeText},
			"delete hash":  {del(map[string]*AttributeValue{"pk": keySizeS(2049), "sk": {S: aws.String("s")}}), primaryKeySizeText},
			"delete range": {del(map[string]*AttributeValue{"pk": {S: aws.String("p")}, "sk": keySizeS(1025)}), primaryKeySizeText},
		} {
			t.Run(name, func(t *testing.T) {
				_, err := client.BatchWriteItem(ctx, &BatchWriteItemInput{RequestItems: map[string][]WriteRequest{
					"keysz": {put(map[string]*AttributeValue{"pk": {S: aws.String("valid")}}), req.req},
				}})
				requireErrorMessagePrefix(t, err, "ValidationException", req.want)

				got, getErr := client.GetItem(ctx, &GetItemInput{TableName: table, Key: map[string]*AttributeValue{"pk": {S: aws.String("valid")}, "sk": {S: aws.String("s")}}})
				require.NoError(t, getErr)
				require.Empty(t, got.Item, "the valid request of a rejected batch is not written")
			})
		}
	})

	t.Run("TransactWriteItems", func(t *testing.T) {
		tx := func(item TransactWriteItem) error {
			_, err := client.TransactWriteItems(ctx, &TransactWriteItemsInput{TransactItems: []TransactWriteItem{item}})

			return err
		}
		overKey := map[string]*AttributeValue{"pk": keySizeS(2049), "sk": {S: aws.String("s")}}

		// an oversized primary key is the ValidationError reason of its item
		requireCancelled(t, tx(TransactWriteItem{Put: &Put{TableName: table, Item: keySizeItem(map[string]*AttributeValue{"pk": keySizeS(2049)})}}),
			"ValidationError", primaryKeySizeText)
		requireCancelled(t, tx(TransactWriteItem{Delete: &Delete{TableName: table, Key: overKey}}), "ValidationError", primaryKeySizeText)
		requireCancelled(t, tx(TransactWriteItem{Update: &Update{
			TableName: table, Key: overKey, UpdateExpression: aws.String("SET x = :v"),
			ExpressionAttributeValues: map[string]*AttributeValue{":v": {S: aws.String("1")}},
		}}), "ValidationError", primaryKeySizeText)

		requireCancelled(t, tx(TransactWriteItem{ConditionCheck: &ConditionCheck{
			TableName: table, Key: overKey, ConditionExpression: aws.String("attribute_exists(pk)"),
		}}), "ValidationError", primaryKeySizeText)
		requireCancelled(t, tx(TransactWriteItem{ConditionCheck: &ConditionCheck{
			TableName: table, Key: map[string]*AttributeValue{"pk": {N: aws.String("1")}, "sk": {S: aws.String("s")}},
			ConditionExpression: aws.String("attribute_exists(pk)"),
		}}), "ValidationError", "One or more parameter values were invalid: Type mismatch for key")

		// an oversized index key fails the request
		err := tx(TransactWriteItem{Put: &Put{TableName: table, Item: keySizeItem(map[string]*AttributeValue{"gs": keySizeS(1025), "g": keySizeS(1)})}})
		requireErrorMessagePrefix(t, err, "ValidationException", indexKeySizeText)

		// a TransactGetItems key over the limit is an error of the request
		_, err = client.TransactGetItems(ctx, &TransactGetItemsInput{TransactItems: []TransactGetItem{{Get: &Get{TableName: table, Key: overKey}}}})
		requireErrorMessagePrefix(t, err, "ValidationException", primaryKeySizeText)
	})
}

func TestServerQueryRangeKeySize(t *testing.T) {
	ctx := context.Background()
	client := keySizeClient(t)
	p := &AttributeValue{S: aws.String("p")}

	query := func(index, cond string, values map[string]*AttributeValue) error {
		in := &QueryInput{TableName: aws.String("keysz"), KeyConditionExpression: aws.String(cond), ExpressionAttributeValues: values}
		if index != "" {
			in.IndexName = aws.String(index)
		}

		_, err := client.Query(ctx, in)

		return err
	}

	require.NoError(t, query("", "pk = :a AND sk = :b", map[string]*AttributeValue{":a": p, ":b": keySizeS(1024)}))
	require.NoError(t, query("", "pk = :a", map[string]*AttributeValue{":a": keySizeS(3000)}), "a partition key is not measured")
	require.NoError(t, query("by-g", "g = :a", map[string]*AttributeValue{":a": keySizeS(3000)}))

	for name, tt := range map[string]struct {
		index, cond string
		values      map[string]*AttributeValue
	}{
		"table":       {"", "pk = :a AND sk = :b", map[string]*AttributeValue{":a": p, ":b": keySizeS(1025)}},
		"begins_with": {"", "pk = :a AND begins_with(sk, :b)", map[string]*AttributeValue{":a": p, ":b": keySizeS(1025)}},
		"between":     {"", "pk = :a AND sk BETWEEN :b AND :c", map[string]*AttributeValue{":a": p, ":b": keySizeS(1), ":c": keySizeS(1025)}},
		"binary":      {"", "pk = :a AND sk = :b", map[string]*AttributeValue{":a": p, ":b": keySizeB(1025)}},
		"global":      {"by-g", "g = :a AND gs = :b", map[string]*AttributeValue{":a": p, ":b": keySizeS(1025)}},
		"local":       {"by-l", "pk = :a AND l = :b", map[string]*AttributeValue{":a": p, ":b": keySizeS(1025)}},
	} {
		t.Run(name, func(t *testing.T) {
			requireErrorMessagePrefix(t, query(tt.index, tt.cond, tt.values), "ValidationException", rangeKeySizeText)
		})
	}

	// an ExclusiveStartKey is not measured
	_, err := client.Query(ctx, &QueryInput{
		TableName: aws.String("keysz"), KeyConditionExpression: aws.String("pk = :a"),
		ExpressionAttributeValues: map[string]*AttributeValue{":a": keySizeS(2049)},
		ExclusiveStartKey:         map[string]*AttributeValue{"pk": keySizeS(2049), "sk": {S: aws.String("s")}},
	})
	require.NoError(t, err)

	_, err = client.Scan(ctx, &ScanInput{
		TableName:         aws.String("keysz"),
		ExclusiveStartKey: map[string]*AttributeValue{"pk": p, "sk": keySizeS(1025)},
	})
	require.NoError(t, err)
}

// UpdateTable leaves an item whose new index key is over the limit out of the index, like the other
// key violations (#271, #274), and keeps it in the table.
func TestServerUpdateTableBackfillSkipsOversizedKeys(t *testing.T) {
	ctx := context.Background()
	client := NewClient()

	_, err := client.CreateTable(ctx, &CreateTableInput{
		TableName:   aws.String("bkf"),
		BillingMode: ddbtypes.BillingModePayPerRequest,
		KeySchema:   []ddbtypes.KeySchemaElement{{AttributeName: aws.String("id"), KeyType: ddbtypes.KeyTypeHash}},
		AttributeDefinitions: []ddbtypes.AttributeDefinition{
			{AttributeName: aws.String("id"), AttributeType: ddbtypes.ScalarAttributeTypeS},
		},
	})
	require.NoError(t, err)

	for id, v := range map[string]*AttributeValue{"ok": keySizeS(2048), "big": keySizeS(2049), "none": nil} {
		item := map[string]*AttributeValue{"id": {S: aws.String(id)}}
		if v != nil {
			item["big"] = v
		}

		_, err = client.PutItem(ctx, &PutItemInput{TableName: aws.String("bkf"), Item: item})
		require.NoError(t, err)
	}

	_, err = client.UpdateTable(ctx, &UpdateTableInput{
		TableName:            aws.String("bkf"),
		AttributeDefinitions: []ddbtypes.AttributeDefinition{{AttributeName: aws.String("big"), AttributeType: ddbtypes.ScalarAttributeTypeS}},
		GlobalSecondaryIndexUpdates: []ddbtypes.GlobalSecondaryIndexUpdate{{Create: &ddbtypes.CreateGlobalSecondaryIndexAction{
			IndexName:  aws.String("by-big"),
			KeySchema:  []ddbtypes.KeySchemaElement{{AttributeName: aws.String("big"), KeyType: ddbtypes.KeyTypeHash}},
			Projection: &ddbtypes.Projection{ProjectionType: ddbtypes.ProjectionTypeAll},
		}}},
	})
	require.NoError(t, err)

	indexed, err := client.Scan(ctx, &ScanInput{TableName: aws.String("bkf"), IndexName: aws.String("by-big")})
	require.NoError(t, err)
	require.Len(t, indexed.Items, 1)
	require.Equal(t, "ok", aws.ToString(indexed.Items[0]["id"].S))

	all, err := client.Scan(ctx, &ScanInput{TableName: aws.String("bkf")})
	require.NoError(t, err)
	require.Len(t, all.Items, 3)

	// the item that was left out still violates the index: updating it is rejected
	_, err = client.UpdateItem(ctx, &UpdateItemInput{
		TableName: aws.String("bkf"), Key: map[string]*AttributeValue{"id": {S: aws.String("big")}},
		UpdateExpression:          aws.String("SET x = :v"),
		ExpressionAttributeValues: map[string]*AttributeValue{":v": {S: aws.String("1")}},
	})
	requireErrorMessagePrefix(t, err, "ValidationException", indexKeySizeText)

	_, err = client.DeleteItem(ctx, &DeleteItemInput{TableName: aws.String("bkf"), Key: map[string]*AttributeValue{"id": {S: aws.String("big")}}})
	require.NoError(t, err)
}

// requireErrorMessagePrefix checks the code and that the message is DynamoDB's text, possibly
// followed by minidyn's detail after " | ".
func requireErrorMessagePrefix(t *testing.T, err error, code, text string) {
	t.Helper()

	require.Error(t, err)

	var apiErr interface {
		ErrorCode() string
		ErrorMessage() string
	}

	require.ErrorAs(t, err, &apiErr)
	require.Equal(t, code, apiErr.ErrorCode())

	msg, _, _ := strings.Cut(apiErr.ErrorMessage(), " | ")
	require.Equal(t, text, msg)
}

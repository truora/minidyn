package client

import (
	"context"
	"strconv"
	"strings"
	"testing"

	"github.com/aws/aws-sdk-go-v2/aws"
	"github.com/aws/aws-sdk-go-v2/service/dynamodb"
	ddbtypes "github.com/aws/aws-sdk-go-v2/service/dynamodb/types"
	"github.com/stretchr/testify/require"
)

// An attribute name is at least 1 character and at most 64 KB; the names of the attribute
// definitions of a table and those an index projects at most 255 bytes (#344). The texts and the
// bound of 65536 bytes are DynamoDB Local's.
const (
	emptyNameText    = "Empty attribute name"
	nameTooLargeText = "Attribute name is too large, must be less than 65536 bytes"
	namesInvalidText = "ExpressionAttributeNames contains invalid value: "
	keyNameSizeText  = "Names of key attributes and attributes projected into an index must be between 1 and 255 characters, inclusive"
)

func TestAttributeNameLimitsOfItems(t *testing.T) {
	ctx := context.Background()
	client := keySizeClient(t)
	table := aws.String("keysz")
	put := func(extra map[string]ddbtypes.AttributeValue) error {
		_, err := client.PutItem(ctx, &dynamodb.PutItemInput{TableName: table, Item: keySizeItem(extra)})

		return err
	}
	value := &ddbtypes.AttributeValueMemberS{Value: "x"}
	nested := func(name string) ddbtypes.AttributeValue {
		return &ddbtypes.AttributeValueMemberM{Value: map[string]ddbtypes.AttributeValue{name: value}}
	}

	require.NoError(t, put(map[string]ddbtypes.AttributeValue{strings.Repeat("a", 65535): value}), "a name of 65535 bytes is stored")

	requireErrorMessagePrefix(t, put(map[string]ddbtypes.AttributeValue{strings.Repeat("a", 65536): value}), "ValidationException", nameTooLargeText)
	requireErrorMessagePrefix(t, put(map[string]ddbtypes.AttributeValue{"m": nested(strings.Repeat("a", 65536))}), "ValidationException", nameTooLargeText)
	requireErrorMessagePrefix(t, put(map[string]ddbtypes.AttributeValue{"": value}), "ValidationException", emptyNameText)
	requireErrorMessagePrefix(t, put(map[string]ddbtypes.AttributeValue{"m": nested("")}), "ValidationException", emptyNameText)

	// an empty name comes before the numbers, the size and the key; a name that is too long, after the size
	requireErrorMessagePrefix(t, put(map[string]ddbtypes.AttributeValue{"": value, "x": &ddbtypes.AttributeValueMemberN{Value: "abc"}}), "ValidationException", emptyNameText)
	requireErrorMessagePrefix(t, put(map[string]ddbtypes.AttributeValue{"": value, "pk": keySizeS(2049)}), "ValidationException", emptyNameText)
	requireErrorMessagePrefix(t, put(map[string]ddbtypes.AttributeValue{strings.Repeat("a", 409601): value}), "ValidationException", putItemSizeText)

	// a batch and a transaction read the names like a put
	_, err := client.BatchWriteItem(ctx, &dynamodb.BatchWriteItemInput{RequestItems: map[string][]ddbtypes.WriteRequest{
		"keysz": {{PutRequest: &ddbtypes.PutRequest{Item: keySizeItem(map[string]ddbtypes.AttributeValue{"": value})}}},
	}})
	requireErrorMessagePrefix(t, err, "ValidationException", emptyNameText)

	_, err = client.TransactWriteItems(ctx, &dynamodb.TransactWriteItemsInput{TransactItems: []ddbtypes.TransactWriteItem{
		{Put: &ddbtypes.Put{TableName: table, Item: keySizeItem(map[string]ddbtypes.AttributeValue{"": value})}},
	}})
	requireErrorMessagePrefix(t, err, "ValidationException", emptyNameText)

	// a key and a start key
	key := map[string]ddbtypes.AttributeValue{"pk": &ddbtypes.AttributeValueMemberS{Value: "p"}, "sk": &ddbtypes.AttributeValueMemberS{Value: "s"}, "": value}
	_, err = client.GetItem(ctx, &dynamodb.GetItemInput{TableName: table, Key: key})
	requireErrorMessagePrefix(t, err, "ValidationException", emptyNameText)

	_, err = client.Scan(ctx, &dynamodb.ScanInput{TableName: table, ExclusiveStartKey: key})
	requireErrorMessagePrefix(t, err, "ValidationException", emptyNameText)

	// and the value bound to a placeholder
	_, err = client.Scan(ctx, &dynamodb.ScanInput{
		TableName: table, FilterExpression: aws.String("m = :v"), ExpressionAttributeValues: map[string]ddbtypes.AttributeValue{":v": nested("")},
	})
	requireErrorMessagePrefix(t, err, "ValidationException", "ExpressionAttributeValues contains invalid value: "+emptyNameText+" for key :v")
}

// The value of an ExpressionAttributeNames entry is checked in every operation that takes one,
// before the names no expression uses, and for an entry no expression uses.
func TestExpressionAttributeNamesLimits(t *testing.T) {
	ctx := context.Background()
	client := keySizeClient(t)
	table := aws.String("keysz")
	key := map[string]ddbtypes.AttributeValue{"pk": &ddbtypes.AttributeValueMemberS{Value: "p"}, "sk": &ddbtypes.AttributeValueMemberS{Value: "s"}}
	long, empty := map[string]string{"#n": strings.Repeat("a", 65536)}, map[string]string{"#n": ""}
	edge := map[string]string{"#n": strings.Repeat("a", 65535)}
	badKey := map[string]ddbtypes.AttributeValue{"pk": &ddbtypes.AttributeValueMemberN{Value: "1"}, "sk": key["sk"]}
	item := keySizeItem(nil)
	tooLong := namesInvalidText + nameTooLargeText + " for key #n"
	emptyText := namesInvalidText + emptyNameText + " for key #n"

	ops := map[string]func(names map[string]string) error{
		"PutItem": func(names map[string]string) error {
			_, err := client.PutItem(ctx, &dynamodb.PutItemInput{TableName: table, Item: item, ConditionExpression: aws.String("attribute_not_exists(#n)"), ExpressionAttributeNames: names})

			return err
		},
		"PutItemUnused": func(names map[string]string) error {
			_, err := client.PutItem(ctx, &dynamodb.PutItemInput{TableName: table, Item: item, ConditionExpression: aws.String("attribute_not_exists(zzz)"), ExpressionAttributeNames: names})

			return err
		},
		"DeleteItem": func(names map[string]string) error {
			_, err := client.DeleteItem(ctx, &dynamodb.DeleteItemInput{TableName: table, Key: key, ConditionExpression: aws.String("attribute_exists(#n)"), ExpressionAttributeNames: names})

			return err
		},
		"UpdateItem": func(names map[string]string) error {
			_, err := client.UpdateItem(ctx, &dynamodb.UpdateItemInput{TableName: table, Key: key, UpdateExpression: aws.String("REMOVE #n"), ExpressionAttributeNames: names})

			return err
		},
		"UpdateItemUnused": func(names map[string]string) error {
			_, err := client.UpdateItem(ctx, &dynamodb.UpdateItemInput{TableName: table, Key: key, UpdateExpression: aws.String("REMOVE zzz"), ExpressionAttributeNames: names})

			return err
		},
		"GetItem": func(names map[string]string) error {
			_, err := client.GetItem(ctx, &dynamodb.GetItemInput{TableName: table, Key: key, ProjectionExpression: aws.String("#n"), ExpressionAttributeNames: names})

			return err
		},
		"GetItemBeforeTheKey": func(names map[string]string) error {
			_, err := client.GetItem(ctx, &dynamodb.GetItemInput{TableName: table, Key: badKey, ProjectionExpression: aws.String("#n"), ExpressionAttributeNames: names})

			return err
		},
		"BatchGetItem": func(names map[string]string) error {
			_, err := client.BatchGetItem(ctx, &dynamodb.BatchGetItemInput{RequestItems: map[string]ddbtypes.KeysAndAttributes{
				"keysz": {Keys: []map[string]ddbtypes.AttributeValue{key}, ProjectionExpression: aws.String("#n"), ExpressionAttributeNames: names},
			}})

			return err
		},
		"Query": func(names map[string]string) error {
			_, err := client.Query(ctx, &dynamodb.QueryInput{
				TableName: table, KeyConditionExpression: aws.String("pk = :p"), FilterExpression: aws.String("attribute_exists(#n)"),
				ExpressionAttributeNames: names, ExpressionAttributeValues: map[string]ddbtypes.AttributeValue{":p": key["pk"]},
			})

			return err
		},
		"Scan": func(names map[string]string) error {
			_, err := client.Scan(ctx, &dynamodb.ScanInput{TableName: table, ProjectionExpression: aws.String("#n"), ExpressionAttributeNames: names})

			return err
		},
		"TransactGetItems": func(names map[string]string) error {
			_, err := client.TransactGetItems(ctx, &dynamodb.TransactGetItemsInput{TransactItems: []ddbtypes.TransactGetItem{
				{Get: &ddbtypes.Get{TableName: table, Key: badKey, ProjectionExpression: aws.String("#n"), ExpressionAttributeNames: names}},
			}})

			return err
		},
		"TransactWriteItemsUpdate": func(names map[string]string) error {
			_, err := client.TransactWriteItems(ctx, &dynamodb.TransactWriteItemsInput{TransactItems: []ddbtypes.TransactWriteItem{
				{Update: &ddbtypes.Update{TableName: table, Key: key, UpdateExpression: aws.String("REMOVE #n"), ExpressionAttributeNames: names}},
			}})

			return err
		},
		"TransactWriteItemsPut": func(names map[string]string) error {
			_, err := client.TransactWriteItems(ctx, &dynamodb.TransactWriteItemsInput{TransactItems: []ddbtypes.TransactWriteItem{
				{Put: &ddbtypes.Put{TableName: table, Item: item, ConditionExpression: aws.String("attribute_not_exists(#n)"), ExpressionAttributeNames: names}},
			}})

			return err
		},
		"TransactWriteItemsCheck": func(names map[string]string) error {
			_, err := client.TransactWriteItems(ctx, &dynamodb.TransactWriteItemsInput{TransactItems: []ddbtypes.TransactWriteItem{
				{ConditionCheck: &ddbtypes.ConditionCheck{TableName: table, Key: key, ConditionExpression: aws.String("attribute_exists(#n)"), ExpressionAttributeNames: names}},
			}})

			return err
		},
	}

	for name, op := range ops {
		t.Run(name, func(t *testing.T) {
			requireErrorMessagePrefix(t, op(long), "ValidationException", tooLong)
			requireErrorMessagePrefix(t, op(empty), "ValidationException", emptyText)

			if err := op(edge); err != nil {
				require.NotContains(t, err.Error(), nameTooLargeText, "a name of 65535 bytes is accepted")
			}
		})
	}

	// the names of an operation are checked after its item, its key and its numbers, in a put and an update
	value := &ddbtypes.AttributeValueMemberN{Value: "abc"}

	_, err := client.UpdateItem(ctx, &dynamodb.UpdateItemInput{
		TableName: table, Key: key, UpdateExpression: aws.String("SET #n = :v"), ExpressionAttributeNames: long,
		ExpressionAttributeValues: map[string]ddbtypes.AttributeValue{":v": value},
	})
	requireErrorMessagePrefix(t, err, "ValidationException", "ExpressionAttributeValues contains invalid value: A value provided cannot be converted into a number for key :v")

	_, err = client.PutItem(ctx, &dynamodb.PutItemInput{
		TableName: table, Item: keySizeItem(map[string]ddbtypes.AttributeValue{"pk": nil}), ConditionExpression: aws.String("attribute_not_exists(#n)"), ExpressionAttributeNames: long,
	})
	require.Error(t, err)
	require.NotContains(t, err.Error(), nameTooLargeText)
}

func TestTableAttributeNameLimits(t *testing.T) {
	ctx := context.Background()
	name := func(n int) string { return strings.Repeat("k", n) }
	hash := ddbtypes.KeyTypeHash
	str := ddbtypes.ScalarAttributeTypeS
	create := func(defs []string, mod func(*dynamodb.CreateTableInput)) error {
		in := &dynamodb.CreateTableInput{
			TableName: aws.String("names"), BillingMode: ddbtypes.BillingModePayPerRequest,
			KeySchema: []ddbtypes.KeySchemaElement{{AttributeName: aws.String("pk"), KeyType: hash}},
		}
		for _, d := range defs {
			in.AttributeDefinitions = append(in.AttributeDefinitions, ddbtypes.AttributeDefinition{AttributeName: aws.String(d), AttributeType: str})
		}

		if mod != nil {
			mod(in)
		}

		_, err := NewClient().CreateTable(ctx, in)

		return err
	}
	project := func(names ...string) func(*dynamodb.CreateTableInput) {
		return func(in *dynamodb.CreateTableInput) {
			in.GlobalSecondaryIndexes = []ddbtypes.GlobalSecondaryIndex{{
				IndexName: aws.String("gix"), KeySchema: []ddbtypes.KeySchemaElement{{AttributeName: aws.String("g"), KeyType: hash}},
				Projection: &ddbtypes.Projection{ProjectionType: ddbtypes.ProjectionTypeInclude, NonKeyAttributes: names},
			}}
		}
	}

	require.NoError(t, create([]string{"pk"}, nil))
	require.NoError(t, create([]string{name(255)}, func(in *dynamodb.CreateTableInput) { in.KeySchema[0].AttributeName = aws.String(name(255)) }))
	requireErrorMessagePrefix(t, create([]string{"pk", name(256)}, nil), "ValidationException", keyNameSizeText)
	requireErrorMessagePrefix(t, create([]string{"pk", strings.Repeat("é", 128)}, nil), "ValidationException", keyNameSizeText)
	requireErrorMessagePrefix(t, create([]string{"pk", ""}, nil), "ValidationException", keyNameSizeText)

	require.NoError(t, create([]string{"pk", "g"}, project(name(255))))
	requireErrorMessagePrefix(t, create([]string{"pk", "g"}, project(name(256))), "ValidationException", keyNameSizeText)
	requireErrorMessagePrefix(t, create([]string{"pk", "g"}, project("")), "ValidationException", keyNameSizeText)

	// UpdateTable: the definitions and the projection of the index it creates
	client := keySizeClient(t)
	update := func(def string, projected ...string) error {
		_, err := client.UpdateTable(ctx, &dynamodb.UpdateTableInput{
			TableName:            aws.String("keysz"),
			AttributeDefinitions: []ddbtypes.AttributeDefinition{{AttributeName: aws.String(def), AttributeType: str}},
			GlobalSecondaryIndexUpdates: []ddbtypes.GlobalSecondaryIndexUpdate{{Create: &ddbtypes.CreateGlobalSecondaryIndexAction{
				IndexName: aws.String("g2x"), KeySchema: []ddbtypes.KeySchemaElement{{AttributeName: aws.String(def), KeyType: hash}},
				Projection: &ddbtypes.Projection{ProjectionType: ddbtypes.ProjectionTypeInclude, NonKeyAttributes: projected},
			}}},
		})

		return err
	}

	requireErrorMessagePrefix(t, update(name(256), "a"), "ValidationException", keyNameSizeText)
	requireErrorMessagePrefix(t, update("g9", name(256)), "ValidationException", keyNameSizeText)
	require.NoError(t, update("g9", name(255)))
}

// An UpdateItem reads the names of its key like a GetItem: an empty one, at any depth, is reported
// ahead of the shape of the key (#344).
func TestUpdateItemKeyEmptyAttributeName(t *testing.T) {
	ctx := context.Background()
	client := keySizeClient(t)
	s := func(v string) ddbtypes.AttributeValue { return &ddbtypes.AttributeValueMemberS{Value: v} }
	empty := &ddbtypes.AttributeValueMemberM{Value: map[string]ddbtypes.AttributeValue{"": s("x")}}

	for name, key := range map[string]map[string]ddbtypes.AttributeValue{
		"beside the key":      {"pk": s("p"), "sk": s("s"), "": s("x")},
		"inside a value":      {"pk": s("p"), "sk": s("s"), "z": empty},
		"inside the hash key": {"pk": empty, "sk": s("s")},
		"alone":               {"": s("x")},
	} {
		_, err := client.UpdateItem(ctx, &dynamodb.UpdateItemInput{
			TableName: aws.String("keysz"), Key: key, UpdateExpression: aws.String("SET a = :v"),
			ExpressionAttributeValues: map[string]ddbtypes.AttributeValue{":v": s("x")},
		})
		requireErrorMessagePrefix(t, err, "ValidationException", emptyNameText)
		t.Log(name)
	}
}

// A BatchGetItem reads the attribute names of its keys with each key, ahead of the numbers, of an
// unknown table and of the limit, and after a duplicate between earlier keys (#344).
func TestBatchGetItemKeyEmptyAttributeName(t *testing.T) {
	ctx := context.Background()
	client := keySizeClient(t)
	s := func(v string) ddbtypes.AttributeValue { return &ddbtypes.AttributeValueMemberS{Value: v} }
	key := func(extra map[string]ddbtypes.AttributeValue) map[string]ddbtypes.AttributeValue {
		k := map[string]ddbtypes.AttributeValue{"pk": s("p"), "sk": s("s")}
		for name, v := range extra {
			k[name] = v
		}

		return k
	}
	empty := key(map[string]ddbtypes.AttributeValue{"": s("x")})
	nested := key(map[string]ddbtypes.AttributeValue{"z": &ddbtypes.AttributeValueMemberM{Value: map[string]ddbtypes.AttributeValue{"": s("x")}}})
	many := func(count int) []map[string]ddbtypes.AttributeValue {
		keys := make([]map[string]ddbtypes.AttributeValue, count)
		for i := range keys {
			keys[i] = map[string]ddbtypes.AttributeValue{"pk": s(strconv.Itoa(i)), "sk": s("s")}
		}

		return keys
	}

	tests := []struct {
		name  string
		table string
		keys  []map[string]ddbtypes.AttributeValue
		want  string
	}{
		{"top-level", "keysz", []map[string]ddbtypes.AttributeValue{empty}, emptyNameText},
		{"nested", "keysz", []map[string]ddbtypes.AttributeValue{nested}, emptyNameText},
		{"twice", "keysz", []map[string]ddbtypes.AttributeValue{empty, empty}, emptyNameText},
		{"unknown table", "nope", []map[string]ddbtypes.AttributeValue{empty}, emptyNameText},
		{"before a bad number", "keysz", []map[string]ddbtypes.AttributeValue{key(map[string]ddbtypes.AttributeValue{"": s("x"), "n": &ddbtypes.AttributeValueMemberN{Value: "abc"}})}, emptyNameText},
		{"101 keys", "keysz", many(101), "Too many items requested for the BatchGetItem call"},
		{"101 keys, the first empty", "keysz", append([]map[string]ddbtypes.AttributeValue{empty}, many(100)...), emptyNameText},
		{"101 keys, the last empty", "keysz", append(many(100), empty), emptyNameText},
		{"unknown table, 101 keys, one empty", "nope", append(many(100), empty), emptyNameText},
		{"a duplicate before it", "keysz", []map[string]ddbtypes.AttributeValue{many(1)[0], many(1)[0], empty}, "Provided list of item keys contains duplicates"},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			_, err := client.BatchGetItem(ctx, &dynamodb.BatchGetItemInput{RequestItems: map[string]ddbtypes.KeysAndAttributes{tt.table: {Keys: tt.keys}}})
			requireErrorMessagePrefix(t, err, "ValidationException", tt.want)
		})
	}
}

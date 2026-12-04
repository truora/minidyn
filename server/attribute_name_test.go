package server

import (
	"context"
	"strconv"
	"strings"
	"testing"

	"github.com/aws/aws-sdk-go-v2/aws"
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
	put := func(extra map[string]*AttributeValue) error {
		_, err := client.PutItem(ctx, &PutItemInput{TableName: table, Item: keySizeItem(extra)})

		return err
	}
	value := &AttributeValue{S: aws.String("x")}
	nested := func(name string) *AttributeValue {
		return &AttributeValue{M: map[string]*AttributeValue{name: value}}
	}

	require.NoError(t, put(map[string]*AttributeValue{strings.Repeat("a", 65535): value}), "a name of 65535 bytes is stored")

	requireErrorMessagePrefix(t, put(map[string]*AttributeValue{strings.Repeat("a", 65536): value}), "ValidationException", nameTooLargeText)
	requireErrorMessagePrefix(t, put(map[string]*AttributeValue{"m": nested(strings.Repeat("a", 65536))}), "ValidationException", nameTooLargeText)
	requireErrorMessagePrefix(t, put(map[string]*AttributeValue{"": value}), "ValidationException", emptyNameText)
	requireErrorMessagePrefix(t, put(map[string]*AttributeValue{"m": nested("")}), "ValidationException", emptyNameText)

	// an empty name comes before the numbers, the size and the key; a name that is too long, after the size
	requireErrorMessagePrefix(t, put(map[string]*AttributeValue{"": value, "x": {N: aws.String("abc")}}), "ValidationException", emptyNameText)
	requireErrorMessagePrefix(t, put(map[string]*AttributeValue{"": value, "pk": keySizeS(2049)}), "ValidationException", emptyNameText)
	requireErrorMessagePrefix(t, put(map[string]*AttributeValue{strings.Repeat("a", 409601): value}), "ValidationException", putItemSizeText)

	// a batch and a transaction read the names like a put
	_, err := client.BatchWriteItem(ctx, &BatchWriteItemInput{RequestItems: map[string][]WriteRequest{
		"keysz": {{PutRequest: &PutRequest{Item: keySizeItem(map[string]*AttributeValue{"": value})}}},
	}})
	requireErrorMessagePrefix(t, err, "ValidationException", emptyNameText)

	_, err = client.TransactWriteItems(ctx, &TransactWriteItemsInput{TransactItems: []TransactWriteItem{
		{Put: &Put{TableName: table, Item: keySizeItem(map[string]*AttributeValue{"": value})}},
	}})
	requireErrorMessagePrefix(t, err, "ValidationException", emptyNameText)

	// a key and a start key
	key := map[string]*AttributeValue{"pk": {S: aws.String("p")}, "sk": {S: aws.String("s")}, "": value}
	_, err = client.GetItem(ctx, &GetItemInput{TableName: table, Key: key})
	requireErrorMessagePrefix(t, err, "ValidationException", emptyNameText)

	_, err = client.Scan(ctx, &ScanInput{TableName: table, ExclusiveStartKey: key})
	requireErrorMessagePrefix(t, err, "ValidationException", emptyNameText)

	// and the value bound to a placeholder
	_, err = client.Scan(ctx, &ScanInput{
		TableName: table, FilterExpression: aws.String("m = :v"), ExpressionAttributeValues: map[string]*AttributeValue{":v": nested("")},
	})
	requireErrorMessagePrefix(t, err, "ValidationException", "ExpressionAttributeValues contains invalid value: "+emptyNameText+" for key :v")
}

// The value of an ExpressionAttributeNames entry is checked in every operation that takes one,
// before the names no expression uses, and for an entry no expression uses.
func TestExpressionAttributeNamesLimits(t *testing.T) {
	ctx := context.Background()
	client := keySizeClient(t)
	table := aws.String("keysz")
	key := map[string]*AttributeValue{"pk": {S: aws.String("p")}, "sk": {S: aws.String("s")}}
	long, empty := map[string]string{"#n": strings.Repeat("a", 65536)}, map[string]string{"#n": ""}
	edge := map[string]string{"#n": strings.Repeat("a", 65535)}
	badKey := map[string]*AttributeValue{"pk": {N: aws.String("1")}, "sk": key["sk"]}
	item := keySizeItem(nil)
	tooLong := namesInvalidText + nameTooLargeText + " for key #n"
	emptyText := namesInvalidText + emptyNameText + " for key #n"

	ops := map[string]func(names map[string]string) error{
		"PutItem": func(names map[string]string) error {
			_, err := client.PutItem(ctx, &PutItemInput{TableName: table, Item: item, ConditionExpression: aws.String("attribute_not_exists(#n)"), ExpressionAttributeNames: names})

			return err
		},
		"PutItemUnused": func(names map[string]string) error {
			_, err := client.PutItem(ctx, &PutItemInput{TableName: table, Item: item, ConditionExpression: aws.String("attribute_not_exists(zzz)"), ExpressionAttributeNames: names})

			return err
		},
		"DeleteItem": func(names map[string]string) error {
			_, err := client.DeleteItem(ctx, &DeleteItemInput{TableName: table, Key: key, ConditionExpression: aws.String("attribute_exists(#n)"), ExpressionAttributeNames: names})

			return err
		},
		"UpdateItem": func(names map[string]string) error {
			_, err := client.UpdateItem(ctx, &UpdateItemInput{TableName: table, Key: key, UpdateExpression: aws.String("REMOVE #n"), ExpressionAttributeNames: names})

			return err
		},
		"UpdateItemUnused": func(names map[string]string) error {
			_, err := client.UpdateItem(ctx, &UpdateItemInput{TableName: table, Key: key, UpdateExpression: aws.String("REMOVE zzz"), ExpressionAttributeNames: names})

			return err
		},
		"GetItem": func(names map[string]string) error {
			_, err := client.GetItem(ctx, &GetItemInput{TableName: table, Key: key, ProjectionExpression: aws.String("#n"), ExpressionAttributeNames: names})

			return err
		},
		"GetItemBeforeTheKey": func(names map[string]string) error {
			_, err := client.GetItem(ctx, &GetItemInput{TableName: table, Key: badKey, ProjectionExpression: aws.String("#n"), ExpressionAttributeNames: names})

			return err
		},
		"BatchGetItem": func(names map[string]string) error {
			_, err := client.BatchGetItem(ctx, &BatchGetItemInput{RequestItems: map[string]KeysAndAttributes{
				"keysz": {Keys: []map[string]*AttributeValue{key}, ProjectionExpression: aws.String("#n"), ExpressionAttributeNames: names},
			}})

			return err
		},
		"Query": func(names map[string]string) error {
			_, err := client.Query(ctx, &QueryInput{
				TableName: table, KeyConditionExpression: aws.String("pk = :p"), FilterExpression: aws.String("attribute_exists(#n)"),
				ExpressionAttributeNames: names, ExpressionAttributeValues: map[string]*AttributeValue{":p": key["pk"]},
			})

			return err
		},
		"Scan": func(names map[string]string) error {
			_, err := client.Scan(ctx, &ScanInput{TableName: table, ProjectionExpression: aws.String("#n"), ExpressionAttributeNames: names})

			return err
		},
		"TransactGetItems": func(names map[string]string) error {
			_, err := client.TransactGetItems(ctx, &TransactGetItemsInput{TransactItems: []TransactGetItem{
				{Get: &Get{TableName: table, Key: badKey, ProjectionExpression: aws.String("#n"), ExpressionAttributeNames: names}},
			}})

			return err
		},
		"TransactWriteItemsUpdate": func(names map[string]string) error {
			_, err := client.TransactWriteItems(ctx, &TransactWriteItemsInput{TransactItems: []TransactWriteItem{
				{Update: &Update{TableName: table, Key: key, UpdateExpression: aws.String("REMOVE #n"), ExpressionAttributeNames: names}},
			}})

			return err
		},
		"TransactWriteItemsPut": func(names map[string]string) error {
			_, err := client.TransactWriteItems(ctx, &TransactWriteItemsInput{TransactItems: []TransactWriteItem{
				{Put: &Put{TableName: table, Item: item, ConditionExpression: aws.String("attribute_not_exists(#n)"), ExpressionAttributeNames: names}},
			}})

			return err
		},
		"TransactWriteItemsCheck": func(names map[string]string) error {
			_, err := client.TransactWriteItems(ctx, &TransactWriteItemsInput{TransactItems: []TransactWriteItem{
				{ConditionCheck: &ConditionCheck{TableName: table, Key: key, ConditionExpression: aws.String("attribute_exists(#n)"), ExpressionAttributeNames: names}},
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
	value := &AttributeValue{N: aws.String("abc")}

	_, err := client.UpdateItem(ctx, &UpdateItemInput{
		TableName: table, Key: key, UpdateExpression: aws.String("SET #n = :v"), ExpressionAttributeNames: long,
		ExpressionAttributeValues: map[string]*AttributeValue{":v": value},
	})
	requireErrorMessagePrefix(t, err, "ValidationException", "ExpressionAttributeValues contains invalid value: A value provided cannot be converted into a number for key :v")

	_, err = client.PutItem(ctx, &PutItemInput{
		TableName: table, Item: keySizeItem(map[string]*AttributeValue{"pk": nil}), ConditionExpression: aws.String("attribute_not_exists(#n)"), ExpressionAttributeNames: long,
	})
	require.Error(t, err)
	require.NotContains(t, err.Error(), nameTooLargeText)
}

func TestTableAttributeNameLimits(t *testing.T) {
	ctx := context.Background()
	name := func(n int) string { return strings.Repeat("k", n) }
	hash := ddbtypes.KeyTypeHash
	str := ddbtypes.ScalarAttributeTypeS
	create := func(defs []string, mod func(*CreateTableInput)) error {
		in := &CreateTableInput{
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
	project := func(names ...string) func(*CreateTableInput) {
		return func(in *CreateTableInput) {
			in.GlobalSecondaryIndexes = []ddbtypes.GlobalSecondaryIndex{{
				IndexName: aws.String("gix"), KeySchema: []ddbtypes.KeySchemaElement{{AttributeName: aws.String("g"), KeyType: hash}},
				Projection: &ddbtypes.Projection{ProjectionType: ddbtypes.ProjectionTypeInclude, NonKeyAttributes: names},
			}}
		}
	}

	require.NoError(t, create([]string{"pk"}, nil))
	require.NoError(t, create([]string{name(255)}, func(in *CreateTableInput) { in.KeySchema[0].AttributeName = aws.String(name(255)) }))
	requireErrorMessagePrefix(t, create([]string{"pk", name(256)}, nil), "ValidationException", keyNameSizeText)
	requireErrorMessagePrefix(t, create([]string{"pk", strings.Repeat("é", 128)}, nil), "ValidationException", keyNameSizeText)
	requireErrorMessagePrefix(t, create([]string{"pk", ""}, nil), "ValidationException", keyNameSizeText)

	require.NoError(t, create([]string{"pk", "g"}, project(name(255))))
	requireErrorMessagePrefix(t, create([]string{"pk", "g"}, project(name(256))), "ValidationException", keyNameSizeText)
	requireErrorMessagePrefix(t, create([]string{"pk", "g"}, project("")), "ValidationException", keyNameSizeText)

	// UpdateTable: the definitions and the projection of the index it creates
	client := keySizeClient(t)
	update := func(def string, projected ...string) error {
		_, err := client.UpdateTable(ctx, &UpdateTableInput{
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
	s := func(v string) *AttributeValue { return &AttributeValue{S: aws.String(v)} }
	empty := &AttributeValue{M: map[string]*AttributeValue{"": s("x")}}

	for name, key := range map[string]map[string]*AttributeValue{
		"beside the key":      {"pk": s("p"), "sk": s("s"), "": s("x")},
		"inside a value":      {"pk": s("p"), "sk": s("s"), "z": empty},
		"inside the hash key": {"pk": empty, "sk": s("s")},
		"alone":               {"": s("x")},
	} {
		_, err := client.UpdateItem(ctx, &UpdateItemInput{
			TableName: aws.String("keysz"), Key: key, UpdateExpression: aws.String("SET a = :v"),
			ExpressionAttributeValues: map[string]*AttributeValue{":v": s("x")},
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
	s := func(v string) *AttributeValue { return &AttributeValue{S: aws.String(v)} }
	key := func(extra map[string]*AttributeValue) map[string]*AttributeValue {
		k := map[string]*AttributeValue{"pk": s("p"), "sk": s("s")}
		for name, v := range extra {
			k[name] = v
		}

		return k
	}
	empty := key(map[string]*AttributeValue{"": s("x")})
	nested := key(map[string]*AttributeValue{"z": {M: map[string]*AttributeValue{"": s("x")}}})
	many := func(count int) []map[string]*AttributeValue {
		keys := make([]map[string]*AttributeValue, count)
		for i := range keys {
			keys[i] = map[string]*AttributeValue{"pk": s(strconv.Itoa(i)), "sk": s("s")}
		}

		return keys
	}

	tests := []struct {
		name  string
		table string
		keys  []map[string]*AttributeValue
		want  string
	}{
		{"top-level", "keysz", []map[string]*AttributeValue{empty}, emptyNameText},
		{"nested", "keysz", []map[string]*AttributeValue{nested}, emptyNameText},
		{"twice", "keysz", []map[string]*AttributeValue{empty, empty}, emptyNameText},
		{"unknown table", "nope", []map[string]*AttributeValue{empty}, emptyNameText},
		{"before a bad number", "keysz", []map[string]*AttributeValue{key(map[string]*AttributeValue{"": s("x"), "n": {N: aws.String("abc")}})}, emptyNameText},
		{"101 keys", "keysz", many(101), "Too many items requested for the BatchGetItem call"},
		{"101 keys, the first empty", "keysz", append([]map[string]*AttributeValue{empty}, many(100)...), emptyNameText},
		{"101 keys, the last empty", "keysz", append(many(100), empty), emptyNameText},
		{"unknown table, 101 keys, one empty", "nope", append(many(100), empty), emptyNameText},
		{"a duplicate before it", "keysz", []map[string]*AttributeValue{many(1)[0], many(1)[0], empty}, "Provided list of item keys contains duplicates"},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			_, err := client.BatchGetItem(ctx, &BatchGetItemInput{RequestItems: map[string]KeysAndAttributes{tt.table: {Keys: tt.keys}}})
			requireErrorMessagePrefix(t, err, "ValidationException", tt.want)
		})
	}
}

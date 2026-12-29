package e2e

import (
	"context"
	"fmt"
	"strings"
	"testing"

	"github.com/aws/aws-sdk-go-v2/aws"
	"github.com/aws/aws-sdk-go-v2/service/dynamodb"
	dynamodbtypes "github.com/aws/aws-sdk-go-v2/service/dynamodb/types"
)

// Attribute name limits (#344): the developer guide's "Service, account, and table quotas" give an
// attribute name at least 1 character and at most 64 KB, and the names of key and projected
// attributes at most 255 bytes. DynamoDB Local words the rules as follows:
//
//   - the value of an ExpressionAttributeNames entry: "ExpressionAttributeNames contains invalid
//     value: Empty attribute name for key #n", or "...: Attribute name is too large, must be less
//     than 65536 bytes for key #n" from 65536 bytes up;
//   - an attribute name in an item, a key, a start key, or nested in a value: "Empty attribute name";
//   - the name of an attribute definition, or one projected by an index, outside 1 to 255 bytes:
//     "Names of key attributes and attributes projected into an index must be between 1 and 255
//     characters, inclusive" (it counts bytes).
//
// The names of an item over 50000 bytes are not comparable: Local's JSON parser stops there with a
// 500 (see TestE2E_AttributeName_LongItemNameDivergence). The cases use the tables of
// parity_empty_key_values_test.go.

const (
	anNameLimit = 65536
	anKeyLimit  = 255
)

func anName(n int) string { return strings.Repeat("a", n) }

// anNames are the values of an ExpressionAttributeNames entry the cases try.
func anNames() map[string]string {
	return map[string]string{
		"Long":          anName(anNameLimit),
		"MuchLonger":    anName(anNameLimit + 1000),
		"Empty":         "",
		"Edge":          anName(anNameLimit - 1),
		"MultibyteEdge": strings.Repeat("é", anNameLimit/2-1) + "a",
		"MultibyteOver": strings.Repeat("é", anNameLimit/2),
	}
}

type anFn = func(ctx context.Context, c *dynamodb.Client) error

func anUpdate(expr string, vals ekItem, names map[string]string, mod func(*dynamodb.UpdateItemInput)) anFn {
	return func(ctx context.Context, c *dynamodb.Client) error {
		in := &dynamodb.UpdateItemInput{
			TableName: aws.String(emptyKeyTable), Key: ekItem{"pk": ekS("a"), "sk": ekS("1")},
			UpdateExpression: aws.String(expr), ExpressionAttributeNames: names,
		}
		if len(vals) > 0 {
			in.ExpressionAttributeValues = vals
		}

		if mod != nil {
			mod(in)
		}

		_, err := c.UpdateItem(ctx, in)

		return err
	}
}

func anPut(item ekItem, cond string, names map[string]string, mod func(*dynamodb.PutItemInput)) anFn {
	return func(ctx context.Context, c *dynamodb.Client) error {
		in := &dynamodb.PutItemInput{TableName: aws.String(emptyKeyTable), Item: item, ExpressionAttributeNames: names}
		if cond != "" {
			in.ConditionExpression = aws.String(cond)
		}

		if mod != nil {
			mod(in)
		}

		_, err := c.PutItem(ctx, in)

		return err
	}
}

func anDelete(cond string, names map[string]string, mod func(*dynamodb.DeleteItemInput)) anFn {
	return func(ctx context.Context, c *dynamodb.Client) error {
		in := &dynamodb.DeleteItemInput{
			TableName: aws.String(emptyKeyTable), Key: ekItem{"pk": ekS("a"), "sk": ekS("1")},
			ExpressionAttributeNames: names,
		}
		if cond != "" {
			in.ConditionExpression = aws.String(cond)
		}

		if mod != nil {
			mod(in)
		}

		_, err := c.DeleteItem(ctx, in)

		return err
	}
}

func anGet(projection string, names map[string]string, mod func(*dynamodb.GetItemInput)) anFn {
	return func(ctx context.Context, c *dynamodb.Client) error {
		in := &dynamodb.GetItemInput{
			TableName: aws.String(emptyKeyTable), Key: ekItem{"pk": ekS("a"), "sk": ekS("1")},
			ProjectionExpression: aws.String(projection), ExpressionAttributeNames: names,
		}
		if mod != nil {
			mod(in)
		}

		_, err := c.GetItem(ctx, in)

		return err
	}
}

func anQuery(filter, projection string, names map[string]string, mod func(*dynamodb.QueryInput)) anFn {
	return func(ctx context.Context, c *dynamodb.Client) error {
		in := &dynamodb.QueryInput{
			TableName: aws.String(emptyKeyTable), KeyConditionExpression: aws.String("pk = :p"),
			ExpressionAttributeValues: ekItem{":p": ekS("a")}, ExpressionAttributeNames: names,
		}
		if filter != "" {
			in.FilterExpression = aws.String(filter)
		}

		if projection != "" {
			in.ProjectionExpression = aws.String(projection)
		}

		if mod != nil {
			mod(in)
		}

		_, err := c.Query(ctx, in)

		return err
	}
}

func anScan(filter, projection string, names map[string]string, mod func(*dynamodb.ScanInput)) anFn {
	return func(ctx context.Context, c *dynamodb.Client) error {
		in := &dynamodb.ScanInput{TableName: aws.String(emptyKeyTable), ExpressionAttributeNames: names}
		if filter != "" {
			in.FilterExpression = aws.String(filter)
		}

		if projection != "" {
			in.ProjectionExpression = aws.String(projection)
		}

		if mod != nil {
			mod(in)
		}

		_, err := c.Scan(ctx, in)

		return err
	}
}

func anBatchGet(projection string, names map[string]string, key ekItem) anFn {
	return func(ctx context.Context, c *dynamodb.Client) error {
		_, err := c.BatchGetItem(ctx, &dynamodb.BatchGetItemInput{RequestItems: map[string]dynamodbtypes.KeysAndAttributes{
			emptyKeyTable: {Keys: []map[string]dynamodbtypes.AttributeValue{key}, ProjectionExpression: aws.String(projection), ExpressionAttributeNames: names},
		}})

		return err
	}
}

func anTxGet(projection string, names map[string]string, key ekItem) anFn {
	return func(ctx context.Context, c *dynamodb.Client) error {
		_, err := c.TransactGetItems(ctx, &dynamodb.TransactGetItemsInput{TransactItems: []dynamodbtypes.TransactGetItem{
			{Get: &dynamodbtypes.Get{TableName: aws.String(emptyKeyTable), Key: key, ProjectionExpression: aws.String(projection), ExpressionAttributeNames: names}},
		}})

		return err
	}
}

var anKey1 = ekItem{"pk": ekS("a"), "sk": ekS("1")}

func anTxUpdate(expr string, vals ekItem, names map[string]string) dynamodbtypes.TransactWriteItem {
	return dynamodbtypes.TransactWriteItem{Update: &dynamodbtypes.Update{
		TableName: aws.String(emptyKeyTable), Key: anKey1, UpdateExpression: aws.String(expr),
		ExpressionAttributeValues: vals, ExpressionAttributeNames: names,
	}}
}

func anTxPut(item ekItem, cond string, names map[string]string) dynamodbtypes.TransactWriteItem {
	put := &dynamodbtypes.Put{TableName: aws.String(emptyKeyTable), Item: item}
	if cond != "" {
		put.ConditionExpression, put.ExpressionAttributeNames = aws.String(cond), names
	}

	return dynamodbtypes.TransactWriteItem{Put: put}
}

func anTxCheck(cond string, names map[string]string) dynamodbtypes.TransactWriteItem {
	return dynamodbtypes.TransactWriteItem{ConditionCheck: &dynamodbtypes.ConditionCheck{
		TableName: aws.String(emptyKeyTable), Key: anKey1, ConditionExpression: aws.String(cond), ExpressionAttributeNames: names,
	}}
}

func anTxDelete(cond string, names map[string]string) dynamodbtypes.TransactWriteItem {
	return dynamodbtypes.TransactWriteItem{Delete: &dynamodbtypes.Delete{
		TableName: aws.String(emptyKeyTable), Key: anKey1, ConditionExpression: aws.String(cond), ExpressionAttributeNames: names,
	}}
}

// The value of an ExpressionAttributeNames entry, in every operation that takes one. Local checks
// it for an entry no expression uses as well.
func TestE2E_AttributeName_ExpressionNames(t *testing.T) {
	var tests []ikCase

	for label, name := range anNames() {
		n := map[string]string{"#n": name}
		add := func(op string, fn anFn) { tests = append(tests, ikCase{op + label, fn}) }

		add("PutCondition", anPut(ksItemOf(nil), "attribute_not_exists(#n)", n, nil))
		add("PutUnused", anPut(ksItemOf(nil), "attribute_not_exists(zzz)", n, nil))
		add("DeleteCondition", anDelete("attribute_exists(#n)", n, nil))
		add("DeleteUnused", anDelete("attribute_exists(zzz)", n, nil))
		add("UpdateRemove", anUpdate("REMOVE #n", nil, n, nil))
		add("UpdateSet", anUpdate("SET #n = :v", ekItem{":v": ekS("x")}, n, nil))
		add("UpdateUnused", anUpdate("REMOVE zzz", nil, n, nil))
		add("UpdateCondition", anUpdate("REMOVE zzz", nil, n, func(in *dynamodb.UpdateItemInput) { in.ConditionExpression = aws.String("attribute_exists(#n)") }))
		add("GetProjection", anGet("#n", n, nil))
		add("GetUnused", anGet("zzz", n, nil))
		add("QueryFilter", anQuery("attribute_exists(#n)", "", n, nil))
		add("QueryProjection", anQuery("", "#n", n, nil))
		add("QueryUnused", anQuery("", "zzz", n, nil))
		add("ScanFilter", anScan("attribute_exists(#n)", "", n, nil))
		add("ScanProjection", anScan("", "#n", n, nil))
		add("ScanUnused", anScan("", "zzz", n, nil))
		add("BatchGetProjection", anBatchGet("#n", n, anKey1))
		add("BatchGetUnused", anBatchGet("zzz", n, anKey1))
		add("TransactGetProjection", anTxGet("#n", n, anKey1))
		add("TransactUpdate", ksTransact(anTxUpdate("REMOVE #n", nil, n)))
		add("TransactUpdateUnused", ksTransact(anTxUpdate("REMOVE zzz", nil, n)))
		add("TransactPutCondition", ksTransact(anTxPut(ksItemOf(nil), "attribute_not_exists(#n)", n)))
		add("TransactCheck", ksTransact(anTxCheck("attribute_exists(#n)", n)))
		add("TransactDelete", ksTransact(anTxDelete("attribute_exists(#n)", n)))
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) { RunE2E(t, recordedTexts(ekRun(tt.fn))) })
	}
}

// Where the rule comes among the other checks of a request, by operation. Which of several
// invalid entries Local reports is its own order (it does not give the lowest key for an empty
// name and a long one, and its hash order is not specified), so no case has two.
func TestE2E_AttributeName_ExpressionNamesOrder(t *testing.T) {
	ahead := map[string]enumAhead{
		"UpdateReturnValuesOnConditionCheckFailureEmpty": {enumBare(enumOnConditionFailure("X", "returnValuesOnConditionCheckFailure")), "api error ValidationException: ExpressionAttributeNames contains invalid value: Empty attribute name for key #n"},
		"UpdateReturnValuesOnConditionCheckFailureLong":  {enumBare(enumOnConditionFailure("X", "returnValuesOnConditionCheckFailure")), "api error ValidationException: ExpressionAttributeNames contains invalid value: Attribute name is too large, must be less than 65536 bytes for key #n"},
	}

	long := map[string]string{"#n": anName(anNameLimit)}
	empty := map[string]string{"#n": ""}
	over := &dynamodbtypes.AttributeValueMemberM{Value: ekItem{"k": ksS(isLimit)}}
	var tests []ikCase

	for label, n := range map[string]map[string]string{"Long": long, "Empty": empty} {
		add := func(op string, fn anFn) { tests = append(tests, ikCase{op + label, fn}) }
		badKey := ekItem{"pk": voN("1"), "sk": ekS("1")}
		missing := ekItem{"pk": ekS("a")}

		// UpdateItem: ReturnValues, the Key, the numbers and the size of the values, then the names;
		// before everything else of the expressions
		add("UpdateReturnValues", anUpdate("SET #n = :v", ekItem{":v": ekS("x")}, n, func(in *dynamodb.UpdateItemInput) { in.ReturnValues = "BAD" }))
		add("UpdateKeyType", anUpdate("SET #n = :v", ekItem{":v": ekS("x")}, n, func(in *dynamodb.UpdateItemInput) { in.Key = badKey }))
		add("UpdateKeyMissing", anUpdate("SET #n = :v", ekItem{":v": ekS("x")}, n, func(in *dynamodb.UpdateItemInput) { in.Key = missing }))
		add("UpdateNumber", anUpdate("SET #n = :v", ekItem{":v": voN("abc")}, n, nil))
		add("UpdateValueSize", anUpdate("SET #n = :v", ekItem{":v": over}, n, nil))
		add("UpdateReturnValuesOnConditionCheckFailure", anUpdate("SET #n = :v", ekItem{":v": ekS("x")}, n, func(in *dynamodb.UpdateItemInput) { in.ReturnValuesOnConditionCheckFailure = "X" }))
		add("UpdateSyntax", anUpdate("SET #n = :v :v", ekItem{":v": ekS("x")}, n, nil))
		add("UpdateUndeclaredName", anUpdate("SET #n = :v, #m = :v", ekItem{":v": ekS("x")}, n, nil))
		add("UpdateUndefinedValue", anUpdate("SET #n = :u", ekItem{":v": ekS("x")}, n, nil))
		add("UpdateUnusedValue", anUpdate("SET #n = :v", ekItem{":v": ekS("x"), ":w": ekS("x")}, n, nil))
		add("UpdateConditionSyntax", anUpdate("SET #n = :v", ekItem{":v": ekS("x")}, n, func(in *dynamodb.UpdateItemInput) { in.ConditionExpression = aws.String("a b") }))
		add("UpdateFailingCondition", anUpdate("SET #n = :v", ekItem{":v": ekS("x")}, n, func(in *dynamodb.UpdateItemInput) { in.ConditionExpression = aws.String("attribute_exists(zzz)") }))
		add("UpdateValueGrowsItem", anUpdate("SET #n = :v", ekItem{":v": ksS(isLimit)}, n, nil))

		// PutItem: ReturnValues, the item (numbers, size) and its key, then the names, before the
		// condition and its values
		add("PutReturnValues", anPut(ksItemOf(nil), "attribute_not_exists(#n)", n, func(in *dynamodb.PutItemInput) { in.ReturnValues = "BAD" }))
		add("PutItemNumber", anPut(ksItemOf(ekItem{"x": voN("abc")}), "attribute_not_exists(#n)", n, nil))
		add("PutItemSize", anPut(ksItemOf(ekItem{"n": ksS(isLimit)}), "attribute_not_exists(#n)", n, nil))
		add("PutKeyMissing", anPut(ksItemOf(ekItem{"pk": nil}), "attribute_not_exists(#n)", n, nil))
		add("PutKeyEmpty", anPut(ksItemOf(ekItem{"pk": ekS("")}), "attribute_not_exists(#n)", n, nil))
		add("PutIndexKeyEmpty", anPut(ksItemOf(ekItem{"g": ekS("")}), "attribute_not_exists(#n)", n, nil))
		add("PutIndexKeyType", anPut(ksItemOf(ekItem{"l": voN("1")}), "attribute_not_exists(#n)", n, nil))
		add("PutReturnValuesOnConditionCheckFailure", anPut(ksItemOf(nil), "attribute_not_exists(#n)", n, func(in *dynamodb.PutItemInput) { in.ReturnValuesOnConditionCheckFailure = "X" }))
		add("PutValueNumber", anPut(ksItemOf(nil), "#n = :v", n, func(in *dynamodb.PutItemInput) { in.ExpressionAttributeValues = ekItem{":v": voN("abc")} }))
		add("PutSyntax", anPut(ksItemOf(nil), "a b #n", n, nil))
		add("PutUndefinedValue", anPut(ksItemOf(nil), "#n = :u", n, nil))
		add("PutUndeclaredName", anPut(ksItemOf(nil), "attribute_not_exists(#m)", n, nil))

		// DeleteItem
		add("DeleteReturnValues", anDelete("attribute_exists(#n)", n, func(in *dynamodb.DeleteItemInput) { in.ReturnValues = "ALL_NEW" }))
		add("DeleteKeyType", anDelete("attribute_exists(#n)", n, func(in *dynamodb.DeleteItemInput) { in.Key = badKey }))
		add("DeleteKeyMissing", anDelete("attribute_exists(#n)", n, func(in *dynamodb.DeleteItemInput) { in.Key = missing }))
		add("DeleteReturnValuesOnConditionCheckFailure", anDelete("attribute_exists(#n)", n, func(in *dynamodb.DeleteItemInput) { in.ReturnValuesOnConditionCheckFailure = "X" }))
		add("DeleteValueNumber", anDelete("#n = :v", n, func(in *dynamodb.DeleteItemInput) { in.ExpressionAttributeValues = ekItem{":v": voN("abc")} }))
		add("DeleteSyntax", anDelete("a b #n", n, nil))
		add("DeleteUndeclaredName", anDelete("attribute_exists(#m)", n, nil))

		// GetItem and TransactGetItems read the names before the key; BatchGetItem reads the keys first
		add("GetKeyType", anGet("#n", n, func(in *dynamodb.GetItemInput) { in.Key = badKey }))
		add("GetKeyMissing", anGet("#n", n, func(in *dynamodb.GetItemInput) { in.Key = missing }))
		add("GetProjectionSyntax", anGet("#n,", n, nil))
		add("GetUndeclaredName", anGet("#n, #m", n, nil))
		add("BatchGetKeyType", anBatchGet("#n", n, badKey))
		add("BatchGetKeyMissing", anBatchGet("#n", n, missing))
		add("TransactGetKeyType", anTxGet("#n", n, badKey))
		add("TransactGetKeyMissing", anTxGet("#n", n, missing))

		// Query and Scan: after the index and, for a Scan, the Limit, ahead of the expressions
		add("QueryMissingIndex", anQuery("attribute_exists(#n)", "", n, func(in *dynamodb.QueryInput) { in.IndexName = aws.String("nope") }))
		add("QueryLimit", anQuery("attribute_exists(#n)", "", n, func(in *dynamodb.QueryInput) { in.Limit = aws.Int32(0) }))
		add("QuerySelectCountProjection", anQuery("", "#n", n, func(in *dynamodb.QueryInput) { in.Select = "COUNT" }))
		add("QueryFilterSyntax", anQuery("a b #n", "", n, nil))
		add("QueryUndeclaredName", anQuery("attribute_exists(#m)", "", n, nil))
		add("QueryUnusedValue", anQuery("attribute_exists(#n)", "", n, func(in *dynamodb.QueryInput) { in.ExpressionAttributeValues[":w"] = ekS("x") }))
		add("QueryValueNumber", anQuery("attribute_exists(#n)", "", n, func(in *dynamodb.QueryInput) { in.ExpressionAttributeValues[":w"] = voN("abc") }))
		add("QueryValueSize", anQuery("attribute_exists(#n)", "", n, func(in *dynamodb.QueryInput) { in.ExpressionAttributeValues[":w"] = over }))
		add("QueryNoKeyCondition", func(ctx context.Context, c *dynamodb.Client) error {
			_, err := c.Query(ctx, &dynamodb.QueryInput{TableName: aws.String(emptyKeyTable), FilterExpression: aws.String("attribute_exists(#n)"), ExpressionAttributeNames: n})

			return err
		})
		add("ScanLimit", anScan("attribute_exists(#n)", "", n, func(in *dynamodb.ScanInput) { in.Limit = aws.Int32(0) }))
		add("ScanSelectCountProjection", anScan("", "#n", n, func(in *dynamodb.ScanInput) { in.Select = "COUNT" }))
		add("ScanFilterSyntax", anScan("a b #n", "", n, nil))
		add("ScanUndeclaredName", anScan("attribute_exists(#m)", "", n, nil))
		add("ScanValueNumber", anScan("attribute_exists(#n)", "", n, func(in *dynamodb.ScanInput) { in.ExpressionAttributeValues = ekItem{":w": voN("abc")} }))

		// TransactWriteItems: the items in order, each one's numbers and names before the next
		// item and before every key of the request
		add("TransactUpdateKeyType", ksTransact(dynamodbtypes.TransactWriteItem{Update: &dynamodbtypes.Update{
			TableName: aws.String(emptyKeyTable), Key: badKey, UpdateExpression: aws.String("SET #n = :v"), ExpressionAttributeValues: ekItem{":v": ekS("x")}, ExpressionAttributeNames: n,
		}}))
		add("TransactUpdateNumber", ksTransact(anTxUpdate("SET #n = :v", ekItem{":v": voN("abc")}, n)))
		add("TransactUpdateSyntax", ksTransact(anTxUpdate("SET #n = :v :v", ekItem{":v": ekS("x")}, n)))
		add("TransactUpdateUndefinedValue", ksTransact(anTxUpdate("SET #n = :u", ekItem{":v": ekS("x")}, n)))
		add("TransactUpdateUnusedValue", ksTransact(anTxUpdate("SET #n = :v", ekItem{":v": ekS("x"), ":w": ekS("x")}, n)))
		add("TransactPutItemNumber", ksTransact(anTxPut(ksItemOf(ekItem{"x": voN("abc")}), "attribute_not_exists(#n)", n)))
		add("TransactPutItemSize", ksTransact(anTxPut(ksItemOf(ekItem{"n": ksS(isLimit)}), "attribute_not_exists(#n)", n)))
		add("TransactPutKeyMissing", ksTransact(anTxPut(ksItemOf(ekItem{"pk": nil}), "attribute_not_exists(#n)", n)))
		add("TransactKeyMissingThenNames", ksTransact(anTxPut(ksItemOf(ekItem{"pk": nil}), "", nil), anTxUpdate("SET #n = :v", ekItem{":v": ekS("x")}, n)))
		add("TransactNamesThenKeyMissing", ksTransact(anTxUpdate("SET #n = :v", ekItem{":v": ekS("x")}, n), anTxPut(ksItemOf(ekItem{"pk": nil}), "", nil)))
		add("TransactNumberThenNames", ksTransact(anTxPut(ksItemOf(ekItem{"x": voN("abc")}), "", nil), anTxUpdate("SET #n = :v", ekItem{":v": ekS("x")}, n)))
		add("TransactNamesThenNumber", ksTransact(anTxUpdate("SET #n = :v", ekItem{":v": ekS("x")}, n), anTxPut(ksItemOf(ekItem{"x": voN("abc")}), "", nil)))
		add("TransactNamesThenNoOperation", ksTransact(anTxUpdate("SET #n = :v", ekItem{":v": ekS("x")}, n), dynamodbtypes.TransactWriteItem{}))
		add("TransactNoOperationThenNames", ksTransact(dynamodbtypes.TransactWriteItem{}, anTxUpdate("SET #n = :v", ekItem{":v": ekS("x")}, n)))
		add("TransactNamesThenDuplicateKey", ksTransact(anTxUpdate("SET #n = :v", ekItem{":v": ekS("x")}, n), anTxUpdate("SET zz = :v", ekItem{":v": ekS("x")}, nil)))
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) { runMaskedEnumOrder(t, ahead, tt.name, "", ekRun(tt.fn)) })
	}
}

// The name of an attribute in an item, a key, a start key or a value is at least 1 character. Local
// reads it as it parses the request, so it comes ahead of the key of the item and the request's other
// checks, and ReturnValues is the only check before it. Against an invalid number or the size of the
// same item, or an invalid number in the same expression values, it is not stable: they are found as
// the attributes are read, so the one reported follows their order in the request, which the SDK
// takes from a Go map (the cases "PutBeforeNumber", "PutBeforeSize" and "UpdateValueMapBeforeNumber"
// failed intermittently, #341), so they are not asserted; minidyn reports the name.
func TestE2E_AttributeName_Empty(t *testing.T) {
	ahead := map[string]enumAhead{
		"PutBeforeReturnValuesOnConditionCheckFailure": {enumOne(enumOnConditionFailure("X", "returnValuesOnConditionCheckFailure")), "api error ValidationException: Empty attribute name"},
	}

	mp := func(name string) dynamodbtypes.AttributeValue {
		return &dynamodbtypes.AttributeValueMemberM{Value: ekItem{name: ekS("x")}}
	}
	lm := func(name string) dynamodbtypes.AttributeValue {
		return &dynamodbtypes.AttributeValueMemberL{Value: []dynamodbtypes.AttributeValue{mp(name)}}
	}
	scanFilter := func(vals ekItem) anFn {
		return anScan("m = :v", "", nil, func(in *dynamodb.ScanInput) { in.ExpressionAttributeValues = vals })
	}
	put := func(extra ekItem, mod func(*dynamodb.PutItemInput)) anFn { return anPut(ksItemOf(extra), "", nil, mod) }

	tests := []ikCase{
		{"PutTopLevel", put(ekItem{"": ekS("x")}, nil)},
		{"PutNestedMap", put(ekItem{"m": mp("")}, nil)},
		{"PutNestedListMap", put(ekItem{"m": lm("")}, nil)},
		{"PutDeeplyNested", put(ekItem{"m": &dynamodbtypes.AttributeValueMemberM{Value: ekItem{"a": mp("")}}}, nil)},
		{"PutNestedNameCounted", put(ekItem{"m": mp("a")}, nil)},
		{"BatchWritePut", ksBatch(emptyKeyTable, ksBatchPut(ksItemOf(ekItem{"": ekS("x")})))},
		{"BatchWriteSecondPut", ksBatch(emptyKeyTable, ksBatchPut(ksItemOf(nil)), ksBatchPut(ekItem{"pk": ekS("b"), "sk": ekS("2"), "": ekS("x")}))},
		{"TransactPut", ksTransact(isTxPut(ksItemOf(ekItem{"": ekS("x")})))},
		{"TransactPutAfterKeyMissing", ksTransact(isTxPut(ksItemOf(ekItem{"pk": nil})), isTxPut(ksItemOf(ekItem{"": ekS("x")})))},
		{"UpdateValueMap", anUpdate("SET n = :v", ekItem{":v": mp("")}, nil, nil)},
		{"UpdateValueListMap", anUpdate("SET n = :v", ekItem{":v": lm("")}, nil, nil)},
		{"PutConditionValueMap", anPut(ksItemOf(nil), "m = :v", nil, func(in *dynamodb.PutItemInput) { in.ExpressionAttributeValues = ekItem{":v": mp("")} })},
		{"ScanFilterValueMap", scanFilter(ekItem{":v": mp("")})},
		{"ScanFilterValueMapNameCounted", scanFilter(ekItem{":v": mp("a")})},
		{"TransactUpdateValueMap", ksTransact(anTxUpdate("SET n = :v", ekItem{":v": mp("")}, nil))},

		// ahead of the checks of the item and of the request
		{"PutReturnValuesFirst", put(ekItem{"": ekS("x")}, func(in *dynamodb.PutItemInput) { in.ReturnValues = "BAD" })},
		{"PutBeforeKey", put(ekItem{"": ekS("x"), "pk": nil}, nil)},
		{"PutBeforeIndexKey", put(ekItem{"": ekS("x"), "g": ekS("")}, nil)},
		{"PutBeforeReturnValuesOnConditionCheckFailure", put(ekItem{"": ekS("x")}, func(in *dynamodb.PutItemInput) { in.ReturnValuesOnConditionCheckFailure = "X" })},
		{"PutBeforeSyntax", put(ekItem{"": ekS("x")}, func(in *dynamodb.PutItemInput) { in.ConditionExpression = aws.String("a b") })},
		{"PutBeforeValueNumber", put(ekItem{"": ekS("x")}, func(in *dynamodb.PutItemInput) {
			in.ConditionExpression, in.ExpressionAttributeValues = aws.String("n = :v"), ekItem{":v": voN("abc")}
		})},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) { runEnumOrder(t, ahead, tt.name, "", ekRun(tt.fn)) })
	}
}

func anCreate(defs []dynamodbtypes.AttributeDefinition, schema []dynamodbtypes.KeySchemaElement, mod func(*dynamodb.CreateTableInput)) anFn {
	return func(ctx context.Context, c *dynamodb.Client) error {
		in := &dynamodb.CreateTableInput{
			TableName: aws.String("antable"), BillingMode: dynamodbtypes.BillingModePayPerRequest,
			KeySchema: schema, AttributeDefinitions: defs,
		}
		if mod != nil {
			mod(in)
		}

		_, err := c.CreateTable(ctx, in)

		return err
	}
}

func anDef(name string) dynamodbtypes.AttributeDefinition {
	return ekAttr(name, dynamodbtypes.ScalarAttributeTypeS)
}

// The names of the attribute definitions of a CreateTable, and of the attributes an index projects,
// are 1 to 255 bytes. Local does not look at the names of a key schema or of an index key: they are
// checked as definitions (a key whose definition is missing is reported as such). The name of a
// definition is checked in the entry's own order: its name, then whether it is a duplicate.
func TestE2E_AttributeName_TableKeys(t *testing.T) {
	hash, rng := dynamodbtypes.KeyTypeHash, dynamodbtypes.KeyTypeRange
	all := &dynamodbtypes.Projection{ProjectionType: dynamodbtypes.ProjectionTypeAll}
	include := func(names ...string) *dynamodbtypes.Projection {
		return &dynamodbtypes.Projection{ProjectionType: dynamodbtypes.ProjectionTypeInclude, NonKeyAttributes: names}
	}
	gsi := func(index, h string, p *dynamodbtypes.Projection) dynamodbtypes.GlobalSecondaryIndex {
		return dynamodbtypes.GlobalSecondaryIndex{IndexName: aws.String(index), KeySchema: []dynamodbtypes.KeySchemaElement{ekKey(h, hash)}, Projection: p}
	}
	pk := []dynamodbtypes.KeySchemaElement{ekKey("pk", hash)}
	withGSI := func(g ...dynamodbtypes.GlobalSecondaryIndex) func(*dynamodb.CreateTableInput) {
		return func(in *dynamodb.CreateTableInput) { in.GlobalSecondaryIndexes = g }
	}
	withLSI := func(p *dynamodbtypes.Projection) func(*dynamodb.CreateTableInput) {
		return func(in *dynamodb.CreateTableInput) {
			in.KeySchema = append(in.KeySchema, ekKey("sk", rng))
			in.AttributeDefinitions = append(in.AttributeDefinitions, anDef("sk"))
			in.LocalSecondaryIndexes = []dynamodbtypes.LocalSecondaryIndex{{
				IndexName: aws.String("lsi1"), KeySchema: []dynamodbtypes.KeySchemaElement{ekKey("pk", hash), ekKey("sk", rng)}, Projection: p,
			}}
		}
	}
	defs := func(names ...string) []dynamodbtypes.AttributeDefinition {
		out := make([]dynamodbtypes.AttributeDefinition, len(names))
		for i, n := range names {
			out[i] = anDef(n)
		}

		return out
	}
	k := func(n int) string { return strings.Repeat("k", n) }
	multi := strings.Repeat("é", 128)

	tests := []ikCase{
		// the name of a definition
		{"DefinitionAtLimit", anCreate(defs(k(anKeyLimit)), []dynamodbtypes.KeySchemaElement{ekKey(k(anKeyLimit), hash)}, nil)},
		{"DefinitionOverLimit", anCreate(defs(k(anKeyLimit+1)), []dynamodbtypes.KeySchemaElement{ekKey(k(anKeyLimit+1), hash)}, nil)},
		{"DefinitionMultibyteAtLimit", anCreate(defs(strings.Repeat("é", 127)+"a"), []dynamodbtypes.KeySchemaElement{ekKey(strings.Repeat("é", 127)+"a", hash)}, nil)},
		{"DefinitionMultibyteOver", anCreate(defs(multi), []dynamodbtypes.KeySchemaElement{ekKey(multi, hash)}, nil)},
		{"DefinitionEmpty", anCreate(defs("pk", ""), pk, nil)},
		{"RangeKeyAtLimit", anCreate(defs("pk", k(anKeyLimit)), []dynamodbtypes.KeySchemaElement{ekKey("pk", hash), ekKey(k(anKeyLimit), rng)}, nil)},
		{"RangeKeyOverLimit", anCreate(defs("pk", k(anKeyLimit+1)), []dynamodbtypes.KeySchemaElement{ekKey("pk", hash), ekKey(k(anKeyLimit+1), rng)}, nil)},
		{"UnusedDefinitionOverLimit", anCreate(defs("pk", k(anKeyLimit+1)), pk, nil)},
		{"GlobalIndexKeyAtLimit", anCreate(defs("pk", k(anKeyLimit)), pk, withGSI(gsi("gix", k(anKeyLimit), all)))},
		{"GlobalIndexKeyOverLimit", anCreate(defs("pk", k(anKeyLimit+1)), pk, withGSI(gsi("gix", k(anKeyLimit+1), all)))},
		{"LocalIndexKeyOverLimit", anCreate(defs("pk", "sk", k(anKeyLimit+1)), []dynamodbtypes.KeySchemaElement{ekKey("pk", hash), ekKey("sk", rng)}, func(in *dynamodb.CreateTableInput) {
			in.LocalSecondaryIndexes = []dynamodbtypes.LocalSecondaryIndex{{IndexName: aws.String("lix"), KeySchema: []dynamodbtypes.KeySchemaElement{ekKey("pk", hash), ekKey(k(anKeyLimit+1), rng)}, Projection: all}}
		})},

		// the key schema is not looked at: an undefined name is what is wrong with it
		{"SchemaNameOverLimitUndefined", anCreate(defs("pk"), []dynamodbtypes.KeySchemaElement{ekKey(k(anKeyLimit+1), hash)}, nil)},
		{"SchemaRangeOverLimitUndefined", anCreate(defs("pk"), []dynamodbtypes.KeySchemaElement{ekKey("pk", hash), ekKey(k(anKeyLimit+1), rng)}, nil)},
		{"GlobalIndexKeyOverLimitUndefined", anCreate(defs("pk"), pk, withGSI(gsi("gix", k(anKeyLimit+1), all)))},

		// the order: the entry's name before its duplicate, ahead of the key schema against the definitions
		{"DefinitionNameBeforeDuplicate", anCreate(defs("pk", k(anKeyLimit+1), k(anKeyLimit+1)), pk, nil)},
		{"DefinitionDuplicateBeforeName", anCreate(defs("pk", "pk", k(anKeyLimit+1)), pk, nil)},
		{"DefinitionBeforeCountMismatch", anCreate(defs("pk", k(anKeyLimit+1)), pk, nil)},
		{"DefinitionBeforeUndefinedKey", anCreate(defs(k(anKeyLimit+1)), pk, nil)},
		{"DefinitionBeforeKeyType", anCreate([]dynamodbtypes.AttributeDefinition{ekAttr(k(anKeyLimit+1), "X")}, []dynamodbtypes.KeySchemaElement{ekKey(k(anKeyLimit+1), hash)}, nil)},
		{"DefinitionBeforeThroughput", anCreate(defs(k(anKeyLimit+1)), []dynamodbtypes.KeySchemaElement{ekKey(k(anKeyLimit+1), hash)}, func(in *dynamodb.CreateTableInput) {
			in.BillingMode = dynamodbtypes.BillingModeProvisioned
			in.ProvisionedThroughput = &dynamodbtypes.ProvisionedThroughput{ReadCapacityUnits: aws.Int64(0), WriteCapacityUnits: aws.Int64(1)}
		})},
		{"NoDefinitionsFirst", anCreate(nil, []dynamodbtypes.KeySchemaElement{ekKey(k(anKeyLimit+1), hash)}, nil)},
		{"SameKeyTwiceFirst", anCreate(defs(k(anKeyLimit+1)), []dynamodbtypes.KeySchemaElement{ekKey(k(anKeyLimit+1), hash), ekKey(k(anKeyLimit+1), rng)}, nil)},
		{"NoHashKeyFirst", anCreate(defs(k(anKeyLimit+1)), []dynamodbtypes.KeySchemaElement{ekKey(k(anKeyLimit+1), rng)}, nil)},

		// the attributes an index projects
		{"GlobalProjectionAtLimit", anCreate(defs("pk", "g"), pk, withGSI(gsi("gix", "g", include(k(anKeyLimit)))))},
		{"GlobalProjectionOverLimit", anCreate(defs("pk", "g"), pk, withGSI(gsi("gix", "g", include(k(anKeyLimit+1)))))},
		{"GlobalProjectionMultibyteOver", anCreate(defs("pk", "g"), pk, withGSI(gsi("gix", "g", include(multi))))},
		{"GlobalProjectionEmpty", anCreate(defs("pk", "g"), pk, withGSI(gsi("gix", "g", include(""))))},
		{"GlobalProjectionSecondOver", anCreate(defs("pk", "g"), pk, withGSI(gsi("gix", "g", include("a", k(anKeyLimit+1)))))},
		{"LocalProjectionAtLimit", anCreate(defs("pk"), pk, withLSI(include(k(anKeyLimit))))},
		{"LocalProjectionOverLimit", anCreate(defs("pk"), pk, withLSI(include(k(anKeyLimit+1))))},
		{"LocalProjectionEmpty", anCreate(defs("pk"), pk, withLSI(include("")))},
		{"ProjectionOverUndefinedIndexKey", anCreate(defs("pk"), pk, withGSI(gsi("gix", "g", include(k(anKeyLimit+1)))))},
		{"ProjectionOverDuplicateIndex", anCreate(defs("pk", "g"), pk, withGSI(gsi("gix", "g", include(k(anKeyLimit+1))), gsi("gix", "g", all)))},
		{"ProjectionAfterIndexName", anCreate(defs("pk", "g"), pk, withGSI(gsi("a", "g", include(k(anKeyLimit+1)))))},
	}

	// UpdateTable: the definitions and the projection of a global index that it creates
	update := func(defs []dynamodbtypes.AttributeDefinition, index string, key string, p *dynamodbtypes.Projection) anFn {
		return func(ctx context.Context, c *dynamodb.Client) error {
			_, err := c.UpdateTable(ctx, &dynamodb.UpdateTableInput{
				TableName: aws.String(emptyKeyTable), AttributeDefinitions: defs,
				GlobalSecondaryIndexUpdates: []dynamodbtypes.GlobalSecondaryIndexUpdate{{Create: &dynamodbtypes.CreateGlobalSecondaryIndexAction{
					IndexName: aws.String(index), KeySchema: []dynamodbtypes.KeySchemaElement{ekKey(key, hash)}, Projection: p,
				}}},
			})

			return err
		}
	}

	tests = append(tests,
		ikCase{"UpdateIndexKeyAtLimit", update(defs(k(anKeyLimit)), "g2x", k(anKeyLimit), all)},
		ikCase{"UpdateIndexKeyOverLimit", update(defs(k(anKeyLimit+1)), "g2x", k(anKeyLimit+1), all)},
		ikCase{"UpdateIndexKeyEmpty", update(defs(""), "g2x", "", all)},
		ikCase{"UpdateIndexKeyOverLimitUndefined", update(defs("g9"), "g2x", k(anKeyLimit+1), all)},
		ikCase{"UpdateProjectionAtLimit", update(defs("g9"), "g2x", "g9", include(k(anKeyLimit)))},
		ikCase{"UpdateProjectionOverLimit", update(defs("g9"), "g2x", "g9", include(k(anKeyLimit+1)))},
		ikCase{"UpdateProjectionEmpty", update(defs("g9"), "g2x", "g9", include(""))},
		ikCase{"UpdateDefinitionBeforeIndexName", update(defs(k(anKeyLimit+1)), "a", k(anKeyLimit+1), all)},
		ikCase{"UpdateDefinitionBeforeExistingIndex", update(defs(k(anKeyLimit+1)), "by-g", k(anKeyLimit+1), all)},
		ikCase{"UpdateProjectionAfterIndexName", update(defs("g9"), "a", "g9", include(k(anKeyLimit+1)))},
	)

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) { RunE2E(t, ekRun(tt.fn)) })
	}
}

// An UpdateItem reads the attribute names of its Key like a GetItem or a DeleteItem: an empty one,
// beside the key or inside a value, is reported ahead of the shape of the key. GetItem and
// DeleteItem go through the same check as the UpdateItem (#344).
func TestE2E_AttributeName_EmptyInKey(t *testing.T) {
	nested := &dynamodbtypes.AttributeValueMemberM{Value: ekItem{"": ekS("x")}}
	keys := map[string]ekItem{
		"Beside":     {"pk": ekS("a"), "sk": ekS("1"), "": ekS("x")},
		"InAValue":   {"pk": ekS("a"), "sk": ekS("1"), "z": nested},
		"InTheHash":  {"pk": nested, "sk": ekS("1")},
		"Alone":      {"": ekS("x")},
		"BesideLast": {"pk": ekS("a"), "": ekS("x")},
	}

	var tests []ikCase

	for label, key := range keys {
		tests = append(tests,
			ikCase{"Update" + label, anUpdate("SET n = :v", ekItem{":v": ekS("x")}, nil, func(in *dynamodb.UpdateItemInput) { in.Key = key })},
			ikCase{"Get" + label, anGet("pk", nil, func(in *dynamodb.GetItemInput) { in.Key = key })},
			ikCase{"Delete" + label, anDelete("", nil, func(in *dynamodb.DeleteItemInput) { in.Key = key })},
		)
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) { RunE2E(t, ekRun(tt.fn)) })
	}
}

// A BatchGetItem reads the attribute names of each key with the key, ahead of the numbers, of an
// unknown table and of the 100 key limit, and after a duplicate between earlier keys (#344).
func TestE2E_AttributeName_EmptyInBatchGetKeys(t *testing.T) {
	nested := &dynamodbtypes.AttributeValueMemberM{Value: ekItem{"": ekS("x")}}
	empty := ekItem{"pk": ekS("a"), "sk": ekS("1"), "": ekS("x")}
	inValue := ekItem{"pk": ekS("a"), "sk": ekS("1"), "z": nested}
	badNumber := ekItem{"pk": ekS("a"), "sk": ekS("1"), "n": voN("abc")}
	plain := func(i int) ekItem { return ekItem{"pk": ekS(fmt.Sprint(i)), "sk": ekS("1")} }
	many := func(count int) []ekItem {
		keys := make([]ekItem, count)
		for i := range keys {
			keys[i] = plain(i)
		}

		return keys
	}
	batch := func(table string, keys ...ekItem) anFn {
		return func(ctx context.Context, c *dynamodb.Client) error {
			list := make([]map[string]dynamodbtypes.AttributeValue, len(keys))
			for i, k := range keys {
				list[i] = k
			}

			_, err := c.BatchGetItem(ctx, &dynamodb.BatchGetItemInput{RequestItems: map[string]dynamodbtypes.KeysAndAttributes{table: {Keys: list}}})

			return err
		}
	}

	tests := []ikCase{
		{"TopLevel", batch(emptyKeyTable, empty)},
		{"Nested", batch(emptyKeyTable, inValue)},
		{"Twice", batch(emptyKeyTable, empty, empty)},
		{"NestedTwice", batch(emptyKeyTable, inValue, inValue)},
		{"UnknownTable", batch("nope", empty)},
		{"BadNumberAlone", batch(emptyKeyTable, badNumber)},
		{"BadNumberTwice", batch(emptyKeyTable, badNumber, badNumber)},
		{"EmptyNameThenBadNumberKey", batch(emptyKeyTable, empty, badNumber)},
		{"BadNumberKeyThenEmptyName", batch(emptyKeyTable, badNumber, empty)},
		{"101Keys", batch(emptyKeyTable, many(101)...)},
		{"101KeysFirstEmpty", batch(emptyKeyTable, append([]ekItem{empty}, many(100)...)...)},
		{"101KeysLastEmpty", batch(emptyKeyTable, append(many(100), empty)...)},
		{"UnknownTable101KeysOneEmpty", batch("nope", append(many(100), empty)...)},
		{"DuplicateThenEmpty", batch(emptyKeyTable, plain(0), plain(0), empty)},
		{"EmptyThenDuplicate", batch(emptyKeyTable, empty, plain(0), plain(0))},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) { RunE2E(t, recordedTexts(ekRun(tt.fn))) })
	}
}

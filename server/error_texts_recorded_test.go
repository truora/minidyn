package server

import (
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"

	"github.com/stretchr/testify/require"
)

const (
	textNullBS      = "One or more parameter values were invalid: Binary sets may not contain null or empty values"
	textNullNS      = "One or more parameter values were invalid: Numeric sets may not contain null"
	textBadNumber   = "The parameter cannot be converted to a numeric value: abc"
	textOverflow    = "Number overflow. Attempting to store a number with magnitude larger than supported range"
	textNameTooLong = "Attribute name is too large, must be less than 65536 bytes"
	textDetected    = "1 validation error detected: "
	textNullItem    = "TransactItems can't be null"
	textToken       = textDetected + "Value at 'ClientRequestToken' failed to satisfy constraint: Member must have length "
	textEAV         = "ExpressionAttributeValues contains invalid value: "
)

// wireAnswer is what an error answer says, the message without minidyn's detail.
type wireAnswer struct {
	Type                string `json:"__type"`
	Message             string `json:"message"`
	CancellationReasons []struct{ Code, Message string }
}

func postWire(t *testing.T, url, op, body string) (int, wireAnswer, string) {
	t.Helper()

	status, raw := postRawJSON(t, url, op, body)

	var answer wireAnswer

	require.NoError(t, json.Unmarshal([]byte(raw), &answer), raw)

	answer.Message, _, _ = strings.Cut(answer.Message, " | ")

	return status, answer, raw
}

func newTextsServer(t *testing.T) string {
	t.Helper()

	ts := httptest.NewServer(NewServer())
	t.Cleanup(ts.Close)

	status, _, raw := postWire(t, ts.URL, "CreateTable", `{"TableName":"texts","BillingMode":"PAY_PER_REQUEST",
		"AttributeDefinitions":[{"AttributeName":"pk","AttributeType":"S"},{"AttributeName":"g","AttributeType":"S"},
			{"AttributeName":"l","AttributeType":"S"}],
		"KeySchema":[{"AttributeName":"pk","KeyType":"HASH"}],
		"GlobalSecondaryIndexes":[{"IndexName":"by-g","KeySchema":[{"AttributeName":"g","KeyType":"HASH"}],"Projection":{"ProjectionType":"ALL"}},
			{"IndexName":"by-l","KeySchema":[{"AttributeName":"pk","KeyType":"HASH"},{"AttributeName":"l","KeyType":"RANGE"}],"Projection":{"ProjectionType":"ALL"}}]}`)
	require.Equal(t, http.StatusOK, status, raw)

	return ts.URL
}

// The texts of real DynamoDB (#472), as docs/verification/real-dynamodb-2026-12-10.md records them.
func TestErrorTextsAsRecorded(t *testing.T) {
	url := newTextsServer(t)
	long := strings.Repeat("n", 65536)

	const (
		key = `"TableName":"texts","Key":{"pk":{"S":"a"}},`
		put = `"TableName":"texts","Item":{"pk":{"S":"a"},`
		upd = key + `"UpdateExpression":"SET x = :v",`
		// a bad number beside a null set member: ItemNullBinarySet
		besideNull = `{"L":[{"N":"abc"},{"SS":[null]}]}`
		values     = `"ExpressionAttributeValues":{":v":` + besideNull + `}`
		wrapped    = textEAV + textBadNumber + " for key :v"
	)

	for _, tt := range []struct{ name, op, body, want string }{
		{"BesideNullInItem", "PutItem", put + `"x":` + besideNull + `}`, textBadNumber},
		{"BesideNullInPutValues", "PutItem", put + `"x":{"S":"x"}},"ConditionExpression":"x = :v",` + values, wrapped},
		{"BesideNullInUpdateValues", "UpdateItem", upd + values, wrapped},
		{"BesideNullInDeleteValues", "DeleteItem", key + `"ConditionExpression":"x = :v",` + values, wrapped},
		{"BesideNullInScanValues", "Scan", `"TableName":"texts","FilterExpression":"x = :v",` + values, wrapped},
		{
			"BesideNullNumberSetInAnotherValue", "UpdateItem",
			key + `"UpdateExpression":"SET x = :v, y = :w","ExpressionAttributeValues":{":v":{"N":"abc"},":w":{"M":{"a":{"NS":[null]}}}}`, wrapped,
		},

		{"NullBSInItem", "PutItem", put + `"x":{"BS":[null]}}`, textNullBS},
		{"NullNSInItem", "PutItem", put + `"x":{"NS":[null]}}`, textNullNS},
		{"NullBSInValues", "UpdateItem", upd + `"ExpressionAttributeValues":{":v":{"BS":[null]}}`, textEAV + textNullBS + " for key :v"},
		{"NullNSInValues", "UpdateItem", upd + `"ExpressionAttributeValues":{":v":{"NS":[null]}}`, textEAV + textNullNS + " for key :v"},
		{"NullBSInKey", "GetItem", `"TableName":"texts","Key":{"pk":{"BS":[null]}}`, textNullBS},

		{"BadNumberInItem", "PutItem", put + `"x":{"N":"abc"}}`, textDetected + textBadNumber},
		{"BadNumberInPutValues", "PutItem", put + `"x":{"S":"x"}},"ConditionExpression":"x = :v","ExpressionAttributeValues":{":v":{"N":"abc"}}`, textDetected + textBadNumber},
		{"BadNumberInUpdateValues", "UpdateItem", upd + `"ExpressionAttributeValues":{":v":{"N":"abc"}}`, textDetected + textBadNumber},
		{"BadNumberInDeleteValues", "DeleteItem", key + `"ConditionExpression":"x = :v","ExpressionAttributeValues":{":v":{"N":"abc"}}`, textBadNumber},
		{"BadNumberInScanValues", "Scan", `"TableName":"texts","FilterExpression":"x = :v","ExpressionAttributeValues":{":v":{"N":"abc"}}`, textBadNumber},
		{"BadNumberInGetKey", "GetItem", `"TableName":"texts","Key":{"pk":{"N":"abc"}}`, textBadNumber},
		{"BadNumberInDeleteKey", "DeleteItem", `"TableName":"texts","Key":{"pk":{"N":"abc"}}`, textBadNumber},
		{"BadNumberInBatchGetKey", "BatchGetItem", `"RequestItems":{"texts":{"Keys":[{"pk":{"N":"abc"}}]}}`, textBadNumber},
		{"BadNumberInBatchPut", "BatchWriteItem", `"RequestItems":{"texts":[{"PutRequest":{"Item":{"pk":{"S":"a"},"x":{"N":"abc"}}}}]}`, textBadNumber},
		{"BadNumberInTransactPut", "TransactWriteItems", `"TransactItems":[{"Put":{` + put + `"x":{"N":"abc"}}}}]`, textBadNumber},

		{"OverflowInItem", "PutItem", put + `"x":{"N":"1e126"}}`, textDetected + textOverflow},
		{"OverflowInUpdateValues", "UpdateItem", upd + `"ExpressionAttributeValues":{":v":{"N":"1e126"}}`, textDetected + textOverflow},

		{"NameTooLongInItem", "PutItem", put + `"` + long + `":{"S":"x"}}`, textDetected + textNameTooLong},
		{"NestedNameTooLongInItem", "PutItem", put + `"m":{"M":{"` + long + `":{"S":"x"}}}}`, textDetected + textNameTooLong},
		{
			"NameTooLongAlias", "UpdateItem", key + `"UpdateExpression":"SET #t = :v","ExpressionAttributeNames":{"#t":"` + long + `"},"ExpressionAttributeValues":{":v":{"S":"x"}}`,
			textDetected + textNameTooLong + " for key #t",
		},

		{"NullWriteEntry", "TransactWriteItems", `"TransactItems":[null]`, textNullItem},
		{"NullWriteEntryAfterPut", "TransactWriteItems", `"TransactItems":[{"Put":{` + put + `"x":{"S":"x"}}}},null]`, textNullItem},
		{"NullGetEntry", "TransactGetItems", `"TransactItems":[null]`, textNullItem},
		{"NullGetEntryBeforeGet", "TransactGetItems", `"TransactItems":[null,{"Get":{"TableName":"texts","Key":{"pk":{"S":"a"}}}}]`, textNullItem},

		{"EmptyToken", "TransactWriteItems", `"ClientRequestToken":"","TransactItems":[{"Put":{` + put + `"x":{"S":"x"}}}}]`, textToken + "greater than or equal to 1"},
		{"LongToken", "TransactWriteItems", `"ClientRequestToken":"` + strings.Repeat("a", 37) + `","TransactItems":[{"Put":{` + put + `"x":{"S":"x"}}}}]`, textToken + "less than or equal to 36"},

		{"IndexKeyType", "PutItem", put + `"g":{"N":"1"}}`, "One or more parameter values were invalid: Type mismatch for Index Key g Expected: S Actual: N IndexName: by-g"},
		{
			"IndexKeySize", "PutItem", put + `"l":{"S":"` + strings.Repeat("l", 1025) + `"}}`,
			"One or more parameter values were invalid: Size limit exceeded for Index Key l Actual Size: 1025 bytes Max Size: 1024 bytes IndexName: by-l",
		},
	} {
		t.Run(tt.name, func(t *testing.T) {
			status, answer, raw := postWire(t, url, tt.op, "{"+tt.body+"}")

			require.Equal(t, http.StatusBadRequest, status, raw)
			require.Contains(t, answer.Type, "ValidationException")
			require.Equal(t, tt.want, answer.Message)
		})
	}
}

func TestIndexKeyCancellationReasonTextsAsRecorded(t *testing.T) {
	url := newTextsServer(t)

	status, answer, raw := postWire(t, url, "TransactWriteItems",
		`{"TransactItems":[{"Put":{"TableName":"texts","Item":{"pk":{"S":"a"},"g":{"N":"1"}}}}]}`)

	require.Equal(t, http.StatusBadRequest, status, raw)
	require.Len(t, answer.CancellationReasons, 1, raw)
	require.Equal(t, "ValidationError", answer.CancellationReasons[0].Code)
	require.Equal(t, "One or more parameter values were invalid: Type mismatch for Index Key g Expected: S Actual: N IndexName: by-g",
		answer.CancellationReasons[0].Message)
}

func TestIndexCapacityTextsAsRecorded(t *testing.T) {
	url := newTextsServer(t)

	const (
		defs = `"AttributeDefinitions":[{"AttributeName":"pk","AttributeType":"S"},{"AttributeName":"f","AttributeType":"S"}],`
		gsi  = `"GlobalSecondaryIndexUpdates":[{"Create":{"IndexName":"fresh","KeySchema":[{"AttributeName":"f","KeyType":"HASH"}],"Projection":{"ProjectionType":"ALL"}`
		pt   = `"ProvisionedThroughput":{"ReadCapacityUnits":1,"WriteCapacityUnits":1}`
	)

	status, _, raw := postWire(t, url, "CreateTable", `{"TableName":"provisioned",`+pt+`,
		"AttributeDefinitions":[{"AttributeName":"pk","AttributeType":"S"}],"KeySchema":[{"AttributeName":"pk","KeyType":"HASH"}]}`)
	require.Equal(t, http.StatusOK, status, raw)

	requireText := func(op, body, want string) {
		t.Helper()

		status, answer, raw := postWire(t, url, op, body)

		require.Equal(t, http.StatusBadRequest, status, raw)
		require.Equal(t, want, answer.Message)
	}

	requireText("UpdateTable", `{"TableName":"provisioned",`+defs+gsi+`}}]}`,
		"One or more parameter values were invalid: Both ReadCapacityUnits and WriteCapacityUnits must be specified for index: fresh")
	requireText("UpdateTable", `{"TableName":"texts",`+defs+gsi+`,`+pt+`}}]}`,
		"One or more parameter values were invalid: Neither ReadCapacityUnits nor WriteCapacityUnits can be specified for index: fresh when BillingMode is PAY_PER_REQUEST")
	requireText("UpdateTable", `{"TableName":"texts","BillingMode":"PROVISIONED",`+pt+`}`,
		"One or more parameter values were invalid: ProvisionedThroughput must be specified for index: by-g")
}

// An update of another attribute of an item a new index left out is rejected with its own text (#274).
func TestBackfillViolatorTextsAsRecorded(t *testing.T) {
	ts := httptest.NewServer(NewServer())
	t.Cleanup(ts.Close)

	require200 := func(op, body string) {
		t.Helper()

		status, _, raw := postWire(t, ts.URL, op, body)
		require.Equal(t, http.StatusOK, status, raw)
	}

	require200("CreateTable", `{"TableName":"late","BillingMode":"PAY_PER_REQUEST",
		"AttributeDefinitions":[{"AttributeName":"pk","AttributeType":"S"}],"KeySchema":[{"AttributeName":"pk","KeyType":"HASH"}]}`)
	require200("PutItem", `{"TableName":"late","Item":{"pk":{"S":"over"},"h":{"S":"`+strings.Repeat("h", 2049)+`"}}}`)
	require200("PutItem", `{"TableName":"late","Item":{"pk":{"S":"wrong"},"h":{"N":"5"}}}`)
	require200("PutItem", `{"TableName":"late","Item":{"pk":{"S":"empty"},"h":{"S":""}}}`)
	require200("UpdateTable", `{"TableName":"late","AttributeDefinitions":[{"AttributeName":"h","AttributeType":"S"}],
		"GlobalSecondaryIndexUpdates":[{"Create":{"IndexName":"by-h","KeySchema":[{"AttributeName":"h","KeyType":"HASH"}],"Projection":{"ProjectionType":"ALL"}}}]}`)

	for pk, want := range map[string]string{
		"over":  "The update expression attempted to update the secondary index key beyond allowed size limits",
		"wrong": "The update expression attempted to update the secondary index key to unsupported type",
		"empty": "One or more parameter values are not valid. The update expression attempted to update a secondary index key to a value " +
			"that is not supported. The AttributeValue for a key attribute cannot contain an empty string value.",
	} {
		status, answer, raw := postWire(t, ts.URL, "UpdateItem", `{"TableName":"late","Key":{"pk":{"S":"`+pk+`"}},
			"UpdateExpression":"SET v = :v","ExpressionAttributeValues":{":v":{"S":"x"}}}`)

		require.Equal(t, http.StatusBadRequest, status, raw)
		require.Equal(t, want, answer.Message, pk)
	}

	// An update that writes the index key itself gets the text of a write.
	status, answer, raw := postWire(t, ts.URL, "UpdateItem", `{"TableName":"late","Key":{"pk":{"S":"over"}},
		"UpdateExpression":"SET h = :v","ExpressionAttributeValues":{":v":{"N":"1"}}}`)

	require.Equal(t, http.StatusBadRequest, status, raw)
	require.Equal(t, "One or more parameter values were invalid: Type mismatch for Index Key h Expected: S Actual: N IndexName: by-h", answer.Message)
}

func TestUnknownOperationHasNoText(t *testing.T) {
	ts := httptest.NewServer(NewServer())
	t.Cleanup(ts.Close)

	for _, target := range []string{"Foo_2012.ListTables", "DynamoDB_20120810.NoSuchOperation", "ListTables", ""} {
		res, body := postTarget(t, ts.URL, target)

		require.Equal(t, http.StatusBadRequest, res.StatusCode, body)
		require.Contains(t, body, "UnknownOperationException", target)

		var answer wireAnswer

		require.NoError(t, json.Unmarshal([]byte(body), &answer), body)
		require.Empty(t, answer.Message, target)
	}
}

package e2e

import (
	"strings"
	"testing"

	"github.com/stretchr/testify/require"
)

// dropRawTable deletes the table the raw JSON cases use from the shared Local, whether or not it is
// there.
func dropRawTable(t *testing.T, local string) {
	t.Helper()

	rawPost(t, local, "DynamoDB_20120810.DeleteTable", `{"TableName":"raw417"}`)
}

// An element whose KeyType is sent as "" is neither left out nor invalid for a table or a global
// index: Local reads any key type but HASH as a range key, creates the table and describes the
// element as RANGE, as minidyn does (#417); only its description of the index differs, below. A
// local index needs an explicit RANGE one.
func TestE2E_RawJSONEmptyKeyTypeIsRange(t *testing.T) {
	const (
		attrs = `[{"AttributeName":"id","AttributeType":"S"},{"AttributeName":"g","AttributeType":"S"},` +
			`{"AttributeName":"r","AttributeType":"S"}]`
		body = `{"TableName":"raw417","BillingMode":"PAY_PER_REQUEST","AttributeDefinitions":` + attrs +
			`,"KeySchema":[{"AttributeName":"id","KeyType":"HASH"},{"AttributeName":"r","KeyType":""}],` +
			`"GlobalSecondaryIndexes":[{"IndexName":"gsi417","KeySchema":[{"AttributeName":"g","KeyType":"HASH"},` +
			`{"AttributeName":"r","KeyType":""}],"Projection":{"ProjectionType":"ALL"}}]}`
	)

	local := sharedDynamoDBLocalEndpoint(t)
	dropRawTable(t, local)
	t.Cleanup(func() { dropRawTable(t, local) })

	keys := func(endpoint string) (table, index any) {
		status, typ, msg, _ := rawPost(t, endpoint, "DynamoDB_20120810.CreateTable", body)
		require.Equal(t, 200, status, "%s: %s", typ, msg)

		status, out, _ := rawPostJSON(t, endpoint, "DynamoDB_20120810.DescribeTable", `{"TableName":"raw417"}`)
		require.Equal(t, 200, status)

		desc, _ := out["Table"].(map[string]any)
		gsis, _ := desc["GlobalSecondaryIndexes"].([]any)
		require.Len(t, gsis, 1)

		first, _ := gsis[0].(map[string]any)

		return desc["KeySchema"], first["KeySchema"]
	}

	wantTable, wantIndex := keys(local)
	gotTable, gotIndex := keys(setupMinidynEndpoint(t))

	require.Equal(t, wantTable, gotTable)

	// Local describes the index's element with the key type "UNKNOWN_TO_SDK_VERSION", which is no
	// key type DynamoDB has (its documented values are HASH and RANGE); minidyn describes the
	// range key it created.
	require.Contains(t, wantIndex, map[string]any{"AttributeName": "r", "KeyType": "UNKNOWN_TO_SDK_VERSION"})
	require.Contains(t, gotIndex, map[string]any{"AttributeName": "r", "KeyType": "RANGE"})
}

// rawParity sends the same raw JSON request to both engines and requires the same error: the code
// and the text up to minidyn's ` | ` detail (D4). Local's code carries another namespace.
func rawParity(t *testing.T, operation, body, wantMsg string, existing bool) {
	t.Helper()

	target := "DynamoDB_20120810." + operation
	local, minidyn := sharedDynamoDBLocalEndpoint(t), setupMinidynEndpoint(t)

	// a table a failed run left in the shared Local would fail the creates
	dropRawTable(t, local)
	t.Cleanup(func() { dropRawTable(t, local) })

	if existing { // the table the request works on
		const table = `{"TableName":"raw417","BillingMode":"PAY_PER_REQUEST","AttributeDefinitions":` +
			`[{"AttributeName":"id","AttributeType":"S"}],"KeySchema":[{"AttributeName":"id","KeyType":"HASH"}]}`

		for _, endpoint := range []string{local, minidyn} {
			status, typ, msg, _ := rawPost(t, endpoint, "DynamoDB_20120810.CreateTable", table)
			require.Equal(t, 200, status, "%s: %s", typ, msg)
		}
	}

	status, typ, msg, _ := rawPost(t, local, target, body)
	require.Equal(t, 400, status)
	require.Equal(t, "com.amazon.coral.validate#ValidationException", typ)
	require.Equal(t, wantMsg, msg, "DynamoDB Local")

	status, typ, msg, _ = rawPost(t, minidyn, target, body)
	require.Equal(t, 400, status)
	require.Equal(t, "ValidationException", typ)

	head, _, _ := strings.Cut(msg, " | ")
	require.Equal(t, wantMsg, head, "minidyn")
}

// Requests only raw JSON can send (the SDK leaves out a nil pointer and an empty enum): a null
// TableName, a null or empty NonKeyAttributes entry, and a key schema entry with no KeyType or
// AttributeName or an empty one, in the table and in a global index (#417). DynamoDB Local tells
// each from the others, so the server must too.
func TestE2E_RawJSONNullsAndMissing(t *testing.T) {
	const (
		nullName   = "Value null at 'tableName' failed to satisfy constraint: Member must not be null"
		badName    = "Invalid table/index name.  Table/index names must be between 3 and 255 characters long, and may contain only the characters a-z, A-Z, 0-9, '_', '-', and '.'"
		noAttrName = "Attribute name must be specified."
		nameSize   = "Names of key attributes and attributes projected into an index must be between 1 and 255 characters, inclusive"
		notHashOr  = "One or more keys is not specified as being hash or range."
		noHash     = "No Hash Key specified in schema.  All Dynamo DB tables must have exactly one hash key"
		hashUndef  = "Hash Key not specified in Attribute Definitions.  Type unknown."
		gsiUndef   = "Attribute  is not defined in AttributeDefinitions"
	)

	create := func(attrs, keys, rest string) string {
		return `{"TableName":"raw417","BillingMode":"PAY_PER_REQUEST","AttributeDefinitions":` + attrs +
			`,"KeySchema":` + keys + rest + `}`
	}

	const (
		idAttr  = `[{"AttributeName":"id","AttributeType":"S"}]`
		idGAttr = `[{"AttributeName":"id","AttributeType":"S"},{"AttributeName":"g","AttributeType":"S"}]`
		idKey   = `[{"AttributeName":"id","KeyType":"HASH"}]`
		gKey    = `[{"AttributeName":"g","KeyType":"HASH"}]`
	)

	const (
		idSAttr  = `[{"AttributeName":"id","AttributeType":"S"},{"AttributeName":"s","AttributeType":"S"}]`
		idSRAttr = `[{"AttributeName":"id","AttributeType":"S"},{"AttributeName":"s","AttributeType":"S"},` +
			`{"AttributeName":"r","AttributeType":"S"}]`
		idSKey = `[{"AttributeName":"id","KeyType":"HASH"},{"AttributeName":"s","KeyType":"RANGE"}]`
	)

	lsi := func(keys string) string {
		return `,"LocalSecondaryIndexes":[{"IndexName":"lsi417","KeySchema":` + keys + `,"Projection":{"ProjectionType":"ALL"}}]`
	}

	gsi := func(keys, projection string) string {
		return `,"GlobalSecondaryIndexes":[{"IndexName":"gsi417","KeySchema":` + keys + `,"Projection":` + projection + `}]`
	}

	tests := []struct {
		name, operation, body, want string
	}{
		// The issue lists the null text for every operation, but Local's CreateTable reads a null
		// name as an invalid one.
		{"null table name in CreateTable", "CreateTable", `{"TableName":null}`, badName},
		{"null table name in DescribeTable", "DescribeTable", `{"TableName":null}`, nullName},
		{"null table name in DeleteTable", "DeleteTable", `{"TableName":null}`, nullName},
		{"null table name in GetItem", "GetItem", `{"TableName":null,"Key":{"id":{"S":"a"}}}`, nullName},
		{"null table name in UpdateTable", "UpdateTable", `{"TableName":null}`, nullName},
		{"null table name in PutItem", "PutItem", `{"TableName":null,"Item":{"id":{"S":"a"}}}`, nullName},
		{"null table name in DeleteItem", "DeleteItem", `{"TableName":null,"Key":{"id":{"S":"a"}}}`, nullName},
		{"null table name in UpdateItem", "UpdateItem", `{"TableName":null,"Key":{"id":{"S":"a"}}}`, nullName},
		{"null table name in Query", "Query", `{"TableName":null,"KeyConditionExpression":"id = :a","ExpressionAttributeValues":{":a":{"S":"a"}}}`, nullName},
		{"null table name in Scan", "Scan", `{"TableName":null}`, nullName},
		{
			"null NonKeyAttributes entry in UpdateTable", "UpdateTable",
			`{"TableName":"raw417","AttributeDefinitions":` + idGAttr + `,"GlobalSecondaryIndexUpdates":[{"Create":{"IndexName":"gsi417","KeySchema":` +
				gKey + `,"Projection":{"ProjectionType":"INCLUDE","NonKeyAttributes":[null]}}}]}`, noAttrName,
		},
		{
			"null NonKeyAttributes entry", "CreateTable",
			create(idGAttr, idKey, gsi(gKey, `{"ProjectionType":"INCLUDE","NonKeyAttributes":[null]}`)), noAttrName,
		},
		{
			"empty NonKeyAttributes entry", "CreateTable",
			create(idGAttr, idKey, gsi(gKey, `{"ProjectionType":"INCLUDE","NonKeyAttributes":[""]}`)), nameSize,
		},
		{"key schema without KeyType", "CreateTable", create(idAttr, `[{"AttributeName":"id"}]`, ``), notHashOr},
		{"empty KeyType", "CreateTable", create(idAttr, `[{"AttributeName":"id","KeyType":""}]`, ``), noHash},
		{"key schema without AttributeName", "CreateTable", create(idAttr, `[{"KeyType":"HASH"}]`, ``), noAttrName},
		{"empty AttributeName", "CreateTable", create(idAttr, `[{"AttributeName":"","KeyType":"HASH"}]`, ``), hashUndef},
		{
			"empty AttributeName in definition and key", "CreateTable",
			create(`[{"AttributeName":"","AttributeType":"S"}]`, `[{"AttributeName":"","KeyType":"HASH"}]`, ``), nameSize,
		},
		{
			"empty AttributeName in GSI key", "CreateTable",
			create(idAttr, idKey, gsi(`[{"AttributeName":"","KeyType":"HASH"}]`, `{"ProjectionType":"ALL"}`)), gsiUndef,
		},
		{
			"GSI key schema without KeyType", "CreateTable",
			create(idGAttr, idKey, gsi(`[{"AttributeName":"g"}]`, `{"ProjectionType":"ALL"}`)), notHashOr,
		},
		{
			"GSI key schema without AttributeName", "CreateTable",
			create(idAttr, idKey, gsi(`[{"KeyType":"HASH"}]`, `{"ProjectionType":"ALL"}`)), noAttrName,
		},
		// Order: the key schema of the table is read before the projection of an index.
		{
			"table key before index projection", "CreateTable",
			create(idAttr, `[{"AttributeName":"id"}]`,
				gsi(idKey, `{"ProjectionType":"INCLUDE","NonKeyAttributes":[null]}`)), notHashOr,
		},
		// A second element with an empty KeyType is a range key: its attribute must be defined.
		{
			"empty KeyType of a second element, undefined", "CreateTable",
			create(idAttr, `[{"AttributeName":"id","KeyType":"HASH"},{"AttributeName":"r","KeyType":""}]`, ``),
			"Range Key not specified in Attribute Definitions.  Type unknown.",
		},
		{
			"empty KeyType in a GSI key, undefined", "CreateTable",
			create(idGAttr, idKey, gsi(`[{"AttributeName":"g","KeyType":"HASH"},{"AttributeName":"r","KeyType":""}]`, `{"ProjectionType":"ALL"}`)),
			"Attribute r is not defined in AttributeDefinitions",
		},
		// A local index needs a RANGE key of its own, and "" is not one, defined or not.
		{
			"empty KeyType in an LSI key", "CreateTable",
			create(idSAttr, idSKey, lsi(`[{"AttributeName":"id","KeyType":"HASH"},{"AttributeName":"r","KeyType":""}]`)),
			"Local secondary indices must have a range key",
		},
		{
			"empty KeyType in an LSI key, defined", "CreateTable",
			create(idSRAttr, idSKey, lsi(`[{"AttributeName":"id","KeyType":"HASH"},{"AttributeName":"r","KeyType":""}]`)),
			"Local secondary indices must have a range key",
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			// an UpdateTable that names the table reads it, so it must exist
			rawParity(t, tt.operation, tt.body, tt.want, tt.operation == "UpdateTable" && strings.Contains(tt.body, "raw417"))
		})
	}
}

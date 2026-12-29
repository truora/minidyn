package e2e

import (
	"strings"
	"testing"

	"github.com/stretchr/testify/require"
)

// The token of a request that was applied before, with other items, is a mismatch, ahead of the
// required member of a ConditionCheck.
func TestE2E_RawTransactConditionCheckWithoutExpressionToken(t *testing.T) {
	const table = `{"TableName":"raw417","BillingMode":"PAY_PER_REQUEST","AttributeDefinitions":` +
		`[{"AttributeName":"id","AttributeType":"S"}],"KeySchema":[{"AttributeName":"id","KeyType":"HASH"}]}`

	first := `{"ClientRequestToken":"tok450","TransactItems":[{"Put":{"TableName":"raw417","Item":{"id":{"S":"k0"}}}}]}`
	second := `{"ClientRequestToken":"tok450","TransactItems":[{"ConditionCheck":{"TableName":"raw417",` +
		`"Key":{"id":{"S":"k1"}}}}]}`
	target := "DynamoDB_20120810.TransactWriteItems"

	for _, endpoint := range []string{sharedDynamoDBLocalEndpoint(t), setupMinidynEndpoint(t)} {
		dropRawTable(t, endpoint)
		t.Cleanup(func() { dropRawTable(t, endpoint) })

		status, typ, msg, _ := rawPost(t, endpoint, "DynamoDB_20120810.CreateTable", table)
		require.Equal(t, 200, status, "%s: %s", typ, msg)

		status, typ, msg, _ = rawPost(t, endpoint, target, first)
		require.Equal(t, 200, status, "%s: %s", typ, msg)

		status, typ, _, _ = rawPost(t, endpoint, target, second)
		_, code, found := strings.Cut(typ, "#")

		if !found {
			code = typ
		}

		require.Equal(t, 400, status)
		require.Equal(t, "IdempotentParameterMismatchException", code)
	}
}

// A ConditionCheck's ConditionExpression is a required member, so the SDK always sends it; a raw
// request, or a struct built by hand for the aws-v2 front end, can leave it out. Local answers a
// required-member error, with names and values or without, once the item's table and key are
// fine, after the walk of every item (a syntax error, an unused name or a bad number of another
// item comes first) and before the condition is evaluated. The raw cases below send the same
// bodies to both engines (#449).
//
// Local goes through the items in order and, for each, looks the table up, checks the key, then
// reports the missing member, judges the condition, writes and looks for a second operation on
// the target; the first error of the request ends it, so a later item's missing table or invalid
// name never comes before an earlier item's error, and a cancellation reason does not stop it.
// minidyn does the same (#450).
//
// Not pinned: a bad ReturnValuesOnConditionCheckFailure on a ConditionCheck or on a later item is
// rejected by minidyn only, ahead of the missing member (see "Intentional divergences"). Nor is
// an item with no TableName: Local reports it in the walk ("Value null at
// 'transactItems.N.member.put.tableName' ..."), ahead of everything else, and minidyn answers the
// invalid table name; that is a difference from the walk, not from the item order (#457).
func TestE2E_RawTransactConditionCheckWithoutExpression(t *testing.T) {
	const table = `{"TableName":"raw417","BillingMode":"PAY_PER_REQUEST","AttributeDefinitions":` +
		`[{"AttributeName":"id","AttributeType":"S"}],"KeySchema":[{"AttributeName":"id","KeyType":"HASH"}]}`

	check := func(extra string) string {
		return `{"ConditionCheck":{"TableName":"raw417","Key":{"id":{"S":"k1"}}` + extra + `}}`
	}

	const (
		names  = `,"ExpressionAttributeNames":{"#a":"a"}`
		values = `,"ExpressionAttributeValues":{":v":{"S":"x"}}`

		failingPut = `{"Put":{"TableName":"raw417","Item":{"id":{"S":"k0"}},"ConditionExpression":"attribute_exists(id)"}}`
		putK1      = `{"Put":{"TableName":"raw417","Item":{"id":{"S":"k1"}}}}`
		missingPut = `{"Put":{"TableName":"nosuch","Item":{"id":{"S":"k9"}}}}`
		putK0      = `{"Put":{"TableName":"raw417","Item":{"id":{"S":"k0"}}}}`
	)

	// over the 400 KB item limit
	bigPut := `{"Put":{"TableName":"raw417","Item":{"id":{"S":"kb"},"big":{"S":"` + strings.Repeat("x", 410*1024) + `"}}}}`
	updateRuntime := `{"Update":{"TableName":"raw417","Key":{"id":{"S":"k0"}},"UpdateExpression":"SET a = b + :n",` +
		`"ExpressionAttributeValues":{":n":{"N":"1"}}}}`

	tests := []struct {
		name  string
		items string
	}{
		{"Alone", check("")},
		{"Names", check(names)},
		{"Values", check(values)},
		{"NamesAndValues", check(names + values)},
		{"EmptyNames", check(`,"ExpressionAttributeNames":{}`)},
		{"SecondOfTwoAfterPut", putK0 + "," + check(names)},
		{"SecondOfTwoNoExtras", putK0 + "," + check("")},
		{"NoKeyAttribute", `{"ConditionCheck":{"TableName":"raw417","Key":{}}}`},
		{"BadKeyType", `{"ConditionCheck":{"TableName":"raw417","Key":{"id":{"N":"1"}}}}`},
		{"PutMissingTableThenCheck", `{"Put":{"TableName":"nosuch","Item":{"id":{"S":"k0"}}}},` + check("")},
		{"NullThenSyntaxError", check("") + `,` + check(`,"ConditionExpression":"id = "`)},
		{"SyntaxErrorThenNull", check(`,"ConditionExpression":"id = "`) + `,` + check("")},
		{"NullThenBadNumber", check("") + `,{"Put":{"TableName":"raw417","Item":{"id":{"S":"k0"},"n":{"N":"abc"}}}}`},
		{"BadNumberThenNull", `{"Put":{"TableName":"raw417","Item":{"id":{"S":"k0"},"n":{"N":"abc"}}}},` + check("")},
		{"NullThenUnusedNames", check("") + `,` + check(`,"ConditionExpression":"attribute_exists(id)"`+names)},
		{"UnusedNamesThenNull", check(`,"ConditionExpression":"attribute_exists(id)"`+names) + `,` + check("")},
		{"MissingTableNames", `{"ConditionCheck":{"TableName":"nosuch","Key":{"id":{"S":"k1"}}` + names + `}}`},
		{"NullThenPutMissingTable", check("") + `,{"Put":{"TableName":"nosuch","Item":{"id":{"S":"k0"}}}}`},
		{"FailingPutThenNull", failingPut + "," + check("")},
		{"PutThenNullOnTheSameKey", putK1 + "," + check("")},
		{"NullMissingTableBadKey", `{"ConditionCheck":{"TableName":"nosuch","Key":{}}}`},
		{"NullMissingTable", `{"ConditionCheck":{"TableName":"nosuch","Key":{"id":{"S":"k1"}}}}`},
		{"NullThenPutBadKey", check("") + `,{"Put":{"TableName":"raw417","Item":{"x":{"S":"a"}}}}`},
		{"PutBadKeyThenNull", `{"Put":{"TableName":"raw417","Item":{"x":{"S":"a"}}}},` + check("")},
		{"NullThenCheckBadKey", check("") + `,{"ConditionCheck":{"TableName":"raw417","Key":{}}}`},
		{"CheckBadKeyThenNull", `{"ConditionCheck":{"TableName":"raw417","Key":{}}},` + check("")},
		{"NullThenCheckBadKeyType", check("") + `,{"ConditionCheck":{"TableName":"raw417","Key":{"id":{"N":"1"}}}}`},
		{"CheckBadKeyTypeThenNull", `{"ConditionCheck":{"TableName":"raw417","Key":{"id":{"N":"1"}}}},` + check("")},
		{"NullThenFailingPut", check("") + "," + failingPut},
		{"NullThenPutSameKey", check("") + "," + putK1},
		{"NullThenSecondNullMissingTable", check("") + `,{"ConditionCheck":{"TableName":"nosuch","Key":{"id":{"S":"k1"}}}}`},
		{"MissingTableCheckThenNull", `{"ConditionCheck":{"TableName":"nosuch","Key":{"id":{"S":"k1"}}` +
			`,"ConditionExpression":"attribute_exists(id)"}},` + check("")},
		{"NullThenUpdateMissingTable", check("") +
			`,{"Update":{"TableName":"nosuch","Key":{"id":{"S":"k0"}},"UpdateExpression":"SET a = :v",` +
			`"ExpressionAttributeValues":{":v":{"S":"x"}}}}`},
		{"NullThenDeleteMissingTable", check("") + `,{"Delete":{"TableName":"nosuch","Key":{"id":{"S":"k0"}}}}`},
		{"NullThenBadTableName", check("") + `,{"Put":{"TableName":"a","Item":{"id":{"S":"k0"}}}}`},
		{"BadTableNameThenNull", `{"Put":{"TableName":"a","Item":{"id":{"S":"k0"}}}},` + check("")},
		{"PutBadKeyThenPutMissingTable", `{"Put":{"TableName":"raw417","Item":{"x":{"S":"a"}}}},` +
			`{"Put":{"TableName":"nosuch","Item":{"id":{"S":"k0"}}}}`},
		{"CheckBadKeyTypeThenPutMissingTable", `{"ConditionCheck":{"TableName":"raw417","Key":{"id":{"N":"1"}},` +
			`"ConditionExpression":"attribute_exists(id)"}},{"Put":{"TableName":"nosuch","Item":{"id":{"S":"k0"}}}}`},
		{"DuplicateThenPutMissingTable", putK0 + "," + putK0 + "," + missingPut},
		{"OversizedThenPutMissingTable", bigPut + "," + missingPut},
		{"UpdateRuntimeErrorThenPutMissingTable", updateRuntime + "," + missingPut},
		{"FailingPutThenPutMissingTable", failingPut + "," + missingPut},
		{"OversizedThenNull", bigPut + "," + check("")},
		{"DuplicateThenNull", putK0 + "," + putK0 + "," + check("")},
		{"NullThenPutEmptyTableName", check("") + `,{"Put":{"TableName":"","Item":{"id":{"S":"k0"}}}}`},
		{"NullBadKeyTypeThenPutMissingTable", `{"ConditionCheck":{"TableName":"raw417","Key":{"id":{"N":"1"}}}},` +
			`{"Put":{"TableName":"nosuch","Item":{"id":{"S":"k0"}}}}`},
	}

	local, minidyn := sharedDynamoDBLocalEndpoint(t), setupMinidynEndpoint(t)

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			for _, endpoint := range []string{local, minidyn} {
				dropRawTable(t, endpoint)
				t.Cleanup(func() { dropRawTable(t, endpoint) })
			}

			for _, endpoint := range []string{local, minidyn} {
				status, typ, msg, _ := rawPost(t, endpoint, "DynamoDB_20120810.CreateTable", table)
				require.Equal(t, 200, status, "%s: %s", typ, msg)
			}

			body := `{"TransactItems":[` + tt.items + `]}`
			target := "DynamoDB_20120810.TransactWriteItems"

			lStatus, lType, lMsg, _ := rawPost(t, local, target, body)
			mStatus, mType, mMsg, _ := rawPost(t, minidyn, target, body)

			// Local's code carries another namespace, and minidyn adds a detail after " | " (D4).
			_, lCode, _ := strings.Cut(lType, "#")
			head, _, _ := strings.Cut(mMsg, " | ")

			// Every case is an error on Local, so a 200 or a 500 there is a broken case.
			require.Equal(t, 400, lStatus, "Local answered %s: %s", lType, lMsg)
			require.NotEmpty(t, lCode, "Local's error type %q has no code", lType)

			require.Equal(t, lStatus, mStatus)
			require.Equal(t, lCode, mType)
			require.Equal(t, maskText(recordedTextMasks, engineLocal, lMsg), maskText(recordedTextMasks, engineMinidyn, head))

			// The writes of the items before the failing one were rewound, on both engines alike.
			for _, id := range []string{"k0", "k1"} {
				get := `{"TableName":"raw417","Key":{"id":{"S":"` + id + `"}}}`
				_, lGot, _ := rawPostJSON(t, local, "DynamoDB_20120810.GetItem", get)
				_, mGot, _ := rawPostJSON(t, minidyn, "DynamoDB_20120810.GetItem", get)

				require.Equal(t, lGot["Item"], mGot["Item"], "item %s afterwards", id)
			}
		})
	}
}

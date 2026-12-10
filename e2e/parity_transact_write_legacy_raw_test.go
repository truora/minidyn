package e2e

import (
	"testing"

	"github.com/stretchr/testify/require"
)

// The Put and Delete of a TransactWriteItems have no Expected or ConditionalOperator member in the
// API (the SDK's types have none), so a legacy parameter there is an unknown member of the request.
// The raw cases send one anyway, on an item that exists, with an Expected that would cancel the
// transaction if it were applied: Local ignores it, with or without a ConditionExpression, so there
// is no mixed-parameter error to answer, and the Put writes or the Delete deletes the item. minidyn
// ignores it too (#447).
func TestE2E_RawTransactWriteLegacyMembers(t *testing.T) {
	const (
		table = `{"TableName":"raw417","BillingMode":"PAY_PER_REQUEST","AttributeDefinitions":` +
			`[{"AttributeName":"id","AttributeType":"S"}],"KeySchema":[{"AttributeName":"id","KeyType":"HASH"}]}`
		seed     = `{"TableName":"raw417","Item":{"id":{"S":"k0"},"v":{"S":"old"}}}`
		expected = `,"Expected":{"id":{"Exists":false}}`
		operator = `,"ConditionalOperator":"AND"`
		cond     = `,"ConditionExpression":"attribute_exists(id)"`
	)

	put := func(extra string) string {
		return `{"Put":{"TableName":"raw417","Item":{"id":{"S":"k0"},"v":{"S":"new"}}` + extra + `}}`
	}
	del := func(extra string) string {
		return `{"Delete":{"TableName":"raw417","Key":{"id":{"S":"k0"}}` + extra + `}}`
	}

	var (
		written = map[string]any{"id": map[string]any{"S": "k0"}, "v": map[string]any{"S": "new"}}
		deleted map[string]any
	)

	tests := []struct {
		name  string
		items string
		want  map[string]any // the item stored afterwards, nil for none
	}{
		{"PutExpected", put(expected), written},
		{"PutExpectedAndCondition", put(expected + cond), written},
		{"PutConditionalOperatorAndCondition", put(operator + cond), written},
		{"PutExpectedAndConditionalOperator", put(expected + operator + cond), written},
		{"DeleteExpected", del(expected), deleted},
		{"DeleteExpectedAndCondition", del(expected + cond), deleted},
		{"DeleteConditionalOperatorAndCondition", del(operator + cond), deleted},
		{"DeleteExpectedAndConditionalOperator", del(expected + operator + cond), deleted},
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

				status, typ, msg, _ = rawPost(t, endpoint, "DynamoDB_20120810.PutItem", seed)
				require.Equal(t, 200, status, "%s: %s", typ, msg)
			}

			body := `{"TransactItems":[` + tt.items + `]}`
			target := "DynamoDB_20120810.TransactWriteItems"

			lStatus, lType, lMsg, _ := rawPost(t, local, target, body)
			mStatus, mType, mMsg, _ := rawPost(t, minidyn, target, body)

			// Local ignores the member and runs the transaction, and so does minidyn.
			require.Equal(t, 200, lStatus, "Local answered %s: %s", lType, lMsg)
			require.Equal(t, 200, mStatus, "minidyn answered %s: %s", mType, mMsg)

			// The transaction left the same item on both engines: the one it wrote, or none.
			get := `{"TableName":"raw417","Key":{"id":{"S":"k0"}}}`

			for name, endpoint := range map[string]string{"Local": local, "minidyn": minidyn} {
				status, got, _ := rawPostJSON(t, endpoint, "DynamoDB_20120810.GetItem", get)
				require.Equal(t, 200, status, "%s: %v", name, got)

				if tt.want == nil {
					require.Nil(t, got["Item"], name)

					continue
				}

				require.Equal(t, tt.want, got["Item"], name)
			}
		})
	}
}

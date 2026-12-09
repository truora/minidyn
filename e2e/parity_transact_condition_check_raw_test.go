package e2e

import (
	"os"
	"strings"
	"testing"

	"github.com/stretchr/testify/require"
)

// A ConditionCheck's ConditionExpression is a required member, so the SDK always sends it; a raw
// request, or a struct built by hand for the aws-v2 front end, can leave it out. Local answers a
// required-member error, with names and values or without, once the item's table and key are
// fine, after the walk of every item (a syntax error, an unused name or a bad number of another
// item comes first) and before the condition is evaluated. The raw cases below send the same
// bodies to both engines (#449).
//
// Not pinned: a bad ReturnValuesOnConditionCheckFailure is rejected by minidyn only (see
// "Intentional divergences"). Local reports the error of an item before the missing table of a
// later item, which minidyn, that looks every table up first, does not (#450, the case that
// carries it); a case with a known issue is skipped while minidyn differs and fails once it
// matches.
func TestE2E_RawTransactConditionCheckWithoutExpression(t *testing.T) {
	const (
		table = `{"TableName":"raw417","BillingMode":"PAY_PER_REQUEST","AttributeDefinitions":` +
			`[{"AttributeName":"id","AttributeType":"S"}],"KeySchema":[{"AttributeName":"id","KeyType":"HASH"}]}`
		put = `{"Put":{"TableName":"raw417","Item":{"id":{"S":"k0"}}}}`
	)

	check := func(extra string) string {
		return `{"ConditionCheck":{"TableName":"raw417","Key":{"id":{"S":"k1"}}` + extra + `}}`
	}

	const (
		names  = `,"ExpressionAttributeNames":{"#a":"a"}`
		values = `,"ExpressionAttributeValues":{":v":{"S":"x"}}`

		failingPut = `{"Put":{"TableName":"raw417","Item":{"id":{"S":"k0"}},"ConditionExpression":"attribute_exists(id)"}}`
		putK1      = `{"Put":{"TableName":"raw417","Item":{"id":{"S":"k1"}}}}`
	)

	tests := []struct {
		name  string
		items string
		known string // the issue that tracks a divergence of minidyn, "" for none
	}{
		{"Alone", check(""), ""},
		{"Names", check(names), ""},
		{"Values", check(values), ""},
		{"NamesAndValues", check(names + values), ""},
		{"EmptyNames", check(`,"ExpressionAttributeNames":{}`), ""},
		{"SecondOfTwoAfterPut", put + "," + check(names), ""},
		{"SecondOfTwoNoExtras", put + "," + check(""), ""},
		{"NoKeyAttribute", `{"ConditionCheck":{"TableName":"raw417","Key":{}}}`, ""},
		{"BadKeyType", `{"ConditionCheck":{"TableName":"raw417","Key":{"id":{"N":"1"}}}}`, ""},
		{"PutMissingTableThenCheck", `{"Put":{"TableName":"nosuch","Item":{"id":{"S":"k0"}}}},` + check(""), ""},
		{"NullThenSyntaxError", check("") + `,` + check(`,"ConditionExpression":"id = "`), ""},
		{"SyntaxErrorThenNull", check(`,"ConditionExpression":"id = "`) + `,` + check(""), ""},
		{"NullThenBadNumber", check("") + `,{"Put":{"TableName":"raw417","Item":{"id":{"S":"k0"},"n":{"N":"abc"}}}}`, ""},
		{"BadNumberThenNull", `{"Put":{"TableName":"raw417","Item":{"id":{"S":"k0"},"n":{"N":"abc"}}}},` + check(""), ""},
		{"NullThenUnusedNames", check("") + `,` + check(`,"ConditionExpression":"attribute_exists(id)"`+names), ""},
		{"UnusedNamesThenNull", check(`,"ConditionExpression":"attribute_exists(id)"`+names) + `,` + check(""), ""},
		{"MissingTableNames", `{"ConditionCheck":{"TableName":"nosuch","Key":{"id":{"S":"k1"}}` + names + `}}`, ""},
		{"NullThenPutMissingTable", check("") + `,{"Put":{"TableName":"nosuch","Item":{"id":{"S":"k0"}}}}`, "#450"},
		{"FailingPutThenNull", failingPut + "," + check(""), ""},
		{"PutThenNullOnTheSameKey", putK1 + "," + check(""), ""},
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

			if tt.known != "" && os.Getenv(runKnownEnv) == "" {
				if lStatus == mStatus && lCode == mType && lMsg == head {
					t.Fatalf("minidyn now matches Local: remove the known issue %s and close it", tt.known)
				}

				t.Skipf("known parity issue %s%s: Local answers %s %q, minidyn %s %q",
					issueURL, strings.TrimPrefix(tt.known, "#"), lCode, lMsg, mType, head)
			}

			require.Equal(t, lStatus, mStatus)
			require.Equal(t, lCode, mType)
			require.Equal(t, lMsg, head)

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

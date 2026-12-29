package e2e

import (
	"fmt"
	"net/http"
	"strings"
	"testing"

	"github.com/stretchr/testify/require"
)

// integerSetup makes table ints with the items a/1 to a/4, and deletes it when the test ends: Local
// keeps a database per access key, so dropAllTables does not see what a raw request creates.
func integerSetup(t *testing.T, endpoint string) {
	t.Helper()

	post := func(op, body string) {
		status, answer, _ := rawPostJSON(t, endpoint, "DynamoDB_20120810."+op, body)
		require.Equal(t, http.StatusOK, status, answer)
	}

	post("CreateTable", `{"TableName":"ints","BillingMode":"PAY_PER_REQUEST",
		"AttributeDefinitions":[{"AttributeName":"pk","AttributeType":"S"},{"AttributeName":"sk","AttributeType":"S"}],
		"KeySchema":[{"AttributeName":"pk","KeyType":"HASH"},{"AttributeName":"sk","KeyType":"RANGE"}]}`)

	for i := 1; i <= 4; i++ {
		post("PutItem", fmt.Sprintf(`{"TableName":"ints","Item":{"pk":{"S":"a"},"sk":{"S":"%d"}}}`, i))
	}

	t.Cleanup(func() { post("DeleteTable", `{"TableName":"ints"}`) })
}

// integerAnswer sends a raw read and describes the answer: Count and whether more items follow, or
// the error without its namespace and minidyn's detail.
func integerAnswer(t *testing.T, endpoint, op, body string) string {
	t.Helper()

	status, answer, _ := rawPostJSON(t, endpoint, "DynamoDB_20120810."+op, body)
	if status != http.StatusOK {
		typ, _ := answer["__type"].(string)

		msg, ok := answer["message"].(string)
		if !ok {
			msg, _ = answer["Message"].(string)
		}

		msg, _, _ = strings.Cut(msg, " | ")

		return fmt.Sprintf("%d %s: %s", status, typ[strings.LastIndexByte(typ, '#')+1:], msg)
	}

	if op == "ListTables" {
		return fmt.Sprint(answer["TableNames"])
	}

	return fmt.Sprintf("count=%v more=%t", answer["Count"], answer["LastEvaluatedKey"] != nil)
}

func integerReads(value string) map[string]string {
	return map[string]string{
		"Query":      `{"TableName":"ints","KeyConditionExpression":"pk = :p","ExpressionAttributeValues":{":p":{"S":"a"}},"Limit":` + value + `}`,
		"Scan":       `{"TableName":"ints","Limit":` + value + `}`,
		"ListTables": `{"Limit":` + value + `}`,
	}
}

// A number that is not a JSON integer loses its fraction on both engines, and on real DynamoDB
// (#466, record R4IntegerValues). The SDK cannot send one, so the requests are raw.
func TestE2E_IntegerValues(t *testing.T) {
	minidyn, local := setupMinidynEndpoint(t), setupDynamoDBLocalEndpoint(t)
	integerSetup(t, minidyn)
	integerSetup(t, local)

	same := func(op, body string) {
		require.Equal(t, integerAnswer(t, local, op, body), integerAnswer(t, minidyn, op, body), "%s %s", op, body)
	}

	for _, value := range []string{"2", "2.0", "1.5", "1.999", "2e0", "15e-1", "0", "0.5", "-0.5", "-1.5", "null", "2147483647"} {
		for op, body := range integerReads(value) {
			same(op, body)
		}
	}

	same("Scan", `{"TableName":"ints","Segment":0.5,"TotalSegments":1.5}`)
}

// Intentional divergence (#466): minidyn answers an integer parameter that is not a number, or is
// out of the 32 bits, as real DynamoDB does (R4IntegerValues). DynamoDB Local reads a string of
// digits as its number and an empty one as none, and fails on the rest with a 500.
func TestE2E_IntegerValuesDivergence(t *testing.T) {
	const (
		failure = "500 InternalFailure: The request processing has failed because of an unknown error, exception or failure."
		text    = "400 SerializationException: STRING_VALUE cannot be converted to Integer"
	)

	minidyn, local := setupMinidynEndpoint(t), setupDynamoDBLocalEndpoint(t)
	integerSetup(t, minidyn)
	integerSetup(t, local)

	for value, want := range map[string]struct{ minidyn, local string }{
		`"2"`:         {text, "count=2 more=true"},
		`""`:          {text, "count=4 more=false"},
		`"x"`:         {text, failure},
		"true":        {"400 SerializationException: TRUE_VALUE cannot be converted to Integer", failure},
		"false":       {"400 SerializationException: FALSE_VALUE cannot be converted to Integer", failure},
		"[]":          {"400 SerializationException: ", failure},
		"{}":          {"400 SerializationException: Start of structure or map found where not expected", failure},
		"4294967297":  {"count=4 more=false", failure},
		"-2147483649": {"400 ValidationException: Limit must be greater than or equal to 1", failure},
	} {
		reads := integerReads(value)

		for _, op := range []string{"Query", "Scan"} {
			require.Equal(t, want.minidyn, integerAnswer(t, minidyn, op, reads[op]), "minidyn %s Limit %s", op, value)
			require.Equal(t, want.local, integerAnswer(t, local, op, reads[op]), "Local %s Limit %s", op, value)
		}
	}
}

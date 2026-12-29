package e2e

import (
	"bytes"
	"context"
	"testing"

	"github.com/aws/aws-sdk-go-v2/service/dynamodb"
	dynamodbtypes "github.com/aws/aws-sdk-go-v2/service/dynamodb/types"
	"github.com/stretchr/testify/require"
)

// wireKeyPlaceholder stands in for a key in a request, and the transport swaps it for the key. The SDK
// writes the attributes of a map in random order, so a key with two attributes is sent as one
// with a single attribute and given its two, in a fixed order, on the wire.
const wireKeyPlaceholder = `{"pk":{"S":"X"}}`

const (
	wireKeyBadNumber = "A value provided cannot be converted into a number"
	wireKeyEmptySet  = "One or more parameter values were invalid: An string set  may not be empty"
	// real DynamoDB's text of the bad number, which minidyn gives (#472)
	wireKeyBadNumberReal = "The parameter cannot be converted to a numeric value: abc"
)

func wireKeyBatchGet(t *testing.T, endpoint, key string) string {
	t.Helper()

	setup := func(t *testing.T, client *dynamodb.Client) {
		t.Helper()
		emptySetSetup(t, client)
	}

	return wireBatchGet(t, endpoint, key, fuzzTable, setup, numValResult)
}

// wireBatchGet sends a BatchGetItem on table with one key, written on the wire as key, after
// setup creates the tables, and returns the error as result formats it.
func wireBatchGet(t *testing.T, endpoint, key, table string, setup func(*testing.T, *dynamodb.Client), result func(error) string) string {
	t.Helper()

	var seen bool

	client := newWrappedSDKClient(t, endpoint, rewriteBodies(func(body []byte) []byte {
		if bytes.Contains(body, []byte(wireKeyPlaceholder)) {
			seen = true
		}

		return bytes.ReplaceAll(body, []byte(wireKeyPlaceholder), []byte(key))
	}))

	setup(t, client)

	_, err := client.BatchGetItem(context.Background(), &dynamodb.BatchGetItemInput{
		RequestItems: map[string]dynamodbtypes.KeysAndAttributes{
			table: {Keys: []map[string]dynamodbtypes.AttributeValue{{"pk": fzS("X")}}},
		},
	})

	require.True(t, seen, "the key was not rewritten")

	return result(err)
}

// TestE2E_EmptySetBatchGetKeyWireOrder pins the answer for a key of a BatchGetItem with a bad
// number in one attribute and an empty set in the other (the hash key is an S and the sort key
// an N, so either is a problem in both). The SDK writes the attributes of a map in random
// order, so a plain case was flaky: DynamoDB Local reports the problem of the attribute that
// comes first on the wire, and the key is sent here in a fixed order.
//
// minidyn reads the key as a map and checks its attributes in alphabetical order of attribute
// name ("pk" before "sk" here), so it does not see the wire order. With the hash key first, both
// engines report the problem of the hash key. With the sort key first, Local reports the problem
// of the sort key and minidyn still that of the hash key. DynamoDB documents no order for the checks of a key, so that is a divergence
// of Local's wire order (see README.md), asserted for each engine.
func TestE2E_EmptySetBatchGetKeyWireOrder(t *testing.T) {
	const (
		badNumber = `{"N":"abc"}`
		emptySet  = `{"SS":[]}`
	)

	tests := []struct {
		name           string
		key            string
		minidyn, local string
	}{
		{"BadNumberInPkEmptySetInSk/PkFirst", `{"pk":` + badNumber + `,"sk":` + emptySet + `}`, wireKeyBadNumberReal, wireKeyBadNumber},
		{"EmptySetInPkBadNumberInSk/PkFirst", `{"pk":` + emptySet + `,"sk":` + badNumber + `}`, wireKeyEmptySet, wireKeyEmptySet},
		{"BadNumberInPkEmptySetInSk/SkFirst", `{"sk":` + emptySet + `,"pk":` + badNumber + `}`, wireKeyBadNumberReal, wireKeyEmptySet},
		{"EmptySetInPkBadNumberInSk/SkFirst", `{"sk":` + badNumber + `,"pk":` + emptySet + `}`, wireKeyEmptySet, wireKeyBadNumber},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Run("minidyn", func(t *testing.T) {
				require.Contains(t, wireKeyBatchGet(t, setupMinidynEndpoint(t), tt.key), tt.minidyn)
			})

			t.Run("dynamodb-local", func(t *testing.T) {
				require.Contains(t, wireKeyBatchGet(t, setupDynamoDBLocalEndpoint(t), tt.key), tt.local)
			})
		})
	}
}

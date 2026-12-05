package e2e

import (
	"context"
	"testing"

	"github.com/aws/aws-sdk-go-v2/service/dynamodb"
	"github.com/stretchr/testify/require"
)

const wireNameEmpty = "Empty attribute name"

func wireNameBatchGet(t *testing.T, endpoint, key string) string {
	t.Helper()

	setup := func(t *testing.T, client *dynamodb.Client) {
		t.Helper()
		ekCreateTables(context.Background(), t, client)
	}

	return wireBatchGet(t, endpoint, key, emptyKeyTable, setup, fuzzErrString)
}

// TestE2E_AttributeName_EmptyAndBadNumberKeyWireOrder pins the answer for a key of a BatchGetItem
// with an empty attribute name and a bad number (#341). The SDK writes the attributes of a map in
// random order, so the plain case was flaky: DynamoDB Local reports the problem of the attribute
// that comes first on the wire, and the key is sent here in a fixed order.
//
// minidyn reads the key as a map and checks the attribute names of the whole key before its
// values, so it does not see the wire order and always reports the empty name. With the empty name
// first both engines agree. With the bad number first Local reports the number, and that is a
// divergence of Local's wire order, asserted for each engine.
func TestE2E_AttributeName_EmptyAndBadNumberKeyWireOrder(t *testing.T) {
	const (
		emptyName = `"":{"S":"x"}`
		badNumber = `"n":{"N":"abc"}`
		keyPart   = `"pk":{"S":"a"},"sk":{"S":"1"}`
	)

	tests := []struct {
		name           string
		key            string
		minidyn, local string
	}{
		{"EmptyNameFirst", `{` + emptyName + `,` + badNumber + `,` + keyPart + `}`, wireNameEmpty, wireNameEmpty},
		{"EmptyNameLast", `{` + keyPart + `,` + badNumber + `,` + emptyName + `}`, wireNameEmpty, wireKeyBadNumber},
		{"BadNumberFirst", `{` + badNumber + `,` + emptyName + `,` + keyPart + `}`, wireNameEmpty, wireKeyBadNumber},
		{"BadNumberLast", `{` + keyPart + `,` + emptyName + `,` + badNumber + `}`, wireNameEmpty, wireNameEmpty},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Run("minidyn", func(t *testing.T) {
				require.Contains(t, wireNameBatchGet(t, setupMinidynEndpoint(t), tt.key), tt.minidyn)
			})

			t.Run("dynamodb-local", func(t *testing.T) {
				require.Contains(t, wireNameBatchGet(t, setupDynamoDBLocalEndpoint(t), tt.key), tt.local)
			})
		})
	}
}

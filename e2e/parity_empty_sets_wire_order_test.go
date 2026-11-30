package e2e

import (
	"context"
	"io"
	"net/http"
	"strings"
	"testing"

	"github.com/aws/aws-sdk-go-v2/service/dynamodb"
	dynamodbtypes "github.com/aws/aws-sdk-go-v2/service/dynamodb/types"
	"github.com/stretchr/testify/require"
)

// wireKeyPlaceholder stands in for a key in a request, and the transport swaps it for the key. The SDK
// writes the attributes of a map in random order, so a key with two attributes is sent as one
// with a single attribute and given its two, in a fixed order, on the wire.
const wireKeyPlaceholder = `{"pk":{"S":"X"}}`

type wireKeyRewrite struct {
	next http.RoundTripper
	key  string
	seen *bool
}

func (r wireKeyRewrite) RoundTrip(req *http.Request) (*http.Response, error) {
	raw, err := io.ReadAll(req.Body)
	if err != nil {
		return nil, err
	}

	body := string(raw)
	if strings.Contains(body, wireKeyPlaceholder) {
		*r.seen = true
	}

	body = strings.ReplaceAll(body, wireKeyPlaceholder, r.key)

	req.Body = io.NopCloser(strings.NewReader(body))
	req.ContentLength = int64(len(body))
	req.Header.Del("Content-Length")

	return r.next.RoundTrip(req)
}

const (
	wireKeyBadNumber = "A value provided cannot be converted into a number"
	wireKeyEmptySet  = "One or more parameter values were invalid: An string set  may not be empty"
)

func wireKeyBatchGet(t *testing.T, endpoint, key string) string {
	t.Helper()

	var seen bool

	client := newWrappedSDKClient(t, endpoint, func(next http.RoundTripper) http.RoundTripper {
		return wireKeyRewrite{next: next, key: key, seen: &seen}
	})

	emptySetSetup(t, client)

	_, err := client.BatchGetItem(context.Background(), &dynamodb.BatchGetItemInput{
		RequestItems: map[string]dynamodbtypes.KeysAndAttributes{
			fuzzTable: {Keys: []numAV{{"pk": fzS("X")}}},
		},
	})

	require.True(t, seen, "the key was not rewritten")

	return numValResult(err)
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
		{"BadNumberInPkEmptySetInSk/PkFirst", `{"pk":` + badNumber + `,"sk":` + emptySet + `}`, wireKeyBadNumber, wireKeyBadNumber},
		{"EmptySetInPkBadNumberInSk/PkFirst", `{"pk":` + emptySet + `,"sk":` + badNumber + `}`, wireKeyEmptySet, wireKeyEmptySet},
		{"BadNumberInPkEmptySetInSk/SkFirst", `{"sk":` + emptySet + `,"pk":` + badNumber + `}`, wireKeyBadNumber, wireKeyEmptySet},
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

package server

import (
	"errors"
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	"github.com/aws/aws-sdk-go-v2/aws"
	ddbtypes "github.com/aws/aws-sdk-go-v2/service/dynamodb/types"
	"github.com/stretchr/testify/require"
	"github.com/truora/minidyn/core"
)

func tokenInput(token string, items ...TransactWriteItem) *TransactWriteItemsInput {
	return &TransactWriteItemsInput{ClientRequestToken: aws.String(token), TransactItems: items}
}

func requireIdempotentMismatch(t *testing.T, err error) {
	t.Helper()

	var mismatch *ddbtypes.IdempotentParameterMismatchException

	require.ErrorAs(t, err, &mismatch)
	// DynamoDB Local answers it with an empty message (e2e/README.md).
	require.Equal(t, "", core.CancellationReasonMessage(errors.New(aws.ToString(mismatch.Message))))
}

// On the wire the mismatch is a 400 with the type, and "message" carries only the D4 detail after an empty DynamoDB text prefix (DynamoDB Local answers the text with no message).
func TestServerWireClientRequestTokenMismatch(t *testing.T) {
	srv := NewServer()
	ts := httptest.NewServer(srv)

	t.Cleanup(ts.Close)

	post := func(target, body string) (int, string) {
		req, err := http.NewRequest(http.MethodPost, ts.URL, strings.NewReader(body))
		require.NoError(t, err)

		req.Header.Set("X-Amz-Target", "DynamoDB_20120810."+target)

		resp, err := http.DefaultClient.Do(req)
		require.NoError(t, err)

		defer resp.Body.Close()

		b, err := io.ReadAll(resp.Body)
		require.NoError(t, err)

		return resp.StatusCode, string(b)
	}

	status, body := post("CreateTable", `{"TableName":"pokemons","BillingMode":"PAY_PER_REQUEST",`+
		`"AttributeDefinitions":[{"AttributeName":"id","AttributeType":"S"}],`+
		`"KeySchema":[{"AttributeName":"id","KeyType":"HASH"}]}`)
	require.Equal(t, http.StatusOK, status, body)

	put := func(v string) string {
		return `{"ClientRequestToken":"wire","TransactItems":[{"Put":{"TableName":"pokemons",` +
			`"Item":{"id":{"S":"1"},"v":{"S":"` + v + `"}}}}]}`
	}

	status, body = post("TransactWriteItems", put("a"))
	require.Equal(t, http.StatusOK, status, body)

	status, body = post("TransactWriteItems", put("a"))
	require.Equal(t, http.StatusOK, status, body)

	status, body = post("TransactWriteItems", put("b"))
	require.Equal(t, http.StatusBadRequest, status)
	require.Contains(t, body, `"__type":"IdempotentParameterMismatchException"`)
}

func TestServerSetClientRequestTokenClockTolerantOfNil(t *testing.T) {
	var srv *Server

	require.NotPanics(t, func() { srv.SetClientRequestTokenClock(nil) })

	live := NewServer()
	live.SetClientRequestTokenClock(func() time.Time { return time.Unix(0, 0) })
	live.SetClientRequestTokenClock(nil)
}

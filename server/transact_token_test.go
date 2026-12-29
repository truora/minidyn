package server

import (
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
)

// On the wire the mismatch is a 400 with the type and real DynamoDB's message, which DynamoDB Local
// leaves empty (#470).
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
	require.Contains(t, body, "Specified idempotent token was used with different request parameters within the idempotency window")
}

func TestServerSetClientRequestTokenClockTolerantOfNil(t *testing.T) {
	var srv *Server

	require.NotPanics(t, func() { srv.SetClientRequestTokenClock(nil) })

	live := NewServer()
	live.SetClientRequestTokenClock(func() time.Time { return time.Unix(0, 0) })
	live.SetClientRequestTokenClock(nil)
}

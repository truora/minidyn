package server

import (
	"testing"
	"time"

	"github.com/aws/aws-sdk-go-v2/aws"
	"github.com/aws/aws-sdk-go-v2/service/dynamodb"
	ddbtypes "github.com/aws/aws-sdk-go-v2/service/dynamodb/types"
	"github.com/stretchr/testify/require"
)

// Each front end hands the clock it is given to the engine: a replay of a ClientRequestToken is
// answered with the first answer for 10 minutes by that clock, and is a new request after them.
// A front end that dropped the clock would measure the window by the wall clock, and a replay 11
// minutes later by the fake clock would still be a replay. The test sets the clock through each
// front end's own setter and asserts absolute outcomes. The server takes it through the Client and
// through the exported setter of the Server alike.
func TestBothFrontEndsMeasureTheTokenWindowWithTheClockTheyAreGiven(t *testing.T) {
	fronts := bothFronts()
	fronts["server via NewServer"] = func() dfFront {
		srv := NewServer()

		return dfServerOfServer{dfServer{srv.client}, srv}
	}

	for name, build := range fronts {
		t.Run(name, func(t *testing.T) {
			f := build()
			createWritesReadsTable(t, f, "things")

			start := time.Date(2026, 12, 4, 10, 0, 0, 0, time.UTC)
			now := start
			f.tokenClock(func() time.Time { return now })

			key := map[string]ddbtypes.AttributeValue{"id": avS("a")}
			put := &dynamodb.TransactWriteItemsInput{
				ClientRequestToken: aws.String("token-1"),
				TransactItems: []ddbtypes.TransactWriteItem{{Put: &ddbtypes.Put{
					TableName: aws.String("things"),
					Item:      map[string]ddbtypes.AttributeValue{"id": avS("a")},
				}}},
			}
			exists := func() bool {
				out, err := f.GetItem(bg, &dynamodb.GetItemInput{TableName: aws.String("things"), Key: key})
				require.NoError(t, err)

				return len(out.Item) > 0
			}

			_, err := f.TransactWriteItems(bg, put)
			require.NoError(t, err)
			require.True(t, exists())

			_, err = f.DeleteItem(bg, &dynamodb.DeleteItemInput{TableName: aws.String("things"), Key: key})
			require.NoError(t, err)

			// 9 minutes later the token is still known: the replay answers without writing.
			now = start.Add(9 * time.Minute)

			_, err = f.TransactWriteItems(bg, put)
			require.NoError(t, err)
			require.False(t, exists(), "a replay inside the window writes nothing")

			// 11 minutes after the first call the token has expired: the same request is a new one.
			now = start.Add(11 * time.Minute)

			_, err = f.TransactWriteItems(bg, put)
			require.NoError(t, err)
			require.True(t, exists(), "a replay after the window is a new request")
		})
	}
}

// dfServerOfServer is the server front end of a Server: the clock goes through the exported setter
// of the Server, which hands it to the Client.
type dfServerOfServer struct {
	dfServer

	srv *Server
}

func (s dfServerOfServer) tokenClock(now func() time.Time) { s.srv.SetClientRequestTokenClock(now) }

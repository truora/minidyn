package server

import (
	"context"
	"net/http"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
)

// Every exported name that is not a request or response shape, with its signature. The engine of
// internal/frontend took the state of Client (#456), and none of this may change with it: the file
// does not compile if a name goes away or a signature changes. The test of each behavior is
// elsewhere; this one only holds the shape. The shapes of the requests and responses are generated
// (requests.go) and compared with the SDK's by the differential test.
var (
	_ error = ErrForcedFailure
	_ error = ErrServerNotInitialized

	_ FailureCondition = FailureConditionNone
	_ FailureCondition = FailureConditionInternalServerError
	_ FailureCondition = FailureConditionDeprecated

	_ func() *Client = NewClient
	_ func() *Server = NewServer

	_ func(*Server, http.ResponseWriter, *http.Request)                       = (*Server).ServeHTTP
	_ func(*Server, FailureCondition)                                         = (*Server).EmulateFailure
	_ func(*Server, string, FailureCondition, ...string)                      = (*Server).EmulateFailureForTable
	_ func(*Server, string, func(n int, raw map[string]*AttributeValue) bool) = (*Server).EmulateUnprocessedItems
	_ func(*Server)                                                           = (*Server).ClearUnprocessedItems
	_ func(*Server, time.Duration)                                            = (*Server).SetIndexActivationDelay
	_ func(*Server, func() time.Time)                                         = (*Server).SetClientRequestTokenClock
	_ func(*Server, string) error                                             = (*Server).ClearTable
	_ func(*Server) error                                                     = (*Server).ClearAllTables
	_ func(*Server) error                                                     = (*Server).Reset

	_ func(*Client, context.Context, *CreateTableInput) (*CreateTableOutput, error)               = (*Client).CreateTable
	_ func(*Client, context.Context, *UpdateTableInput) (*UpdateTableOutput, error)               = (*Client).UpdateTable
	_ func(*Client, context.Context, *DeleteTableInput) (*DeleteTableOutput, error)               = (*Client).DeleteTable
	_ func(*Client, context.Context, *DescribeTableInput) (*DescribeTableOutput, error)           = (*Client).DescribeTable
	_ func(*Client, context.Context, *ListTablesInput) (*ListTablesOutput, error)                 = (*Client).ListTables
	_ func(*Client, context.Context, *PutItemInput) (*PutItemOutput, error)                       = (*Client).PutItem
	_ func(*Client, context.Context, *DeleteItemInput) (*DeleteItemOutput, error)                 = (*Client).DeleteItem
	_ func(*Client, context.Context, *UpdateItemInput) (*UpdateItemOutput, error)                 = (*Client).UpdateItem
	_ func(*Client, context.Context, *GetItemInput) (*GetItemOutput, error)                       = (*Client).GetItem
	_ func(*Client, context.Context, *QueryInput) (*QueryOutput, error)                           = (*Client).Query
	_ func(*Client, context.Context, *ScanInput) (*ScanOutput, error)                             = (*Client).Scan
	_ func(*Client, context.Context, *BatchWriteItemInput) (*BatchWriteItemOutput, error)         = (*Client).BatchWriteItem
	_ func(*Client, context.Context, *BatchGetItemInput) (*BatchGetItemOutput, error)             = (*Client).BatchGetItem
	_ func(*Client, context.Context, *TransactWriteItemsInput) (*TransactWriteItemsOutput, error) = (*Client).TransactWriteItems
	_ func(*Client, context.Context, *TransactGetItemsInput) (*TransactGetItemsOutput, error)     = (*Client).TransactGetItems
	_ func(*Client, string) error                                                                 = (*Client).ClearTable
	_ func(*Client)                                                                               = (*Client).ClearAllTables
	_ func(*Client)                                                                               = (*Client).Reset

	_ func(*CreateTableInput, []byte) error = (*CreateTableInput).UnmarshalJSON
	_ func(*UpdateTableInput, []byte) error = (*UpdateTableInput).UnmarshalJSON
)

func TestFailureConditionValuesAreStable(t *testing.T) {
	require.Equal(t, FailureCondition("none"), FailureConditionNone)
	require.Equal(t, FailureCondition("internal_server"), FailureConditionInternalServerError)
	require.Equal(t, FailureCondition("deprecated"), FailureConditionDeprecated)
}

package client

import (
	"context"
	"testing"
	"time"

	"github.com/aws/aws-sdk-go-v2/service/dynamodb"
	"github.com/aws/aws-sdk-go-v2/service/dynamodb/types"
	"github.com/stretchr/testify/require"

	"github.com/truora/minidyn/interpreter"
)

// Every exported name of the package, with its signature. The engine of internal/frontend took the
// state of Client (#456), and none of this may change with it: the file does not compile if a name
// goes away or a signature changes. The test of each behavior is elsewhere; this one only holds the
// shape.
var (
	_ error = ErrInvalidTableName
	_ error = ErrResourceNotFoundException
	_ error = ErrForcedFailure

	_ FailureCondition = FailureConditionNone
	_ FailureCondition = FailureConditionInternalServerError
	_ FailureCondition = FailureConditionDeprecated

	_ FakeClient = (*Client)(nil)

	_ func() *Client = NewClient

	_ func(*Client)                                                                                                                             = (*Client).ActivateDebug
	_ func(*Client)                                                                                                                             = (*Client).ActivateNativeInterpreter
	_ func(*Client, interpreter.Interpreter)                                                                                                    = (*Client).SetInterpreter
	_ func(*Client) *interpreter.Native                                                                                                         = (*Client).GetNativeInterpreter
	_ func(*Client, context.Context, *dynamodb.CreateTableInput, ...func(*dynamodb.Options)) (*dynamodb.CreateTableOutput, error)               = (*Client).CreateTable
	_ func(*Client, context.Context, *dynamodb.DeleteTableInput, ...func(*dynamodb.Options)) (*dynamodb.DeleteTableOutput, error)               = (*Client).DeleteTable
	_ func(*Client, context.Context, *dynamodb.UpdateTableInput, ...func(*dynamodb.Options)) (*dynamodb.UpdateTableOutput, error)               = (*Client).UpdateTable
	_ func(*Client, context.Context, *dynamodb.DescribeTableInput, ...func(*dynamodb.Options)) (*dynamodb.DescribeTableOutput, error)           = (*Client).DescribeTable
	_ func(*Client, context.Context, *dynamodb.ListTablesInput, ...func(*dynamodb.Options)) (*dynamodb.ListTablesOutput, error)                 = (*Client).ListTables
	_ func(*Client, context.Context, *dynamodb.PutItemInput, ...func(*dynamodb.Options)) (*dynamodb.PutItemOutput, error)                       = (*Client).PutItem
	_ func(*Client, context.Context, *dynamodb.DeleteItemInput, ...func(*dynamodb.Options)) (*dynamodb.DeleteItemOutput, error)                 = (*Client).DeleteItem
	_ func(*Client, context.Context, *dynamodb.UpdateItemInput, ...func(*dynamodb.Options)) (*dynamodb.UpdateItemOutput, error)                 = (*Client).UpdateItem
	_ func(*Client, context.Context, *dynamodb.GetItemInput, ...func(*dynamodb.Options)) (*dynamodb.GetItemOutput, error)                       = (*Client).GetItem
	_ func(*Client, context.Context, *dynamodb.QueryInput, ...func(*dynamodb.Options)) (*dynamodb.QueryOutput, error)                           = (*Client).Query
	_ func(*Client, context.Context, *dynamodb.ScanInput, ...func(*dynamodb.Options)) (*dynamodb.ScanOutput, error)                             = (*Client).Scan
	_ func(*Client, context.Context, *dynamodb.BatchWriteItemInput, ...func(*dynamodb.Options)) (*dynamodb.BatchWriteItemOutput, error)         = (*Client).BatchWriteItem
	_ func(*Client, context.Context, *dynamodb.BatchGetItemInput, ...func(*dynamodb.Options)) (*dynamodb.BatchGetItemOutput, error)             = (*Client).BatchGetItem
	_ func(*Client, context.Context, *dynamodb.TransactWriteItemsInput, ...func(*dynamodb.Options)) (*dynamodb.TransactWriteItemsOutput, error) = (*Client).TransactWriteItems
	_ func(*Client, context.Context, *dynamodb.TransactGetItemsInput, ...func(*dynamodb.Options)) (*dynamodb.TransactGetItemsOutput, error)     = (*Client).TransactGetItems

	_ func(FakeClient, FailureCondition)                                        = EmulateFailure
	_ func(FakeClient, string, FailureCondition, ...string)                     = EmulateFailureForTable
	_ func(FakeClient, string, func(int, map[string]types.AttributeValue) bool) = EmulateUnprocessedItems
	_ func(FakeClient)                                                          = ClearUnprocessedItems
	_ func(FakeClient)                                                          = ActiveForceFailure
	_ func(FakeClient)                                                          = DeactiveForceFailure
	_ func(context.Context, FakeClient, string, string, string) error           = AddTable
	_ func(context.Context, FakeClient, string, string, string, string) error   = AddIndex
	_ func(FakeClient, time.Duration)                                           = SetIndexActivationDelay
	_ func(FakeClient, func() time.Time)                                        = SetClientRequestTokenClock
	_ func(FakeClient, string) error                                            = ClearTable
	_ func(FakeClient, map[string][]types.ItemCollectionMetrics)                = SetItemCollectionMetrics
)

// fakeClientMethods is the method set of FakeClient written out again. Each direction of the
// assignment below holds only if the two sets are the same: a method added to FakeClient breaks the
// first, one removed or changed breaks the second.
type fakeClientMethods interface {
	CreateTable(context.Context, *dynamodb.CreateTableInput, ...func(*dynamodb.Options)) (*dynamodb.CreateTableOutput, error)
	DeleteTable(context.Context, *dynamodb.DeleteTableInput, ...func(*dynamodb.Options)) (*dynamodb.DeleteTableOutput, error)
	UpdateTable(context.Context, *dynamodb.UpdateTableInput, ...func(*dynamodb.Options)) (*dynamodb.UpdateTableOutput, error)
	DescribeTable(context.Context, *dynamodb.DescribeTableInput, ...func(*dynamodb.Options)) (*dynamodb.DescribeTableOutput, error)
	ListTables(context.Context, *dynamodb.ListTablesInput, ...func(*dynamodb.Options)) (*dynamodb.ListTablesOutput, error)
	PutItem(context.Context, *dynamodb.PutItemInput, ...func(*dynamodb.Options)) (*dynamodb.PutItemOutput, error)
	DeleteItem(context.Context, *dynamodb.DeleteItemInput, ...func(*dynamodb.Options)) (*dynamodb.DeleteItemOutput, error)
	UpdateItem(context.Context, *dynamodb.UpdateItemInput, ...func(*dynamodb.Options)) (*dynamodb.UpdateItemOutput, error)
	GetItem(context.Context, *dynamodb.GetItemInput, ...func(*dynamodb.Options)) (*dynamodb.GetItemOutput, error)
	Query(context.Context, *dynamodb.QueryInput, ...func(*dynamodb.Options)) (*dynamodb.QueryOutput, error)
	Scan(context.Context, *dynamodb.ScanInput, ...func(*dynamodb.Options)) (*dynamodb.ScanOutput, error)
	BatchWriteItem(context.Context, *dynamodb.BatchWriteItemInput, ...func(*dynamodb.Options)) (*dynamodb.BatchWriteItemOutput, error)
	BatchGetItem(context.Context, *dynamodb.BatchGetItemInput, ...func(*dynamodb.Options)) (*dynamodb.BatchGetItemOutput, error)
	TransactWriteItems(context.Context, *dynamodb.TransactWriteItemsInput, ...func(*dynamodb.Options)) (*dynamodb.TransactWriteItemsOutput, error)
	TransactGetItems(context.Context, *dynamodb.TransactGetItemsInput, ...func(*dynamodb.Options)) (*dynamodb.TransactGetItemsOutput, error)
}

var (
	_ fakeClientMethods = FakeClient(nil)
	_ FakeClient        = fakeClientMethods(nil)
)

func TestFailureConditionValuesAreStable(t *testing.T) {
	require.Equal(t, FailureCondition("none"), FailureConditionNone)
	require.Equal(t, FailureCondition("internal_server"), FailureConditionInternalServerError)
	require.Equal(t, FailureCondition("deprecated"), FailureConditionDeprecated)
}

package client

import (
	"context"
	"errors"
	"math"
	"reflect"
	"sync/atomic"
	"time"

	"github.com/aws/aws-sdk-go-v2/aws"
	"github.com/aws/aws-sdk-go-v2/service/dynamodb"
	"github.com/aws/aws-sdk-go-v2/service/dynamodb/types"
	"github.com/aws/smithy-go"
	"github.com/truora/minidyn/capacity"
	"github.com/truora/minidyn/core"
	"github.com/truora/minidyn/internal/frontend"
	"github.com/truora/minidyn/internal/sdkmap"
	"github.com/truora/minidyn/interpreter"
	mtypes "github.com/truora/minidyn/types"
)

var (
	// ErrInvalidTableName when the provided table name is invalid
	ErrInvalidTableName = errors.New("invalid table name")
	// ErrResourceNotFoundException when the requested resource is not found
	ErrResourceNotFoundException = errors.New("requested resource not found")
)

// requireTableName is the check the SDK client makes before it sends an operation whose input
// requires a TableName: a request without one never leaves the SDK, which answers an
// *smithy.OperationError that wraps a smithy.InvalidParamsError (#508). The error is built from the
// same smithy types the generated validator uses, so errors.As and Error() read as the SDK's.
func requireTableName(operation string, name *string) error {
	if name != nil {
		return nil
	}

	invalid := smithy.InvalidParamsError{Context: operation + "Input"}
	invalid.Add(smithy.NewErrParamRequired("TableName"))

	return &smithy.OperationError{ServiceID: "DynamoDB", OperationName: operation, Err: invalid}
}

// FakeClient mocks the Dynamodb client
type FakeClient interface {
	CreateTable(ctx context.Context, input *dynamodb.CreateTableInput, opt ...func(*dynamodb.Options)) (*dynamodb.CreateTableOutput, error)
	DeleteTable(ctx context.Context, input *dynamodb.DeleteTableInput, opt ...func(*dynamodb.Options)) (*dynamodb.DeleteTableOutput, error)
	UpdateTable(ctx context.Context, input *dynamodb.UpdateTableInput, opts ...func(*dynamodb.Options)) (*dynamodb.UpdateTableOutput, error)
	DescribeTable(ctx context.Context, input *dynamodb.DescribeTableInput, ops ...func(*dynamodb.Options)) (*dynamodb.DescribeTableOutput, error)
	ListTables(ctx context.Context, input *dynamodb.ListTablesInput, opts ...func(*dynamodb.Options)) (*dynamodb.ListTablesOutput, error)
	PutItem(ctx context.Context, input *dynamodb.PutItemInput, opts ...func(*dynamodb.Options)) (*dynamodb.PutItemOutput, error)
	DeleteItem(ctx context.Context, input *dynamodb.DeleteItemInput, opts ...func(*dynamodb.Options)) (*dynamodb.DeleteItemOutput, error)
	UpdateItem(ctx context.Context, input *dynamodb.UpdateItemInput, opts ...func(*dynamodb.Options)) (*dynamodb.UpdateItemOutput, error)
	GetItem(ctx context.Context, input *dynamodb.GetItemInput, opt ...func(*dynamodb.Options)) (*dynamodb.GetItemOutput, error)
	Query(ctx context.Context, input *dynamodb.QueryInput, opt ...func(*dynamodb.Options)) (*dynamodb.QueryOutput, error)
	Scan(ctx context.Context, input *dynamodb.ScanInput, opt ...func(*dynamodb.Options)) (*dynamodb.ScanOutput, error)
	BatchWriteItem(ctx context.Context, input *dynamodb.BatchWriteItemInput, opts ...func(*dynamodb.Options)) (*dynamodb.BatchWriteItemOutput, error)
	BatchGetItem(ctx context.Context, input *dynamodb.BatchGetItemInput, opts ...func(*dynamodb.Options)) (*dynamodb.BatchGetItemOutput, error)
	TransactWriteItems(ctx context.Context, input *dynamodb.TransactWriteItemsInput, opts ...func(*dynamodb.Options)) (*dynamodb.TransactWriteItemsOutput, error)
	TransactGetItems(ctx context.Context, input *dynamodb.TransactGetItemsInput, opts ...func(*dynamodb.Options)) (*dynamodb.TransactGetItemsOutput, error)
}

// Client define a mock struct to be used
type Client struct {
	engine *frontend.Engine
	// itemCollectionMetrics is what SetItemCollectionMetrics set, which every BatchWriteItem that
	// applied answers. It is adapter state: the engine does not know it, and it is read and written
	// without the client lock.
	itemCollectionMetrics atomic.Pointer[map[string][]types.ItemCollectionMetrics]
}

// NewClient initializes dynamodb client with a mock
func NewClient() *Client {
	return &Client{engine: frontend.New()}
}

// ActivateDebug it activates the debug mode
func (fd *Client) ActivateDebug() {
	fd.engine.ActivateDebug()
}

// ActivateNativeInterpreter it activates the debug mode
func (fd *Client) ActivateNativeInterpreter() {
	fd.engine.ActivateNativeInterpreter()
}

func (fd *Client) setFailureCondition(condition FailureCondition) {
	fd.engine.SetFailure(emulatingErrors[condition])
}

// setTableFailureCondition scopes a failure to a table, or to a specific index of
// that table when index is not empty. FailureConditionNone clears that exact scope.
func (fd *Client) setTableFailureCondition(table, index string, condition FailureCondition) {
	fd.engine.SetTableFailure(table, index, emulatingErrors[condition])
}

// setUnprocessedMatcher installs a predicate that marks matching sub-requests of a
// batch operation on tableName as unprocessed. A nil match clears the predicate for
// that table.
func (fd *Client) setUnprocessedMatcher(tableName string, match func(int, map[string]types.AttributeValue) bool) {
	// A nil func stored in an `any` is not a nil `any`, so passing match on would arm a matcher that
	// panics when a batch calls it. This branch hands the engine an untyped nil, which clears the
	// predicate. The "clear the matcher of users" step of unprocessedSteps in
	// server/differential_more_test.go runs against this front end too (its dfAWS adapter): it sets a
	// nil matcher, runs a batch and checks that nothing panics and nothing is left unprocessed.
	if match == nil {
		fd.engine.SetUnprocessedMatcher(tableName, nil)

		return
	}

	fd.engine.SetUnprocessedMatcher(tableName, match)
}

// clearUnprocessedMatchers removes every batch partial-failure predicate.
func (fd *Client) clearUnprocessedMatchers() {
	fd.engine.ClearUnprocessedMatchers()
}

// setClientRequestTokenClock sets the clock the 10 minute window of a TransactWriteItems
// ClientRequestToken is measured with. A nil clock restores the wall clock.
func (fd *Client) setClientRequestTokenClock(now func() time.Time) {
	fd.engine.SetClientRequestTokenClock(now)
}

func (fd *Client) setIndexActivationDelay(delay time.Duration) {
	fd.engine.SetIndexActivationDelay(delay)
}

// SetInterpreter assigns the interpreter that tables use once ActivateNativeInterpreter is
// called. It accepts any Interpreter. A nil one panics, whether a nil interface or a typed nil
// pointer (or map, func, slice, channel) of any Interpreter: it would fail later inside Match or
// Update.
func (fd *Client) SetInterpreter(i interpreter.Interpreter) {
	if isNilInterpreter(i) {
		panic("invalid interpreter type")
	}

	fd.engine.SetNativeInterpreter(i)
}

func isNilInterpreter(i interpreter.Interpreter) bool {
	if i == nil {
		return true
	}

	v := reflect.ValueOf(i)
	switch v.Kind() {
	case reflect.Pointer, reflect.Map, reflect.Slice, reflect.Func, reflect.Chan, reflect.Interface:
		return v.IsNil()
	default:
		return false
	}
}

// GetNativeInterpreter returns the native interpreter, which AddMatcher and AddUpdater register
// expressions on. It returns nil after SetInterpreter was given an Interpreter that is not a
// *interpreter.Native: register on the one you set.
func (fd *Client) GetNativeInterpreter() *interpreter.Native {
	return fd.engine.Native()
}

// CreateTable creates a new table
func (fd *Client) CreateTable(ctx context.Context, input *dynamodb.CreateTableInput, opt ...func(*dynamodb.Options)) (*dynamodb.CreateTableOutput, error) {
	input = sdkmap.OrEmpty(input)

	if err := requireTableName("CreateTable", input.TableName); err != nil {
		return nil, err
	}

	desc, err := fd.engine.CreateTable(&frontend.CreateTable{
		Name:                 aws.ToString(input.TableName),
		Primary:              mapDynamoToTypesCreateTableInput(input),
		AttributeDefinitions: sdkmap.FromSDKAttributeDefinitions(input.AttributeDefinitions),
		GSIs:                 sdkmap.FromSDKGlobalSecondaryIndexes(input.GlobalSecondaryIndexes),
		LSIs:                 sdkmap.FromSDKLocalSecondaryIndexes(input.LocalSecondaryIndexes),
		BillingMode:          toString(string(input.BillingMode)),
	})
	if err != nil {
		return nil, err
	}

	return &dynamodb.CreateTableOutput{
		TableDescription: sdkmap.ToSDKTableDescription(desc),
	}, nil
}

// DeleteTable deletes a table
func (fd *Client) DeleteTable(ctx context.Context, input *dynamodb.DeleteTableInput, opt ...func(*dynamodb.Options)) (*dynamodb.DeleteTableOutput, error) {
	input = sdkmap.OrEmpty(input)

	if err := requireTableName("DeleteTable", input.TableName); err != nil {
		return nil, err
	}

	input = sdkmap.WithTableARN(input, func(in *dynamodb.DeleteTableInput) **string { return &in.TableName })

	tableName := aws.ToString(input.TableName)

	desc, err := fd.engine.DeleteTable(&tableName)
	if err != nil {
		return nil, err
	}

	return &dynamodb.DeleteTableOutput{
		TableDescription: sdkmap.ToSDKTableDescription(desc),
	}, nil
}

// UpdateTable update a table
func (fd *Client) UpdateTable(ctx context.Context, input *dynamodb.UpdateTableInput, opts ...func(*dynamodb.Options)) (*dynamodb.UpdateTableOutput, error) {
	input = sdkmap.OrEmpty(input)

	if err := requireTableName("UpdateTable", input.TableName); err != nil {
		return nil, err
	}

	input = sdkmap.WithTableARN(input, func(in *dynamodb.UpdateTableInput) **string { return &in.TableName })

	tableName := aws.ToString(input.TableName)

	desc, err := fd.engine.UpdateTable(&tableName, mapDynamoToTypesUpdateTableInput(input))
	if err != nil {
		return nil, err
	}

	return &dynamodb.UpdateTableOutput{
		TableDescription: sdkmap.ToSDKTableDescription(desc),
	}, nil
}

// DescribeTable returns information about the table
func (fd *Client) DescribeTable(ctx context.Context, input *dynamodb.DescribeTableInput, ops ...func(*dynamodb.Options)) (*dynamodb.DescribeTableOutput, error) {
	input = sdkmap.OrEmpty(input)

	if err := requireTableName("DescribeTable", input.TableName); err != nil {
		return nil, err
	}

	input = sdkmap.WithTableARN(input, func(in *dynamodb.DescribeTableInput) **string { return &in.TableName })

	tableName := aws.ToString(input.TableName)

	desc, err := fd.engine.DescribeTable(&tableName)
	if err != nil {
		return nil, err
	}

	return &dynamodb.DescribeTableOutput{
		Table: sdkmap.ToSDKTableDescription(desc),
	}, nil
}

// ListTables returns the table names in byte order, one page at a time
func (fd *Client) ListTables(ctx context.Context, input *dynamodb.ListTablesInput, opts ...func(*dynamodb.Options)) (*dynamodb.ListTablesOutput, error) {
	input = sdkmap.OrEmpty(input)

	names, last, err := fd.engine.ListTables(input.ExclusiveStartTableName, input.Limit)
	if err != nil {
		return nil, err
	}

	return &dynamodb.ListTablesOutput{TableNames: names, LastEvaluatedTableName: last}, nil
}

// PutItem mock response for dynamodb
func (fd *Client) PutItem(ctx context.Context, input *dynamodb.PutItemInput, opts ...func(*dynamodb.Options)) (*dynamodb.PutItemOutput, error) {
	input = sdkmap.OrEmpty(input)

	if err := requireTableName("PutItem", input.TableName); err != nil {
		return nil, err
	}

	input = sdkmap.WithTableARN(input, func(in *dynamodb.PutItemInput) **string { return &in.TableName })

	return fd.putItem(input)
}

// putItem runs a PutItem in the engine. The engine calls load and done, which map the rest of the
// request and the answer; they are closures that only the engine calls, which is what keeps the
// inputs on the stack.
func (fd *Client) putItem(input *dynamodb.PutItemInput) (*dynamodb.PutItemOutput, error) {
	req := frontend.Request{
		Table:                               input.TableName,
		ReturnConsumedCapacity:              string(input.ReturnConsumedCapacity),
		ReturnValues:                        string(input.ReturnValues),
		ReturnValuesOnConditionCheckFailure: string(input.ReturnValuesOnConditionCheckFailure),
		NamesEmpty:                          core.EmptyMap(input.ExpressionAttributeNames),
		ValuesEmpty:                         core.EmptyMap(input.ExpressionAttributeValues),
		ExpressionSent:                      core.AnySent(input.ConditionExpression),
	}

	load := func() mtypes.PutItemInput { return *mapDynamoToTypesPutItemInput(input) }

	// the answer is mapped under the client lock: its item may be the stored one
	var out *dynamodb.PutItemOutput

	done := func(res frontend.Result) {
		out = &dynamodb.PutItemOutput{
			Attributes:       mapTypesToDynamoMapItem(res.Item),
			ConsumedCapacity: toSDKConsumed(res.Consumed),
		}
	}

	err := fd.engine.PutItem(&req, load, done)
	// like the AWS SDK, an error comes with a nil output (#509)
	if err != nil {
		return nil, err
	}

	return out, nil
}

// DeleteItem mock response for dynamodb
func (fd *Client) DeleteItem(ctx context.Context, input *dynamodb.DeleteItemInput, opts ...func(*dynamodb.Options)) (*dynamodb.DeleteItemOutput, error) {
	input = sdkmap.OrEmpty(input)

	if err := requireTableName("DeleteItem", input.TableName); err != nil {
		return nil, err
	}

	input = sdkmap.WithTableARN(input, func(in *dynamodb.DeleteItemInput) **string { return &in.TableName })

	return fd.deleteItem(input)
}

// deleteItem runs a DeleteItem in the engine, as putItem does a PutItem.
func (fd *Client) deleteItem(input *dynamodb.DeleteItemInput) (*dynamodb.DeleteItemOutput, error) {
	req := frontend.Request{
		Table:                               input.TableName,
		ReturnConsumedCapacity:              string(input.ReturnConsumedCapacity),
		ReturnValues:                        string(input.ReturnValues),
		ReturnValuesOnConditionCheckFailure: string(input.ReturnValuesOnConditionCheckFailure),
		NamesEmpty:                          core.EmptyMap(input.ExpressionAttributeNames),
		ValuesEmpty:                         core.EmptyMap(input.ExpressionAttributeValues),
		ExpressionSent:                      core.AnySent(input.ConditionExpression),
	}

	load := func() mtypes.DeleteItemInput { return *mapDynamoToTypesDeleteItemInput(input) }

	// the answer is mapped under the client lock: its item may be the stored one
	var out *dynamodb.DeleteItemOutput

	done := func(res frontend.Result) {
		out = &dynamodb.DeleteItemOutput{
			Attributes:       mapTypesToDynamoMapItem(res.Item),
			ConsumedCapacity: toSDKConsumed(res.Consumed),
		}
	}

	err := fd.engine.DeleteItem(&req, load, done)
	if err != nil {
		return nil, err
	}

	return out, nil
}

// UpdateItem mock response for dynamodb
func (fd *Client) UpdateItem(ctx context.Context, input *dynamodb.UpdateItemInput, opts ...func(*dynamodb.Options)) (*dynamodb.UpdateItemOutput, error) {
	input = sdkmap.OrEmpty(input)

	if err := requireTableName("UpdateItem", input.TableName); err != nil {
		return nil, err
	}

	input = sdkmap.WithTableARN(input, func(in *dynamodb.UpdateItemInput) **string { return &in.TableName })

	// the answer is mapped under the client lock: its item may be the stored one
	var out *dynamodb.UpdateItemOutput

	err := fd.engine.UpdateItem(
		&frontend.Request{
			Table:                               input.TableName,
			ReturnConsumedCapacity:              string(input.ReturnConsumedCapacity),
			ReturnValues:                        string(input.ReturnValues),
			ReturnValuesOnConditionCheckFailure: string(input.ReturnValuesOnConditionCheckFailure),
		},
		func() mtypes.UpdateItemInput { return *mapDynamoToTypesUpdateItemInput(input) },
		func(res frontend.Result) {
			out = &dynamodb.UpdateItemOutput{
				Attributes:       mapTypesToDynamoMapItem(res.Item),
				ConsumedCapacity: toSDKConsumed(res.Consumed),
			}
		},
	)
	if err != nil {
		return nil, err
	}

	return out, nil
}

// updateItemLegacy is the legacy parameters of an UpdateItem.
func updateItemLegacy(input *dynamodb.UpdateItemInput) mtypes.LegacyParameters {
	return mtypes.LegacyParameters{
		Expected:            len(input.Expected) > 0,
		ConditionalOperator: input.ConditionalOperator != "",
		AttributeUpdates:    len(input.AttributeUpdates) > 0,
	}
}

// GetItem mock response for dynamodb
func (fd *Client) GetItem(ctx context.Context, input *dynamodb.GetItemInput, opt ...func(*dynamodb.Options)) (*dynamodb.GetItemOutput, error) {
	input = sdkmap.OrEmpty(input)

	if err := requireTableName("GetItem", input.TableName); err != nil {
		return nil, err
	}

	input = sdkmap.WithTableARN(input, func(in *dynamodb.GetItemInput) **string { return &in.TableName })

	// the answer is mapped under the client lock: its item may be the stored one
	var out *dynamodb.GetItemOutput

	err := fd.engine.GetItem(
		&frontend.GetItem{
			Request: frontend.Request{
				Table:                  input.TableName,
				ReturnConsumedCapacity: string(input.ReturnConsumedCapacity),
				NamesEmpty:             core.EmptyMap(input.ExpressionAttributeNames),
				ExpressionSent:         core.AnySent(input.ProjectionExpression),
			},
			Projection:      input.ProjectionExpression,
			Names:           input.ExpressionAttributeNames,
			AttributesToGet: len(input.AttributesToGet) > 0,
			ConsistentRead:  aws.ToBool(input.ConsistentRead),
		},
		func() map[string]*mtypes.Item { return mapDynamoToTypesMapItem(input.Key) },
		func(res frontend.Result) {
			out = &dynamodb.GetItemOutput{
				Item:             itemOrEmpty(mapTypesToDynamoMapItem(res.Item)),
				ConsumedCapacity: toSDKConsumed(res.Consumed),
			}
		},
	)
	if err != nil {
		return nil, err
	}

	return out, nil
}

// Query mock response for dynamodb
func (fd *Client) Query(ctx context.Context, input *dynamodb.QueryInput, opt ...func(*dynamodb.Options)) (*dynamodb.QueryOutput, error) {
	input = sdkmap.OrEmpty(input)

	if err := requireTableName("Query", input.TableName); err != nil {
		return nil, err
	}

	input = sdkmap.WithTableARN(input, func(in *dynamodb.QueryInput) **string { return &in.TableName })

	req := frontend.Search{
		Request: frontend.Request{
			Table:                  input.TableName,
			ReturnConsumedCapacity: string(input.ReturnConsumedCapacity),
			NamesEmpty:             core.EmptyMap(input.ExpressionAttributeNames),
			ValuesEmpty:            core.EmptyMap(input.ExpressionAttributeValues),
			ExpressionSent:         core.AnySent(input.KeyConditionExpression, input.FilterExpression, input.ProjectionExpression),
		},
		Index:          aws.ToString(input.IndexName),
		Limit:          int64(aws.ToInt32(input.Limit)),
		LimitSet:       input.Limit != nil,
		ConsistentRead: aws.ToBool(input.ConsistentRead),
	}

	load := func() core.QueryInput {
		return mapDynamoToTypesQueryInput(input, req.Index)
	}

	// the page is mapped under the client lock, which a core that returns stored items needs
	var (
		out      *dynamodb.QueryOutput
		overflow error
	)

	done := func(res frontend.SearchResult) { out, overflow = queryPage(res, input.Select == types.SelectCount) }

	if err := fd.engine.Query(&req, load, done); err != nil {
		return nil, err
	}

	return out, overflow
}

// queryPage maps the page of a Query, or answers the overflow error and no output.
func queryPage(res frontend.SearchResult, countOnly bool) (*dynamodb.QueryOutput, error) {
	if err := scannedCountOverflow(res.ScannedCount); err != nil {
		return nil, err
	}

	out := &dynamodb.QueryOutput{
		Count:            int32(len(res.Items)),
		ScannedCount:     int32(res.ScannedCount),
		LastEvaluatedKey: mapTypesToDynamoMapItem(res.LastEvaluatedKey),
		ConsumedCapacity: toSDKConsumed(res.Consumed),
	}

	if !countOnly {
		out.Items = mapTypesToDynamoSliceMapItem(res.Items)
	}

	return out, nil
}

// scannedCountOverflow is the error of a page whose ScannedCount does not fit the SDK's int32, nil
// otherwise. ScannedCount is never smaller than Count, so checking it covers both conversions. Only
// aws-v2/client checks it: server does not, so the engine leaves it to the adapter.
func scannedCountOverflow(scanned int64) error {
	if scanned > math.MaxInt32 {
		return &smithy.GenericAPIError{Code: "ValidationException", Message: "Result count exceeds maximum allowed value"}
	}

	return nil
}

// Scan mock scan operation
func (fd *Client) Scan(ctx context.Context, input *dynamodb.ScanInput, opt ...func(*dynamodb.Options)) (*dynamodb.ScanOutput, error) {
	input = sdkmap.OrEmpty(input)

	if err := requireTableName("Scan", input.TableName); err != nil {
		return nil, err
	}

	input = sdkmap.WithTableARN(input, func(in *dynamodb.ScanInput) **string { return &in.TableName })

	req := frontend.Search{
		Request: frontend.Request{
			Table:                  input.TableName,
			ReturnConsumedCapacity: string(input.ReturnConsumedCapacity),
			NamesEmpty:             core.EmptyMap(input.ExpressionAttributeNames),
			ValuesEmpty:            core.EmptyMap(input.ExpressionAttributeValues),
			ExpressionSent:         core.AnySent(input.FilterExpression, input.ProjectionExpression),
		},
		Index:          aws.ToString(input.IndexName),
		ConsistentRead: aws.ToBool(input.ConsistentRead),
	}

	load := func() core.QueryInput {
		return core.QueryInput{
			Index:                     req.Index,
			ExpressionAttributeValues: mapDynamoToTypesMapItem(input.ExpressionAttributeValues),
			Aliases:                   input.ExpressionAttributeNames,
			Limit:                     int64(aws.ToInt32(input.Limit)),
			LimitSet:                  input.Limit != nil,
			ExclusiveStartKey:         mapDynamoToTypesStartKey(input.ExclusiveStartKey),
			FilterExpression:          aws.ToString(input.FilterExpression),
			ProjectionExpression:      aws.ToString(input.ProjectionExpression),
			EmptyExpressions:          core.EmptySearchExpressions(nil, input.FilterExpression, input.ProjectionExpression),
			Select:                    string(input.Select),
			ConsistentRead:            req.ConsistentRead,
			ScanIndexForward:          true,
			Legacy: mtypes.LegacyParameters{
				ConditionalOperator: input.ConditionalOperator != "",
				ScanFilter:          len(input.ScanFilter) > 0,
				AttributesToGet:     len(input.AttributesToGet) > 0,
			},
			Scan:          true,
			Segment:       input.Segment,
			TotalSegments: input.TotalSegments,
		}
	}

	// the page is mapped under the client lock, which a core that returns stored items needs
	var (
		out      *dynamodb.ScanOutput
		overflow error
	)

	done := func(res frontend.SearchResult) { out, overflow = scanPage(res, input.Select == types.SelectCount) }

	if err := fd.engine.Scan(&req, load, done); err != nil {
		return nil, err
	}

	return out, overflow
}

// scanPage maps the page of a Scan, or answers the overflow error and no output.
func scanPage(res frontend.SearchResult, countOnly bool) (*dynamodb.ScanOutput, error) {
	if err := scannedCountOverflow(res.ScannedCount); err != nil {
		return nil, err
	}

	out := &dynamodb.ScanOutput{
		Count:            int32(len(res.Items)),
		ScannedCount:     int32(res.ScannedCount),
		LastEvaluatedKey: mapTypesToDynamoMapItem(res.LastEvaluatedKey),
		ConsumedCapacity: toSDKConsumed(res.Consumed),
	}

	if !countOnly {
		out.Items = mapTypesToDynamoSliceMapItem(res.Items)
	}

	return out, nil
}

// SetItemCollectionMetrics set the value of the property itemCollectionMetrics
func (fd *Client) setItemCollectionMetrics(itemCollectionMetrics map[string][]types.ItemCollectionMetrics) {
	fd.itemCollectionMetrics.Store(&itemCollectionMetrics)
}

// collectionMetrics is what SetItemCollectionMetrics set, nil when it set nothing.
func (fd *Client) collectionMetrics() map[string][]types.ItemCollectionMetrics {
	if metrics := fd.itemCollectionMetrics.Load(); metrics != nil {
		return *metrics
	}

	return nil
}

// SetItemCollectionMetrics sets the ItemCollectionMetrics that every BatchWriteItem that applies
// answers, whatever the request and the table.
//
// Deprecated: DynamoDB answers item collection metrics only when the request sets
// ReturnItemCollectionMetrics to SIZE, and only for a table with a local secondary index; this knob
// ignores both, and no other operation answers it. It will be removed in a later release (#481).
func SetItemCollectionMetrics(client FakeClient, itemCollectionMetrics map[string][]types.ItemCollectionMetrics) {
	fakeClient, ok := client.(*Client)
	if !ok {
		panic("SetItemCollectionMetrics: invalid client type")
	}

	fakeClient.setItemCollectionMetrics(itemCollectionMetrics)
}

// BatchWriteItem mock response for dynamodb. An emulated failure (global EmulateFailure
// or table-scoped EmulateFailureForTable touching any table in the batch) hard-fails the
// whole call. UnprocessedItems is produced only by EmulateUnprocessedItems, whose
// predicate selects individual sub-requests to leave unprocessed while the rest are
// applied.
func (fd *Client) BatchWriteItem(ctx context.Context, input *dynamodb.BatchWriteItemInput, opts ...func(*dynamodb.Options)) (*dynamodb.BatchWriteItemOutput, error) {
	input = sdkmap.OrEmpty(input)

	req, requests := frontend.NewBatchWrite(input.RequestItems, malformedWriteRequest, string(input.ReturnConsumedCapacity))

	// the predicate runs under the client lock, and only when a matcher is armed
	unprocessed := func(table string, i int) bool {
		stored, _ := fd.engine.UnprocessedMatcher(table)
		match, ok := stored.(func(int, map[string]types.AttributeValue) bool)

		return ok && match(i, batchWriteRequestKey(requests[table][i]))
	}

	consumed, err := fd.engine.BatchWriteItem(&req, unprocessed, func(tables []frontend.BatchWriteTable) {
		frontend.MapBatchWrite(tables, requests, mapWriteRequest)
	})
	if err != nil {
		// like the AWS SDK, an error comes with a nil output (#509)
		return nil, err
	}

	return &dynamodb.BatchWriteItemOutput{
		UnprocessedItems:      frontend.UnprocessedWrites(req.Tables, requests),
		ItemCollectionMetrics: fd.collectionMetrics(),
		ConsumedCapacity:      sdkConsumedList(consumed),
	}, nil
}

// mapWriteRequest maps a put or delete of a batch into core's request, which keeps an empty Item or
// Key as an empty non-nil map, so core validates it instead of taking it for a missing one (#309).
// The engine has checked that a request sets a put or a delete, and only one, before this runs.
func mapWriteRequest(req types.WriteRequest) core.WriteRequest {
	if req.PutRequest != nil {
		return core.WriteRequest{Put: mapBatchWriteItem(req.PutRequest.Item)}
	}

	return core.WriteRequest{Delete: mapBatchWriteItem(req.DeleteRequest.Key)}
}

// mapBatchWriteItem maps the Item or Key of a batch write request and keeps an empty one as an
// empty non-nil map, so core validates it instead of taking it for a missing one (#309).
func mapBatchWriteItem(input map[string]types.AttributeValue) map[string]*mtypes.Item {
	if input != nil && len(input) == 0 {
		return map[string]*mtypes.Item{}
	}

	return mapDynamoToTypesMapItem(input)
}

// batchWriteRequestKey is the raw payload a matcher sees, of a request that passed the shape check.
func batchWriteRequestKey(req types.WriteRequest) map[string]types.AttributeValue {
	if req.PutRequest != nil {
		return req.PutRequest.Item
	}

	return req.DeleteRequest.Key
}

// BatchGetItem mock response for dynamodb. An emulated failure (global EmulateFailure
// or table-scoped EmulateFailureForTable touching any table in the batch) hard-fails the
// whole call. UnprocessedKeys is produced only by EmulateUnprocessedItems, whose
// predicate selects individual keys to leave unprocessed while the rest are fetched.
func (fd *Client) BatchGetItem(ctx context.Context, input *dynamodb.BatchGetItemInput, opts ...func(*dynamodb.Options)) (*dynamodb.BatchGetItemOutput, error) {
	input = sdkmap.OrEmpty(input)

	// the answer is mapped under the client lock: its items may be the stored ones
	var out *dynamodb.BatchGetItemOutput

	// the predicate runs under the client lock, and only when a matcher is armed: it is key i of the
	// table, counted over the entries that name it
	arn := sdkmap.NamesATableARN(input.RequestItems)
	unprocessed := func(table string, i int) bool {
		stored, _ := fd.engine.UnprocessedMatcher(table)

		match, ok := stored.(func(int, map[string]types.AttributeValue) bool)
		if !ok {
			return false
		}

		return match(i, sdkmap.BatchGetKey(input.RequestItems, arn, table, i, requestedKeys))
	}

	err := fd.engine.BatchGetItem(
		&frontend.BatchGet{ReturnConsumedCapacity: string(input.ReturnConsumedCapacity)},
		unprocessed,
		func() []core.BatchGetEntry {
			// An entry is a reference to a table, its name or its ARN, with the keys and the options of its
			// own. One table named twice is read entry by entry and answered once, by its name (#348).
			entries := make([]core.BatchGetEntry, 0, len(input.RequestItems))

			for ref, reqs := range input.RequestItems {
				entries = append(entries, core.BatchGetEntry{
					Table:           ref,
					Projection:      reqs.ProjectionExpression,
					Names:           reqs.ExpressionAttributeNames,
					AttributesToGet: len(reqs.AttributesToGet) > 0,
					ConsistentRead:  aws.ToBool(reqs.ConsistentRead),
				})
			}

			return entries
		},
		func(entries []core.BatchGetEntry) {
			frontend.MapBatchGetKeys(entries, input.RequestItems, requestedKeys, mapDynamoToTypesMapItem)
		},
		func(entries []core.BatchGetEntry, consumed []*capacity.Consumed) {
			out = &dynamodb.BatchGetItemOutput{
				Responses:        make(map[string][]map[string]types.AttributeValue, len(entries)),
				UnprocessedKeys:  map[string]types.KeysAndAttributes{},
				ConsumedCapacity: sdkConsumedList(consumed),
			}

			for i := range entries {
				answerBatchGetEntry(out, &entries[i], input.RequestItems[entries[i].Table])
			}
		},
	)
	if err != nil {
		return nil, err
	}

	return out, nil
}

// requestedKeys lists the keys of the request of a table.
func requestedKeys(reqs types.KeysAndAttributes) []map[string]types.AttributeValue { return reqs.Keys }

// answerBatchGetEntry adds one entry of a BatchGetItem to the answer, under the name of its table:
// the items it found, and the keys the emulation left unprocessed, which go together under the name
// with the options of the first entry that had any.
func answerBatchGetEntry(out *dynamodb.BatchGetItemOutput, entry *core.BatchGetEntry, reqs types.KeysAndAttributes) {
	name := core.TableNameOf(entry.Table)

	items, answered := out.Responses[name]
	if !answered {
		items = make([]map[string]types.AttributeValue, 0, len(entry.Keys))
	}

	left := entry.Unprocessed

	for j := range entry.Keys {
		if len(left) > 0 && left[0] == j {
			left = left[1:]

			continue
		}

		if item := mapTypesToDynamoMapItem(entry.Read[j].Projected); len(item) > 0 {
			items = append(items, item)
		}
	}

	out.Responses[name] = items

	if len(entry.Unprocessed) == 0 {
		return
	}

	again, retried := out.UnprocessedKeys[name]
	if !retried {
		again = reqs
		again.Keys = make([]map[string]types.AttributeValue, 0, len(entry.Unprocessed))
	}

	for _, j := range entry.Unprocessed {
		again.Keys = append(again.Keys, reqs.Keys[j])
	}

	out.UnprocessedKeys[name] = again
}

// malformedWriteRequest is the shape check of a write request: DynamoDB rejects a WriteRequest that
// has both Put and Delete, or neither.
func malformedWriteRequest(req types.WriteRequest) bool {
	return (req.DeleteRequest != nil) == (req.PutRequest != nil)
}

// TransactWriteItems mock response for dynamodb
func (fd *Client) TransactWriteItems(ctx context.Context, input *dynamodb.TransactWriteItemsInput, opts ...func(*dynamodb.Options)) (*dynamodb.TransactWriteItemsOutput, error) {
	input = sdkmap.OrEmpty(input)

	consumed, err := fd.engine.TransactWriteItems(&frontend.TransactWrite{
		Items:                  len(input.TransactItems),
		ItemsNull:              input.TransactItems == nil,
		Token:                  input.ClientRequestToken,
		ReturnConsumedCapacity: string(input.ReturnConsumedCapacity),
	}, func() []core.TransactWriteOp { return transactWriteOps(input.TransactItems) })
	if err != nil {
		return nil, err
	}

	return &dynamodb.TransactWriteItemsOutput{ConsumedCapacity: sdkConsumedList(consumed)}, nil
}

// transactWriteOps maps the request once: one operation for each Put, Update, Delete and
// ConditionCheck a member sets, in request order. An empty member has none and a member that sets
// several has one each, which the engine rejects. Each map keeps an empty one distinct from nil.
func transactWriteOps(items []types.TransactWriteItem) []core.TransactWriteOp {
	ops := make([]core.TransactWriteOp, 0, len(items))

	for i, item := range items {
		if p := item.Put; p != nil {
			ops = append(ops, transactWriteOp(i, core.TransactItemPut, p.TableName, p.Item, nil, p.ConditionExpression, p.ExpressionAttributeNames, p.ExpressionAttributeValues, string(p.ReturnValuesOnConditionCheckFailure)))
		}

		if u := item.Update; u != nil {
			ops = append(ops, transactWriteOp(i, core.TransactItemUpdate, u.TableName, u.Key, u.UpdateExpression, u.ConditionExpression, u.ExpressionAttributeNames, u.ExpressionAttributeValues, string(u.ReturnValuesOnConditionCheckFailure)))
		}

		if d := item.Delete; d != nil {
			ops = append(ops, transactWriteOp(i, core.TransactItemDelete, d.TableName, d.Key, nil, d.ConditionExpression, d.ExpressionAttributeNames, d.ExpressionAttributeValues, string(d.ReturnValuesOnConditionCheckFailure)))
		}

		if cc := item.ConditionCheck; cc != nil {
			ops = append(ops, transactWriteOp(i, core.TransactItemConditionCheck, cc.TableName, cc.Key, nil, cc.ConditionExpression, cc.ExpressionAttributeNames, cc.ExpressionAttributeValues, string(cc.ReturnValuesOnConditionCheckFailure)))
		}
	}

	return ops
}

func transactWriteOp(index int, kind core.TransactItemKind, table *string, item map[string]types.AttributeValue, update, condition *string, names map[string]string, values map[string]types.AttributeValue, rv string) core.TransactWriteOp {
	return core.TransactWriteOp{
		Index: index, Kind: kind, Table: aws.ToString(table),
		Item:                                mapValuesKeepEmpty(item),
		UpdateExpression:                    update,
		ConditionExpression:                 condition,
		Names:                               names,
		Values:                              mapValuesKeepEmpty(values),
		ReturnValuesOnConditionCheckFailure: rv,
	}
}

// TransactGetItems mock response for dynamodb.
func (fd *Client) TransactGetItems(ctx context.Context, input *dynamodb.TransactGetItemsInput, opts ...func(*dynamodb.Options)) (*dynamodb.TransactGetItemsOutput, error) {
	input = sdkmap.OrEmpty(input)

	var out *dynamodb.TransactGetItemsOutput

	err := fd.engine.TransactGetItems(&frontend.TransactGet{
		Items:                  len(input.TransactItems),
		ReturnConsumedCapacity: string(input.ReturnConsumedCapacity),
	}, func() []frontend.TransactGetEntry {
		entries := make([]frontend.TransactGetEntry, len(input.TransactItems))

		for i, item := range input.TransactItems {
			if g := item.Get; g != nil {
				entries[i] = frontend.TransactGetEntry{Table: aws.ToString(g.TableName), Projection: g.ProjectionExpression, Names: g.ExpressionAttributeNames}
			} else {
				entries[i].NoGet = true
			}
		}

		return entries
	}, func(i int) map[string]*mtypes.Item {
		return mapValuesKeepEmpty(input.TransactItems[i].Get.Key)
	}, func(entries []frontend.TransactGetEntry, consumed []*capacity.Consumed) {
		responses := make([]types.ItemResponse, len(entries))

		for i := range entries {
			responses[i] = types.ItemResponse{Item: itemOrEmpty(mapTypesToDynamoMapItem(entries[i].Item))}
		}

		out = &dynamodb.TransactGetItemsOutput{Responses: responses, ConsumedCapacity: sdkConsumedList(consumed)}
	})
	if err != nil {
		return nil, err
	}

	return out, nil
}

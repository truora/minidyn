package client

import (
	"context"
	"errors"
	"math"
	"reflect"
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

const (
	batchRequestsLimit = 25
)

var (
	// ErrInvalidTableName when the provided table name is invalid
	ErrInvalidTableName = errors.New("invalid table name")
	// ErrResourceNotFoundException when the requested resource is not found
	ErrResourceNotFoundException = errors.New("requested resource not found")
)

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
	engine                *frontend.Engine
	itemCollectionMetrics map[string][]types.ItemCollectionMetrics
}

// NewClient initializes dynamodb client with a mock
func NewClient() *Client {
	return &Client{engine: frontend.New(frontend.Options{Empty: sdkmap.EmptyAsMap})}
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

// failureErrFor resolves the emulated error for an operation targeting the given
// table and index. Callers must hold the client lock.
func (fd *Client) failureErrFor(table, index string) error {
	return fd.engine.FailureErrFor(table, index)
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

// batchEmulation is a snapshot of the failure emulation that applies to a
// batch operation: a hard failure error (global or table-scoped) that fails the whole
// call, and the per-table partial-failure predicates.
type batchEmulation struct {
	failErr  error
	matchers map[string]func(int, map[string]types.AttributeValue) bool
}

// unprocessed reports whether sub-request n (raw payload) of tableName should be
// returned as unprocessed instead of being executed.
func (e batchEmulation) unprocessed(tableName string, n int, raw map[string]types.AttributeValue) bool {
	match, ok := e.matchers[tableName]

	return ok && match(n, raw)
}

// batchEmulationLocked snapshots the emulation state relevant to a batch touching the
// given tables. A global failure overrides everything; otherwise any table-scoped
// failure hard-fails the whole batch. Callers must hold the client lock.
func (fd *Client) batchEmulationLocked(tables ...string) batchEmulation {
	snap := batchEmulation{}

	if err := fd.engine.GlobalFailure(); err != nil {
		snap.failErr = err

		return snap
	}

	for _, table := range tables {
		if err := fd.failureErrFor(table, ""); err != nil {
			snap.failErr = err

			return snap
		}
	}

	for _, table := range tables {
		stored, _ := fd.engine.UnprocessedMatcher(table)

		// only setUnprocessedMatcher stores one, and it stores this type
		if match, ok := stored.(func(int, map[string]types.AttributeValue) bool); ok {
			if snap.matchers == nil {
				snap.matchers = map[string]func(int, map[string]types.AttributeValue) bool{}
			}

			snap.matchers[table] = match
		}
	}

	return snap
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
	input = orEmpty(input)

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
		TableDescription: mapTypesToDynamoTableDescription(desc),
	}, nil
}

// DeleteTable deletes a table
func (fd *Client) DeleteTable(ctx context.Context, input *dynamodb.DeleteTableInput, opt ...func(*dynamodb.Options)) (*dynamodb.DeleteTableOutput, error) {
	input = sdkmap.WithTableARN(orEmpty(input), func(in *dynamodb.DeleteTableInput) **string { return &in.TableName })

	tableName := aws.ToString(input.TableName)

	desc, err := fd.engine.DeleteTable(&tableName)
	if err != nil {
		return nil, err
	}

	return &dynamodb.DeleteTableOutput{
		TableDescription: mapTypesToDynamoTableDescription(desc),
	}, nil
}

// UpdateTable update a table
func (fd *Client) UpdateTable(ctx context.Context, input *dynamodb.UpdateTableInput, opts ...func(*dynamodb.Options)) (*dynamodb.UpdateTableOutput, error) {
	input = sdkmap.WithTableARN(orEmpty(input), func(in *dynamodb.UpdateTableInput) **string { return &in.TableName })

	tableName := aws.ToString(input.TableName)

	desc, err := fd.engine.UpdateTable(&tableName, mapDynamoToTypesUpdateTableInput(input))
	if desc == nil && err != nil {
		return nil, err
	}

	return &dynamodb.UpdateTableOutput{
		TableDescription: mapTypesToDynamoTableDescription(desc),
	}, err
}

// DescribeTable returns information about the table
func (fd *Client) DescribeTable(ctx context.Context, input *dynamodb.DescribeTableInput, ops ...func(*dynamodb.Options)) (*dynamodb.DescribeTableOutput, error) {
	input = sdkmap.WithTableARN(orEmpty(input), func(in *dynamodb.DescribeTableInput) **string { return &in.TableName })

	tableName := aws.ToString(input.TableName)

	desc, err := fd.engine.DescribeTable(&tableName)
	if err != nil {
		return nil, err
	}

	return &dynamodb.DescribeTableOutput{
		Table: mapTypesToDynamoTableDescription(desc),
	}, nil
}

// ListTables returns the table names in byte order, one page at a time
func (fd *Client) ListTables(ctx context.Context, input *dynamodb.ListTablesInput, opts ...func(*dynamodb.Options)) (*dynamodb.ListTablesOutput, error) {
	input = orEmpty(input)

	names, last, err := fd.engine.ListTables(input.ExclusiveStartTableName, input.Limit)
	if err != nil {
		return nil, err
	}

	return &dynamodb.ListTablesOutput{TableNames: names, LastEvaluatedTableName: last}, nil
}

// PutItem mock response for dynamodb
func (fd *Client) PutItem(ctx context.Context, input *dynamodb.PutItemInput, opts ...func(*dynamodb.Options)) (*dynamodb.PutItemOutput, error) {
	input = sdkmap.WithTableARN(orEmpty(input), func(in *dynamodb.PutItemInput) **string { return &in.TableName })

	return fd.putItem(input, false)
}

// putItemLocked is PutItem for callers that hold the client lock.
func (fd *Client) putItemLocked(_ context.Context, input *dynamodb.PutItemInput) (*dynamodb.PutItemOutput, error) {
	return fd.putItem(input, true)
}

// putItem runs a PutItem in the engine, which takes the client lock unless the caller holds it. The
// engine calls load and done, which map the rest of the request and the answer; they are closures
// that only the engine calls, which is what keeps the inputs on the stack.
func (fd *Client) putItem(input *dynamodb.PutItemInput, locked bool) (*dynamodb.PutItemOutput, error) {
	req := frontend.Request{
		Table:                  tableRef(input.TableName),
		ReturnConsumedCapacity: string(input.ReturnConsumedCapacity),
		NamesEmpty:             core.EmptyMap(input.ExpressionAttributeNames),
		ValuesEmpty:            core.EmptyMap(input.ExpressionAttributeValues),
		ExpressionSent:         core.AnySent(input.ConditionExpression),
	}

	// loaded says the engine got to the table: after load only the table can fail the request
	loaded := false

	load := func() mtypes.PutItemInput {
		loaded = true

		return *mapDynamoToTypesPutItemInput(input)
	}

	// the answer is mapped under the client lock: its item may be the stored one
	var out *dynamodb.PutItemOutput

	done := func(res frontend.Result) {
		out = &dynamodb.PutItemOutput{
			Attributes:       mapTypesToDynamoMapItem(res.Item),
			ConsumedCapacity: toSDKConsumed(res.Consumed),
		}
	}

	var err error
	if locked {
		err = fd.engine.PutItemLocked(&req, load, done)
	} else {
		err = fd.engine.PutItem(&req, load, done)
	}

	// An error of the table comes with an empty output, and the errors found before it with a nil one:
	// callers of this client read it (see TestPutItemAnswersATableErrorWithAnEmptyOutput).
	if err != nil && loaded {
		return &dynamodb.PutItemOutput{}, err
	}

	return out, err
}

// DeleteItem mock response for dynamodb
func (fd *Client) DeleteItem(ctx context.Context, input *dynamodb.DeleteItemInput, opts ...func(*dynamodb.Options)) (*dynamodb.DeleteItemOutput, error) {
	input = sdkmap.WithTableARN(orEmpty(input), func(in *dynamodb.DeleteItemInput) **string { return &in.TableName })

	return fd.deleteItem(input, false)
}

// deleteItemLocked is DeleteItem for callers that hold the client lock.
func (fd *Client) deleteItemLocked(_ context.Context, input *dynamodb.DeleteItemInput) (*dynamodb.DeleteItemOutput, error) {
	return fd.deleteItem(input, true)
}

// deleteItem runs a DeleteItem in the engine, as putItem does a PutItem.
func (fd *Client) deleteItem(input *dynamodb.DeleteItemInput, locked bool) (*dynamodb.DeleteItemOutput, error) {
	req := frontend.Request{
		Table:                  tableRef(input.TableName),
		ReturnConsumedCapacity: string(input.ReturnConsumedCapacity),
		NamesEmpty:             core.EmptyMap(input.ExpressionAttributeNames),
		ValuesEmpty:            core.EmptyMap(input.ExpressionAttributeValues),
		ExpressionSent:         core.AnySent(input.ConditionExpression),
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

	var err error
	if locked {
		err = fd.engine.DeleteItemLocked(&req, load, done)
	} else {
		err = fd.engine.DeleteItem(&req, load, done)
	}

	return out, err
}

// UpdateItem mock response for dynamodb
func (fd *Client) UpdateItem(ctx context.Context, input *dynamodb.UpdateItemInput, opts ...func(*dynamodb.Options)) (*dynamodb.UpdateItemOutput, error) {
	input = sdkmap.WithTableARN(orEmpty(input), func(in *dynamodb.UpdateItemInput) **string { return &in.TableName })

	// the answer is mapped under the client lock: its item may be the stored one
	var out *dynamodb.UpdateItemOutput

	err := fd.engine.UpdateItem(
		&frontend.Request{
			Table:                  tableRef(input.TableName),
			ReturnConsumedCapacity: string(input.ReturnConsumedCapacity),
		},
		func() mtypes.UpdateItemInput { return *mapDynamoToTypesUpdateItemInput(input) },
		func(res frontend.Result) {
			out = &dynamodb.UpdateItemOutput{
				Attributes:       mapTypesToDynamoMapItem(res.Item),
				ConsumedCapacity: toSDKConsumed(res.Consumed),
			}
		},
	)

	return out, err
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
	input = sdkmap.WithTableARN(orEmpty(input), func(in *dynamodb.GetItemInput) **string { return &in.TableName })

	// the answer is mapped under the client lock: its item may be the stored one
	var out *dynamodb.GetItemOutput

	err := fd.engine.GetItem(
		&frontend.GetItem{
			Request: frontend.Request{
				Table:                  tableRef(input.TableName),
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
				Item:             copyItem(mapTypesToDynamoMapItem(res.Item)),
				ConsumedCapacity: toSDKConsumed(res.Consumed),
			}
		},
	)

	return out, err
}

// noTable is the name of a request that has none, which this client reads as an empty one.
var noTable string

// tableRef is the TableName of a request for the engine: an absent one is an empty name, which is
// not the null one that only raw JSON sends to server (#417). It points at a package variable, not
// at a copy of the name, so the request keeps no allocation of its own.
func tableRef(name *string) *string {
	if name == nil {
		return &noTable
	}

	return name
}

// Query mock response for dynamodb
func (fd *Client) Query(ctx context.Context, input *dynamodb.QueryInput, opt ...func(*dynamodb.Options)) (*dynamodb.QueryOutput, error) {
	input = sdkmap.WithTableARN(orEmpty(input), func(in *dynamodb.QueryInput) **string { return &in.TableName })

	fd.engine.Lock()
	defer fd.engine.Unlock()

	// DynamoDB Local never checks ReturnConsumedCapacity, so an invalid one is rejected, as the docs
	// say, only when nothing else in the request fails: after the search
	// answered (#243).
	mode, modeErr := capacity.ParseMode(string(input.ReturnConsumedCapacity))

	if ferr := fd.failureErrFor(aws.ToString(input.TableName), aws.ToString(input.IndexName)); ferr != nil {
		return nil, ferr
	}

	if err := checkTableName(aws.ToString(input.TableName)); err != nil {
		return nil, err
	}

	table, err := fd.getTable(aws.ToString(input.TableName))
	if err != nil {
		return nil, mapKnownError(err)
	}

	// After the Limit and the index, which Local looks at first (#242).
	if presentErr := mapKnownError(table.ValidateSearchPresent(core.SearchPresent{
		Limit: int64(aws.ToInt32(input.Limit)), LimitSet: input.Limit != nil, Index: aws.ToString(input.IndexName),
		NamesEmpty: core.EmptyMap(input.ExpressionAttributeNames), ValuesEmpty: core.EmptyMap(input.ExpressionAttributeValues),
		Sent: core.AnySent(input.KeyConditionExpression, input.FilterExpression, input.ProjectionExpression),
	})); presentErr != nil {
		return nil, presentErr
	}

	// Core checks the whole request, in DynamoDB's order, before it reads an item (#242).
	indexName := aws.ToString(input.IndexName)

	if input.ScanIndexForward == nil {
		input.ScanIndexForward = aws.Bool(true)
	}

	query := mapDynamoToTypesQueryInput(input, indexName)
	query.TrackRead = mode != capacity.ModeNone

	res, err := table.SearchData(query)
	if err != nil {
		return nil, mapKnownError(err)
	}

	if modeErr != nil {
		return nil, mapKnownError(modeErr)
	}

	// ScannedCount is never smaller than Count, so checking it covers both conversions.
	count := len(res.Items)
	if res.ScannedCount > math.MaxInt32 {
		return nil, &smithy.GenericAPIError{Code: "ValidationException", Message: "Result count exceeds maximum allowed value"}
	}

	output := &dynamodb.QueryOutput{
		Count:            int32(count),
		ScannedCount:     int32(res.ScannedCount),
		LastEvaluatedKey: mapTypesToDynamoMapItem(res.LastEvaluatedKey),
	}

	if input.Select != types.SelectCount {
		output.Items = mapTypesToDynamoSliceMapItem(res.Items)
	}

	if mode != capacity.ModeNone {
		output.ConsumedCapacity = toSDKConsumed(capacity.ForSearch(
			mode,
			aws.ToString(input.TableName), indexName, table.IndexKind(indexName),
			res, aws.ToBool(input.ConsistentRead),
		))
	}

	return output, nil
}

// Scan mock scan operation
func (fd *Client) Scan(ctx context.Context, input *dynamodb.ScanInput, opt ...func(*dynamodb.Options)) (*dynamodb.ScanOutput, error) {
	input = sdkmap.WithTableARN(orEmpty(input), func(in *dynamodb.ScanInput) **string { return &in.TableName })

	fd.engine.Lock()
	defer fd.engine.Unlock()

	// DynamoDB Local never checks ReturnConsumedCapacity, so an invalid one is rejected, as the docs
	// say, only when nothing else in the request fails: after the search
	// answered (#243).
	mode, modeErr := capacity.ParseMode(string(input.ReturnConsumedCapacity))

	if ferr := fd.failureErrFor(aws.ToString(input.TableName), aws.ToString(input.IndexName)); ferr != nil {
		return nil, ferr
	}

	if err := checkTableName(aws.ToString(input.TableName)); err != nil {
		return nil, err
	}

	table, err := fd.getTable(aws.ToString(input.TableName))
	if err != nil {
		return nil, mapKnownError(err)
	}

	// After the index, which Local looks at first (#242).
	if presentErr := mapKnownError(table.ValidateSearchPresent(core.SearchPresent{
		Scan: true, Index: aws.ToString(input.IndexName),
		NamesEmpty: core.EmptyMap(input.ExpressionAttributeNames), ValuesEmpty: core.EmptyMap(input.ExpressionAttributeValues),
		Sent: core.AnySent(input.FilterExpression, input.ProjectionExpression),
	})); presentErr != nil {
		return nil, presentErr
	}

	// Core checks the whole request, in DynamoDB's order, before it reads an item (#242).
	indexName := aws.ToString(input.IndexName)

	res, err := table.SearchData(core.QueryInput{
		Index:                     indexName,
		ExpressionAttributeValues: mapDynamoToTypesMapItem(input.ExpressionAttributeValues),
		Aliases:                   input.ExpressionAttributeNames,
		Limit:                     int64(aws.ToInt32(input.Limit)),
		LimitSet:                  input.Limit != nil,
		ExclusiveStartKey:         mapDynamoToTypesStartKey(input.ExclusiveStartKey),
		FilterExpression:          aws.ToString(input.FilterExpression),
		ProjectionExpression:      aws.ToString(input.ProjectionExpression),
		EmptyExpressions:          core.EmptySearchExpressions(nil, input.FilterExpression, input.ProjectionExpression),
		Select:                    string(input.Select),
		ConsistentRead:            aws.ToBool(input.ConsistentRead),
		ScanIndexForward:          true,
		Legacy: mtypes.LegacyParameters{
			ConditionalOperator: input.ConditionalOperator != "",
			ScanFilter:          len(input.ScanFilter) > 0,
			AttributesToGet:     len(input.AttributesToGet) > 0,
		},
		Scan:          true,
		Segment:       input.Segment,
		TotalSegments: input.TotalSegments,
		TrackRead:     mode != capacity.ModeNone,
	})
	if err != nil {
		return nil, mapKnownError(err)
	}

	if modeErr != nil {
		return nil, mapKnownError(modeErr)
	}

	// ScannedCount is never smaller than Count, so checking it covers both conversions.
	count := len(res.Items)
	if res.ScannedCount > math.MaxInt32 {
		return nil, &smithy.GenericAPIError{Code: "ValidationException", Message: "Result count exceeds maximum allowed value"}
	}

	output := &dynamodb.ScanOutput{
		Count:            int32(count),
		ScannedCount:     int32(res.ScannedCount),
		LastEvaluatedKey: mapTypesToDynamoMapItem(res.LastEvaluatedKey),
	}

	if input.Select != types.SelectCount {
		output.Items = mapTypesToDynamoSliceMapItem(res.Items)
	}

	if mode != capacity.ModeNone {
		output.ConsumedCapacity = toSDKConsumed(capacity.ForSearch(
			mode,
			aws.ToString(input.TableName), indexName, table.IndexKind(indexName),
			res, aws.ToBool(input.ConsistentRead),
		))
	}

	return output, nil
}

// SetItemCollectionMetrics set the value of the property itemCollectionMetrics
func (fd *Client) setItemCollectionMetrics(itemCollectionMetrics map[string][]types.ItemCollectionMetrics) {
	fd.engine.Lock()
	defer fd.engine.Unlock()

	fd.itemCollectionMetrics = itemCollectionMetrics
}

// SetItemCollectionMetrics set the value of the property itemCollectionMetrics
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
	input = orEmpty(input)

	fd.engine.Lock()
	defer fd.engine.Unlock()

	if err := validateBatchWriteItemInput(input); err != nil {
		return &dynamodb.BatchWriteItemOutput{}, err
	}

	input = withBatchWriteTableARNs(input)

	emulation := fd.batchEmulationLocked(sdkmap.TableNames(input.RequestItems)...)
	if emulation.failErr != nil {
		return nil, emulation.failErr
	}

	if err := fd.validateBatchWriteRequests(input.RequestItems); err != nil {
		return &dynamodb.BatchWriteItemOutput{}, err
	}

	// DynamoDB Local never checks ReturnConsumedCapacity, so an invalid one is rejected, as the docs
	// say, only when nothing else fails and right before the writes (#448, D12).
	mode, modeErr := capacity.ParseMode(string(input.ReturnConsumedCapacity))
	if modeErr != nil {
		return nil, mapKnownError(modeErr)
	}

	unprocessed := map[string][]types.WriteRequest{}
	acc := capacity.NewWriteAccumulator()

	for table, reqs := range input.RequestItems {
		for i, req := range reqs {
			if emulation.unprocessed(table, i, batchWriteRequestKey(req)) {
				unprocessed[table] = append(unprocessed[table], req)

				continue
			}

			// Sizes are measured before the request is applied: a delete bills the item it
			// removes and a put the larger of the item it replaces and the item it writes.
			var target capacity.WriteTarget

			if mode != capacity.ModeNone {
				target = batchWriteTarget(table, req)
				target.Snapshot(fd.tableOrNil)
			}

			if err := fd.executeBatchWriteRequest(ctx, aws.String(table), req); err != nil {
				return &dynamodb.BatchWriteItemOutput{}, err
			}

			if mode != capacity.ModeNone {
				size, indexes := target.Bill(fd.tableOrNil)
				acc.Add(table, size, indexes, 1)
			}
		}
	}

	return &dynamodb.BatchWriteItemOutput{
		UnprocessedItems:      unprocessed,
		ItemCollectionMetrics: fd.itemCollectionMetrics,
		ConsumedCapacity:      sdkConsumedList(acc.Consumed(mode)),
	}, nil
}

// validateBatchWriteRequests rejects the whole batch when any request is invalid, so no request
// is applied before one fails (D8). The checks and their order live in core.ValidateBatchWrite.
// Callers must hold the client lock.
func (fd *Client) validateBatchWriteRequests(requestItems map[string][]types.WriteRequest) error {
	requests := make(map[string][]core.WriteRequest, len(requestItems))

	for name, reqs := range requestItems {
		requests[name] = nil

		for _, req := range reqs {
			var r core.WriteRequest

			switch {
			case req.PutRequest != nil:
				r.Put = mapBatchWriteItem(req.PutRequest.Item)
			case req.DeleteRequest != nil:
				r.Delete = mapBatchWriteItem(req.DeleteRequest.Key)
			}

			requests[name] = append(requests[name], r)
		}
	}

	lookup := func(name string) (*core.Table, bool) {
		table, ok := fd.engine.LockedTables()[name]

		return table, ok
	}

	if err := core.ValidateBatchWrite(lookup, requests); err != nil {
		return mapKnownError(err)
	}

	return nil
}

// mapBatchWriteItem maps the Item or Key of a batch write request and keeps an empty one as an
// empty non-nil map, so core validates it instead of taking it for a missing one (#309).
func mapBatchWriteItem(input map[string]types.AttributeValue) map[string]*mtypes.Item {
	if input != nil && len(input) == 0 {
		return map[string]*mtypes.Item{}
	}

	return mapDynamoToTypesMapItem(input)
}

// batchWriteTarget describes a put or delete sub-request for billing.
func batchWriteTarget(table string, req types.WriteRequest) capacity.WriteTarget {
	if req.PutRequest != nil {
		return capacity.WriteTarget{Table: table, Kind: capacity.WritePut, Key: mapDynamoToTypesMapItem(req.PutRequest.Item)}
	}

	if req.DeleteRequest != nil {
		return capacity.WriteTarget{Table: table, Kind: capacity.WriteDelete, Key: mapDynamoToTypesMapItem(req.DeleteRequest.Key)}
	}

	return capacity.WriteTarget{Table: table, Kind: capacity.WriteCheck}
}

func batchWriteRequestKey(req types.WriteRequest) map[string]types.AttributeValue {
	if req.PutRequest != nil {
		return req.PutRequest.Item
	}

	if req.DeleteRequest != nil {
		return req.DeleteRequest.Key
	}

	return nil
}

// BatchGetItem mock response for dynamodb. An emulated failure (global EmulateFailure
// or table-scoped EmulateFailureForTable touching any table in the batch) hard-fails the
// whole call. UnprocessedKeys is produced only by EmulateUnprocessedItems, whose
// predicate selects individual keys to leave unprocessed while the rest are fetched.
func (fd *Client) BatchGetItem(ctx context.Context, input *dynamodb.BatchGetItemInput, opts ...func(*dynamodb.Options)) (*dynamodb.BatchGetItemOutput, error) {
	input = orEmpty(input)

	fd.engine.Lock()
	defer fd.engine.Unlock()

	// An entry is a reference to a table, its name or its ARN, with the keys and the options of its
	// own. One table named twice is read entry by entry and answered once, by its name (#348).
	refs := sdkmap.TableNames(input.RequestItems)
	names := sdkmap.BatchTableNames(input.RequestItems)
	entries := batchGetEntries(refs, input.RequestItems)

	// DynamoDB Local reads the names sent with no projection of any entry before anything else
	// about the batch, the legacy parameters and the keys included (#446).
	if err := core.ValidateBatchGetNamesNeedProjection(entries); err != nil {
		return nil, mapKnownError(err)
	}

	// DynamoDB reports the legacy parameters of an entry before the rest of the batch,
	// ReturnConsumedCapacity included, and an emulated failure comes after the validation of the
	// input (D13, #156).
	for _, ref := range refs {
		if err := core.ValidateLegacyParameters(mtypes.LegacyParameters{AttributesToGet: len(input.RequestItems[ref].AttributesToGet) > 0}); err != nil {
			return nil, mapKnownError(err)
		}
	}

	// DynamoDB Local never checks ReturnConsumedCapacity, so an invalid one is rejected, as the docs
	// say, only when nothing else in the request fails: after every table was
	// read (#243).
	mode, modeErr := capacity.ParseMode(string(input.ReturnConsumedCapacity))

	emulation := fd.batchEmulationLocked(names...)
	if emulation.failErr != nil {
		return nil, emulation.failErr
	}

	keys, err := validateBatchGetKeys(input.RequestItems)
	if err != nil {
		return nil, err
	}

	responses := make(map[string][]map[string]types.AttributeValue, len(names))
	for _, name := range names {
		responses[name] = []map[string]types.AttributeValue{}
	}

	unprocessed := make(map[string]types.KeysAndAttributes, len(names))
	unitsByTable := map[string]float64{}
	read := map[string]int{}

	// core.ReadBatchGet checks the batch in Local's order (the tables and keys of every entry, then
	// the projection of each entry) and reads the items of an entry as its projection passes.
	if err := fd.batchGetReads(refs, entries, keys); err != nil {
		return nil, err
	}

	for i, ref := range refs {
		tableName := core.TableNameOf(ref)
		reqs := input.RequestItems[ref]

		tableResponses, unprocessedKeys, units := fd.batchGetItemForTable(tableName, reqs, entries[i].Read, read[tableName], emulation, mode)

		read[tableName] += len(reqs.Keys)
		responses[tableName] = append(responses[tableName], tableResponses...)
		unitsByTable[tableName] += units

		if len(unprocessedKeys) > 0 {
			unprocessed[tableName] = withUnprocessedKeys(unprocessed, tableName, reqs, unprocessedKeys)
		}
	}

	if modeErr != nil {
		return nil, mapKnownError(modeErr)
	}

	return &dynamodb.BatchGetItemOutput{
		Responses:        responses,
		UnprocessedKeys:  unprocessed,
		ConsumedCapacity: sdkConsumedSlice(mode, unitsByTable),
	}, nil
}

// batchGetItemForTable answers one entry of a BatchGetItem from the items core read for it: the
// items, the keys it left unprocessed, and the capacity it used. first is the number of keys the
// entries of the table before it had. Callers must hold the client lock.
func (fd *Client) batchGetItemForTable(tableName string, reqs types.KeysAndAttributes, read []core.ReadItem, first int, emulation batchEmulation, mode capacity.Mode) ([]map[string]types.AttributeValue, []map[string]types.AttributeValue, float64) {
	responses := make([]map[string]types.AttributeValue, 0, len(reqs.Keys))
	unprocessedKeys := make([]map[string]types.AttributeValue, 0, len(reqs.Keys))

	consistent := aws.ToBool(reqs.ConsistentRead)
	units := 0.0

	for i, req := range reqs.Keys {
		// the keys of a table named twice go on counting where the entry before stopped
		if emulation.unprocessed(tableName, first+i, req) {
			unprocessedKeys = append(unprocessedKeys, req)

			continue
		}

		item := mapTypesToDynamoMapItem(read[i].Projected)

		// A read is billed by the stored item, whatever the projection (#282).
		if mode != capacity.ModeNone {
			units += capacity.ReadUnits(capacity.Size(read[i].Stored), consistent)
		}

		if len(item) > 0 {
			responses = append(responses, copyItem(item))
		}
	}

	return responses, unprocessedKeys, units
}

// withUnprocessedKeys is the entry of UnprocessedKeys of a table with the keys of an entry of the
// batch left to retry: the keys go together under the name, with the options of the first entry.
func withUnprocessedKeys(unprocessed map[string]types.KeysAndAttributes, tableName string, reqs types.KeysAndAttributes, keys []map[string]types.AttributeValue) types.KeysAndAttributes {
	again, retried := unprocessed[tableName]
	if !retried {
		again = reqs
		again.Keys = nil
	}

	again.Keys = append(again.Keys, keys...)

	return again
}

// validateBatchGetKeys runs the checks DynamoDB makes on the keys of a BatchGetItem before it looks
// at any of them (core.ValidateBatchGetKeys), and returns the keys it mapped, by the reference of
// each entry, for the read.
func validateBatchGetKeys(requestItems map[string]types.KeysAndAttributes) (map[string][]map[string]*mtypes.Item, error) {
	requests := make(map[string][]map[string]*mtypes.Item, len(requestItems))

	for name, reqs := range requestItems {
		keys := make([]map[string]*mtypes.Item, len(reqs.Keys))
		for i, key := range reqs.Keys {
			keys[i] = mapDynamoToTypesMapItem(key)
		}

		requests[name] = keys
	}

	if err := core.ValidateBatchGetKeys(requests); err != nil {
		return nil, mapKnownError(err)
	}

	// the entries of one table, by its name and by its ARN, are one list of keys for the duplicates
	if len(sdkmap.BatchTableNames(requestItems)) < len(requestItems) {
		merged := make(map[string][]map[string]*mtypes.Item, len(requestItems))

		for _, ref := range sdkmap.TableNames(requests) {
			name := core.TableNameOf(ref)
			merged[name] = append(merged[name], requests[ref]...)
		}

		if err := core.ValidateBatchGetKeys(merged); err != nil {
			return nil, mapKnownError(err)
		}
	}

	return requests, nil
}

// batchGetEntries is the entry of each reference of a BatchGetItem, in the order of refs, with the
// table, the projection and the names; the keys come after they are checked.
func batchGetEntries(refs []string, requestItems map[string]types.KeysAndAttributes) []core.BatchGetEntry {
	entries := make([]core.BatchGetEntry, len(refs))

	for i, ref := range refs {
		reqs := requestItems[ref]

		entries[i] = core.BatchGetEntry{
			Table:      core.TableNameOf(ref),
			Projection: reqs.ProjectionExpression,
			Names:      reqs.ExpressionAttributeNames,
		}
	}

	return entries
}

// batchGetReads reads every key of every entry of a BatchGetItem (core.ReadBatchGet), which checks
// the tables and all the keys of the batch, then each projection. Keys the unprocessed emulation
// skips are checked too. keys are the mapped keys of each entry, by reference; they go into the
// entries, which batchGetEntries made in the order of refs. Callers must hold the client lock.
func (fd *Client) batchGetReads(refs []string, entries []core.BatchGetEntry, keys map[string][]map[string]*mtypes.Item) error {
	for i, ref := range refs {
		entries[i].Keys = keys[ref]
	}

	return mapKnownError(core.ReadBatchGet(entries, fd.getTable))
}

// malformedWriteRequest is the shape check of a write request: DynamoDB rejects a WriteRequest that
// has both Put and Delete, or neither.
func malformedWriteRequest(req types.WriteRequest) bool {
	return (req.DeleteRequest != nil) == (req.PutRequest != nil)
}

func validateBatchWriteItemInput(input *dynamodb.BatchWriteItemInput) error {
	if err := validateBatchWriteLists(input.RequestItems); err != nil {
		return err
	}

	count := 0

	// The map has no order: the first malformed request by table name and position is the one named.
	var (
		badTable string
		badIndex int
		bad      bool
	)

	for table, reqs := range input.RequestItems {
		for i, req := range reqs {
			if malformedWriteRequest(req) && (!bad || table < badTable || (table == badTable && i < badIndex)) {
				badTable, badIndex, bad = table, i, true
			}

			count++
		}
	}

	if bad {
		return mapKnownError(core.BatchWriteShapeError(badTable, badIndex))
	}

	if count > batchRequestsLimit {
		return mapKnownError(core.TooManyItemsError("BatchWriteItem", count, batchRequestsLimit))
	}

	return nil
}

// executeBatchWriteRequest applies one put or delete sub-request. Callers must hold the client lock.
func (fd *Client) executeBatchWriteRequest(ctx context.Context, table *string, req types.WriteRequest) error {
	if req.PutRequest != nil {
		_, err := fd.putItemLocked(ctx, &dynamodb.PutItemInput{
			Item:      req.PutRequest.Item,
			TableName: table,
		})

		return err
	}

	if req.DeleteRequest != nil {
		_, err := fd.deleteItemLocked(ctx, &dynamodb.DeleteItemInput{
			Key:       req.DeleteRequest.Key,
			TableName: table,
		})

		return err
	}

	return nil
}

// TransactWriteItems mock response for dynamodb
func (fd *Client) TransactWriteItems(ctx context.Context, input *dynamodb.TransactWriteItemsInput, opts ...func(*dynamodb.Options)) (*dynamodb.TransactWriteItemsOutput, error) {
	input = orEmpty(input)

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
	input = orEmpty(input)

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
			responses[i] = types.ItemResponse{Item: copyItem(mapTypesToDynamoMapItem(entries[i].Item))}
		}

		out = &dynamodb.TransactGetItemsOutput{Responses: responses, ConsumedCapacity: sdkConsumedList(consumed)}
	})

	return out, err
}

// withBatchWriteTableARNs names the tables of a BatchWriteItem by their names, where the request
// names them by ARN. A table named twice, by its name and by an ARN, is one table with the requests
// of both, so its keys are compared with each other. DynamoDB Local keeps them apart (#348).
func withBatchWriteTableARNs(input *dynamodb.BatchWriteItemInput) *dynamodb.BatchWriteItemInput {
	if !sdkmap.NamesATableARN(input.RequestItems) {
		return input
	}

	requests := make(map[string][]types.WriteRequest, len(input.RequestItems))

	for _, ref := range sdkmap.TableNames(input.RequestItems) {
		name := core.TableNameOf(ref)

		if reqs, merged := requests[name]; merged {
			requests[name] = append(reqs[:len(reqs):len(reqs)], input.RequestItems[ref]...)
		} else {
			requests[name] = input.RequestItems[ref]
		}
	}

	out := *input
	out.RequestItems = requests

	return &out
}

// validateBatchWriteLists rejects an entry of a BatchWriteItem without requests when the batch
// names a table by its ARN, by the reference the request wrote, as Local does. It comes before the
// entries of one table are merged, where an empty list would go away in the other.
func validateBatchWriteLists(requestItems map[string][]types.WriteRequest) error {
	if !sdkmap.NamesATableARN(requestItems) {
		return nil
	}

	return mapKnownError(core.ValidateBatchWriteLists(sdkmap.ListLengths(requestItems)))
}

// checkTableName rejects the name of a table that DynamoDB would not accept (#342). It is the
// first check of the request after an emulated failure (D13), ahead of its expressions and the
// lookup of the table. A table ARN is checked as DynamoDB Local does (#348).
func checkTableName(name string) error {
	return mapKnownError(core.ValidateTableReference(name))
}

// getTable returns the named table. Callers must hold the client lock.
func (fd *Client) getTable(tableName string) (*core.Table, error) {
	return fd.engine.GetTable(tableName)
}

// orEmpty returns the empty input for a nil one, as every operation of the SDK
// client does, so a nil input is answered like an empty request.
func orEmpty[T any](input *T) *T {
	if input == nil {
		return new(T)
	}

	return input
}

package server

import (
	"context"
	"time"

	"github.com/aws/aws-sdk-go-v2/aws"
	ddbtypes "github.com/aws/aws-sdk-go-v2/service/dynamodb/types"
	"github.com/truora/minidyn/capacity"
	"github.com/truora/minidyn/core"
	"github.com/truora/minidyn/internal/frontend"
	"github.com/truora/minidyn/internal/sdkmap"
	"github.com/truora/minidyn/types"
)

// Client implements a DynamoDB-like engine backed by core.Table.
type Client struct {
	engine *frontend.Engine
}

// NewClient creates a new in-memory DynamoDB-compatible client used by the HTTP server.
func NewClient() *Client {
	return &Client{engine: frontend.New(frontend.Options{Empty: sdkmap.EmptyAsNil})}
}

func (c *Client) setFailureCondition(err error) {
	c.engine.SetFailure(err)
}

// setTableFailureCondition scopes a failure to a table, or to a specific index of
// that table when index is not empty. A nil err clears that exact scope.
func (c *Client) setTableFailureCondition(table, index string, err error) {
	c.engine.SetTableFailure(table, index, err)
}

// failureErrFor resolves the emulated error for an operation targeting the given
// table and index. Callers must hold the client lock.
func (c *Client) failureErrFor(table, index string) error {
	return c.engine.FailureErrFor(table, index)
}

// setUnprocessedMatcher installs a predicate that marks matching sub-requests of a
// batch operation on tableName as unprocessed. A nil match clears the predicate for
// that table.
func (c *Client) setUnprocessedMatcher(tableName string, match func(int, map[string]*AttributeValue) bool) {
	// A nil func stored in an `any` is not a nil `any`, so passing match on would arm a matcher that
	// panics when a batch calls it. This branch hands the engine an untyped nil, which clears the
	// predicate. The "clear the matcher of users" step of unprocessedSteps in
	// differential_more_test.go sets a nil matcher, runs a batch and checks that nothing panics and
	// nothing is left unprocessed.
	if match == nil {
		c.engine.SetUnprocessedMatcher(tableName, nil)

		return
	}

	c.engine.SetUnprocessedMatcher(tableName, match)
}

// clearUnprocessedMatchers removes every batch partial-failure predicate.
func (c *Client) clearUnprocessedMatchers() {
	c.engine.ClearUnprocessedMatchers()
}

// batchEmulation is a snapshot of the failure emulation that applies to a
// batch operation: a hard failure error (global or table-scoped) that fails the whole
// call, and the per-table partial-failure predicates.
type batchEmulation struct {
	failErr  error
	matchers map[string]func(int, map[string]*AttributeValue) bool
}

// unprocessed reports whether sub-request n (raw payload) of tableName should be
// returned as unprocessed instead of being executed.
func (e batchEmulation) unprocessed(tableName string, n int, raw map[string]*AttributeValue) bool {
	match, ok := e.matchers[tableName]

	return ok && match(n, raw)
}

// batchEmulationFor snapshots the emulation state relevant to a batch touching the
// given tables. A global failure overrides everything; otherwise any table-scoped
// failure hard-fails the whole batch. Callers must hold the client lock.
func (c *Client) batchEmulationLocked(tables ...string) batchEmulation {
	snap := batchEmulation{}

	if err := c.engine.GlobalFailure(); err != nil {
		snap.failErr = err

		return snap
	}

	for _, table := range tables {
		if err := c.failureErrFor(table, ""); err != nil {
			snap.failErr = err

			return snap
		}
	}

	for _, table := range tables {
		stored, _ := c.engine.UnprocessedMatcher(table)

		// only setUnprocessedMatcher stores one, and it stores this type
		if match, ok := stored.(func(int, map[string]*AttributeValue) bool); ok {
			if snap.matchers == nil {
				snap.matchers = map[string]func(int, map[string]*AttributeValue) bool{}
			}

			snap.matchers[table] = match
		}
	}

	return snap
}

// setClientRequestTokenClock sets the clock the 10 minute window of a TransactWriteItems
// ClientRequestToken is measured with. A nil clock restores the wall clock.
func (c *Client) setClientRequestTokenClock(now func() time.Time) {
	c.engine.SetClientRequestTokenClock(now)
}

func (c *Client) setIndexActivationDelay(delay time.Duration) {
	c.engine.SetIndexActivationDelay(delay)
}

// Table helpers

// withBatchWriteTableARNs names the tables of a BatchWriteItem by their names, where the request
// names them by ARN. A table named twice, by its name and by an ARN, is one table with the requests
// of both, so its keys are compared with each other. DynamoDB Local keeps them apart (#348).
func withBatchWriteTableARNs(input *BatchWriteItemInput) *BatchWriteItemInput {
	if !sdkmap.NamesATableARN(input.RequestItems) {
		return input
	}

	requests := make(map[string][]WriteRequest, len(input.RequestItems))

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
func validateBatchWriteLists(requestItems map[string][]WriteRequest) error {
	if !sdkmap.NamesATableARN(requestItems) {
		return nil
	}

	return mapKnownError(core.ValidateBatchWriteLists(sdkmap.ListLengths(requestItems)))
}

// checkTableName rejects the name of a table that DynamoDB would not accept (#342). It is the
// first check of the request after an emulated failure (D13), ahead of its expressions and the
// lookup of the table. A table ARN is checked as DynamoDB Local does (#348), and a null name, which
// only raw JSON sends, is not the same as an empty one (#417).
func checkTableName(name *string) error {
	return mapKnownError(core.ValidateTableReferenceOf(name))
}

// getTable returns the named table. Callers must hold the client lock.
func (c *Client) getTable(tableName string) (*core.Table, error) {
	return c.engine.GetTable(tableName)
}

// CreateTable creates a new table in the in-memory engine.
func (c *Client) CreateTable(ctx context.Context, input *CreateTableInput) (*CreateTableOutput, error) {
	primary := &types.CreateTableInput{
		KeySchema:                 sdkmap.FromSDKKeySchema(input.KeySchema),
		ProvisionedThroughput:     sdkmap.FromSDKProvisionedThroughput(input.ProvisionedThroughput),
		DeletionProtectionEnabled: input.DeletionProtectionEnabled,
		OnDemandThroughput:        sdkmap.FromSDKOnDemandThroughput(input.OnDemandThroughput),
	}

	gsis := sdkmap.FromSDKGlobalSecondaryIndexes(input.GlobalSecondaryIndexes)
	lsis := sdkmap.FromSDKLocalSecondaryIndexes(input.LocalSecondaryIndexes)
	input.raw.apply(primary.KeySchema, gsis, lsis)

	desc, err := c.engine.CreateTable(&frontend.CreateTable{
		Name:                 aws.ToString(input.TableName),
		Primary:              primary,
		AttributeDefinitions: sdkmap.FromSDKAttributeDefinitions(input.AttributeDefinitions),
		GSIs:                 gsis,
		LSIs:                 lsis,
		BillingMode:          toStringPtr(string(input.BillingMode)),
	})
	if err != nil {
		return nil, err
	}

	return &CreateTableOutput{TableDescription: describeTableJSON(desc)}, nil
}

// UpdateTable applies metadata changes, including GSI updates.
func (c *Client) UpdateTable(ctx context.Context, input *UpdateTableInput) (*UpdateTableOutput, error) {
	input = sdkmap.WithTableARN(input, func(in *UpdateTableInput) **string { return &in.TableName })

	updates := sdkmap.FromSDKGlobalSecondaryIndexUpdates(input.GlobalSecondaryIndexUpdates)
	input.raw.apply(updates)

	desc, err := c.engine.UpdateTable(input.TableName, &types.UpdateTableInput{
		AttributeDefinitions:        sdkmap.FromSDKAttributeDefinitions(input.AttributeDefinitions),
		BillingMode:                 toStringPtr(string(input.BillingMode)),
		DeletionProtectionEnabled:   input.DeletionProtectionEnabled,
		GlobalSecondaryIndexUpdates: updates,
		OnDemandThroughput:          sdkmap.FromSDKOnDemandThroughput(input.OnDemandThroughput),
		ProvisionedThroughput:       sdkmap.FromSDKProvisionedThroughput(input.ProvisionedThroughput),
		UnsupportedChanges:          types.HasUnsupportedUpdateTableChanges(input),
	})
	if desc == nil && err != nil {
		return nil, err
	}

	return &UpdateTableOutput{TableDescription: describeTableJSON(desc)}, err
}

// DeleteTable removes a table and its data.
func (c *Client) DeleteTable(ctx context.Context, input *DeleteTableInput) (*DeleteTableOutput, error) {
	input = sdkmap.WithTableARN(input, func(in *DeleteTableInput) **string { return &in.TableName })

	desc, err := c.engine.DeleteTable(input.TableName)
	if err != nil {
		return nil, err
	}

	return &DeleteTableOutput{TableDescription: describeTableJSON(desc)}, nil
}

// DescribeTable returns table metadata.
func (c *Client) DescribeTable(ctx context.Context, input *DescribeTableInput) (*DescribeTableOutput, error) {
	input = sdkmap.WithTableARN(input, func(in *DescribeTableInput) **string { return &in.TableName })

	desc, err := c.engine.DescribeTable(input.TableName)
	if err != nil {
		return nil, err
	}

	return &DescribeTableOutput{Table: describeTableJSON(desc)}, nil
}

// ListTables returns the table names in byte order, one page at a time.
func (c *Client) ListTables(ctx context.Context, input *ListTablesInput) (*ListTablesOutput, error) {
	names, last, err := c.engine.ListTables(input.ExclusiveStartTableName, input.Limit)
	if err != nil {
		return nil, err
	}

	return &ListTablesOutput{TableNames: names, LastEvaluatedTableName: last}, nil
}

// ClearTable removes all data from a specific table, including its indexes.
func (c *Client) ClearTable(tableName string) error {
	return c.engine.ClearTable(tableName)
}

// ClearAllTables removes all data from every table and its indexes.
func (c *Client) ClearAllTables() {
	c.engine.ClearAllTables()
}

// Reset removes all tables and their indexes from the in-memory client.
func (c *Client) Reset() {
	c.engine.Reset()
}

// PutItem inserts or replaces an item.
func (c *Client) PutItem(ctx context.Context, input *PutItemInput) (*PutItemOutput, error) {
	input = sdkmap.WithTableARN(input, func(in *PutItemInput) **string { return &in.TableName })

	return c.putItem(input, false)
}

// putItemLocked is PutItem for callers that hold the client lock.
func (c *Client) putItemLocked(_ context.Context, input *PutItemInput) (*PutItemOutput, error) {
	return c.putItem(input, true)
}

// putItem runs a PutItem in the engine, which takes the client lock unless the caller holds it. The
// engine calls load and done, which map the rest of the request and the answer; they are closures
// that only the engine calls, which is what keeps the inputs on the stack. The engine sets the
// TableName and the ReturnConsumedCapacity of the mapped input.
func (c *Client) putItem(input *PutItemInput, locked bool) (*PutItemOutput, error) {
	req := frontend.Request{
		Table:                  input.TableName,
		ReturnConsumedCapacity: string(input.ReturnConsumedCapacity),
		NamesEmpty:             core.EmptyMap(input.ExpressionAttributeNames),
		ValuesEmpty:            core.EmptyMap(input.ExpressionAttributeValues),
		ExpressionSent:         core.AnySent(input.ConditionExpression),
	}

	load := func() types.PutItemInput {
		return types.PutItemInput{
			Legacy:                              types.LegacyParameters{Expected: len(input.Expected) > 0, ConditionalOperator: input.ConditionalOperator != ""},
			ConditionExpression:                 input.ConditionExpression,
			ConditionalOperator:                 toStringPtr(string(input.ConditionalOperator)),
			ExpressionAttributeNames:            input.ExpressionAttributeNames,
			ExpressionAttributeValues:           mapAttributeValueMapToTypes(input.ExpressionAttributeValues),
			Item:                                mapAttributeValueMapToTypes(input.Item),
			ReturnItemCollectionMetrics:         toStringPtr(string(input.ReturnItemCollectionMetrics)),
			ReturnValues:                        toStringPtr(string(input.ReturnValues)),
			ReturnValuesOnConditionCheckFailure: toStringPtr(string(input.ReturnValuesOnConditionCheckFailure)),
		}
	}

	// the answer is mapped under the client lock: its item may be the stored one
	var out *PutItemOutput

	done := func(res frontend.Result) {
		out = &PutItemOutput{
			Attributes:       mapTypesMapToAttributeValue(res.Item),
			ConsumedCapacity: toWireConsumed(res.Consumed),
		}
	}

	var err error
	if locked {
		err = c.engine.PutItemLocked(&req, load, done)
	} else {
		err = c.engine.PutItem(&req, load, done)
	}

	return out, err
}

// DeleteItem removes an item and optionally returns old values.
func (c *Client) DeleteItem(ctx context.Context, input *DeleteItemInput) (*DeleteItemOutput, error) {
	input = sdkmap.WithTableARN(input, func(in *DeleteItemInput) **string { return &in.TableName })

	return c.deleteItem(input, false)
}

// deleteItemLocked is DeleteItem for callers that hold the client lock.
func (c *Client) deleteItemLocked(_ context.Context, input *DeleteItemInput) (*DeleteItemOutput, error) {
	return c.deleteItem(input, true)
}

// deleteItem runs a DeleteItem in the engine, as putItem does a PutItem.
func (c *Client) deleteItem(input *DeleteItemInput, locked bool) (*DeleteItemOutput, error) {
	req := frontend.Request{
		Table:                  input.TableName,
		ReturnConsumedCapacity: string(input.ReturnConsumedCapacity),
		NamesEmpty:             core.EmptyMap(input.ExpressionAttributeNames),
		ValuesEmpty:            core.EmptyMap(input.ExpressionAttributeValues),
		ExpressionSent:         core.AnySent(input.ConditionExpression),
	}

	load := func() types.DeleteItemInput {
		return types.DeleteItemInput{
			Legacy:                              types.LegacyParameters{Expected: len(input.Expected) > 0, ConditionalOperator: input.ConditionalOperator != ""},
			ConditionExpression:                 input.ConditionExpression,
			ConditionalOperator:                 toStringPtr(string(input.ConditionalOperator)),
			ExpressionAttributeNames:            toStringPtrMap(input.ExpressionAttributeNames),
			ExpressionAttributeValues:           mapAttributeValueMapToTypes(input.ExpressionAttributeValues),
			Key:                                 mapAttributeValueMapToTypes(input.Key),
			ReturnValues:                        toStringPtr(string(input.ReturnValues)),
			ReturnValuesOnConditionCheckFailure: toStringPtr(string(input.ReturnValuesOnConditionCheckFailure)),
		}
	}

	// the answer is mapped under the client lock: its item may be the stored one
	var out *DeleteItemOutput

	done := func(res frontend.Result) {
		out = &DeleteItemOutput{
			Attributes:       mapTypesMapToAttributeValue(res.Item),
			ConsumedCapacity: toWireConsumed(res.Consumed),
		}
	}

	var err error
	if locked {
		err = c.engine.DeleteItemLocked(&req, load, done)
	} else {
		err = c.engine.DeleteItem(&req, load, done)
	}

	return out, err
}

// UpdateItem modifies attributes of an item using an update expression.
func (c *Client) UpdateItem(ctx context.Context, input *UpdateItemInput) (*UpdateItemOutput, error) {
	input = sdkmap.WithTableARN(input, func(in *UpdateItemInput) **string { return &in.TableName })

	// the answer is mapped under the client lock: its item may be the stored one
	var out *UpdateItemOutput

	err := c.engine.UpdateItem(
		&frontend.Request{
			Table:                  input.TableName,
			ReturnConsumedCapacity: string(input.ReturnConsumedCapacity),
		},
		func() types.UpdateItemInput {
			return types.UpdateItemInput{
				Legacy: types.LegacyParameters{
					Expected:            len(input.Expected) > 0,
					ConditionalOperator: input.ConditionalOperator != "",
					AttributeUpdates:    len(input.AttributeUpdates) > 0,
				},
				ConditionExpression:                 input.ConditionExpression,
				ConditionalOperator:                 toStringPtr(string(input.ConditionalOperator)),
				ExpressionAttributeNames:            input.ExpressionAttributeNames,
				ExpressionAttributeValues:           mapAttributeValueMapToTypes(input.ExpressionAttributeValues),
				Key:                                 mapAttributeValueMapToTypes(input.Key),
				UpdateExpression:                    aws.ToString(input.UpdateExpression),
				EmptyExpressions:                    types.EmptyOf(input.UpdateExpression, types.UpdateExpr),
				ReturnValues:                        toStringPtr(string(input.ReturnValues)),
				ReturnValuesOnConditionCheckFailure: toStringPtr(string(input.ReturnValuesOnConditionCheckFailure)),
			}
		},
		func(res frontend.Result) {
			out = &UpdateItemOutput{
				Attributes:       mapTypesMapToAttributeValue(res.Item),
				ConsumedCapacity: toWireConsumed(res.Consumed),
			}
		},
	)

	return out, err
}

// GetItem returns a single item by key.
func (c *Client) GetItem(ctx context.Context, input *GetItemInput) (*GetItemOutput, error) {
	input = sdkmap.WithTableARN(input, func(in *GetItemInput) **string { return &in.TableName })

	// the answer is mapped under the client lock: its item may be the stored one
	var out *GetItemOutput

	err := c.engine.GetItem(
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
		func() map[string]*types.Item { return mapAttributeValueMapToTypes(input.Key) },
		func(res frontend.Result) {
			out = &GetItemOutput{
				Item:             mapTypesMapToAttributeValue(res.Item),
				ConsumedCapacity: toWireConsumed(res.Consumed),
			}
		},
	)

	return out, err
}

// Query searches items by key condition and optional filter.
func (c *Client) Query(ctx context.Context, input *QueryInput) (*QueryOutput, error) {
	c.engine.Lock()
	defer c.engine.Unlock()

	input = sdkmap.WithTableARN(input, func(in *QueryInput) **string { return &in.TableName })

	// DynamoDB Local never checks ReturnConsumedCapacity, so an invalid one is rejected, as the docs
	// say, only when nothing else in the request fails: after the search
	// answered (#243).
	mode, modeErr := capacity.ParseMode(string(input.ReturnConsumedCapacity))

	if ferr := c.failureErrFor(aws.ToString(input.TableName), aws.ToString(input.IndexName)); ferr != nil {
		return nil, ferr
	}

	if err := checkTableName(input.TableName); err != nil {
		return nil, err
	}

	table, err := c.getTable(aws.ToString(input.TableName))
	if err != nil {
		return nil, err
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
	if input.ScanIndexForward == nil {
		input.ScanIndexForward = aws.Bool(true)
	}

	res, err := table.SearchData(core.QueryInput{
		Index:                     aws.ToString(input.IndexName),
		ExpressionAttributeValues: mapAttributeValueMapToTypes(input.ExpressionAttributeValues),
		Aliases:                   input.ExpressionAttributeNames,
		ExclusiveStartKey:         mapAttributeValueMapToTypes(input.ExclusiveStartKey),
		KeyConditionExpression:    aws.ToString(input.KeyConditionExpression),
		FilterExpression:          aws.ToString(input.FilterExpression),
		ProjectionExpression:      aws.ToString(input.ProjectionExpression),
		EmptyExpressions:          core.EmptySearchExpressions(input.KeyConditionExpression, input.FilterExpression, input.ProjectionExpression),
		Select:                    string(input.Select),
		ConsistentRead:            aws.ToBool(input.ConsistentRead),
		Limit:                     int64(aws.ToInt32(input.Limit)),
		LimitSet:                  input.Limit != nil,
		ScanIndexForward:          aws.ToBool(input.ScanIndexForward),
		TrackRead:                 mode != capacity.ModeNone,
		Legacy: types.LegacyParameters{
			ConditionalOperator: input.ConditionalOperator != "",
			KeyConditions:       len(input.KeyConditions) > 0,
			QueryFilter:         len(input.QueryFilter) > 0,
			AttributesToGet:     len(input.AttributesToGet) > 0,
		},
	})
	if err != nil {
		return nil, mapKnownError(err)
	}

	if modeErr != nil {
		return nil, mapKnownError(modeErr)
	}

	out := &QueryOutput{
		Count:            int32(len(res.Items)),
		ScannedCount:     int32(res.ScannedCount),
		LastEvaluatedKey: mapTypesMapToAttributeValue(res.LastEvaluatedKey),
	}

	if input.Select != ddbtypes.SelectCount {
		out.Items = mapTypesSliceToAttributeValue(res.Items)
	}

	if mode != capacity.ModeNone {
		out.ConsumedCapacity = toWireConsumed(capacity.ForSearch(
			mode,
			aws.ToString(input.TableName), aws.ToString(input.IndexName), table.IndexKind(aws.ToString(input.IndexName)),
			res, aws.ToBool(input.ConsistentRead),
		))
	}

	return out, nil
}

// Scan iterates items (optionally filtered) and returns a page of results.
func (c *Client) Scan(ctx context.Context, input *ScanInput) (*ScanOutput, error) {
	c.engine.Lock()
	defer c.engine.Unlock()

	input = sdkmap.WithTableARN(input, func(in *ScanInput) **string { return &in.TableName })

	// DynamoDB Local never checks ReturnConsumedCapacity, so an invalid one is rejected, as the docs
	// say, only when nothing else in the request fails: after the search
	// answered (#243).
	mode, modeErr := capacity.ParseMode(string(input.ReturnConsumedCapacity))

	if ferr := c.failureErrFor(aws.ToString(input.TableName), aws.ToString(input.IndexName)); ferr != nil {
		return nil, ferr
	}

	if err := checkTableName(input.TableName); err != nil {
		return nil, err
	}

	table, err := c.getTable(aws.ToString(input.TableName))
	if err != nil {
		return nil, err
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
	res, err := table.SearchData(core.QueryInput{
		Index:                     aws.ToString(input.IndexName),
		ExpressionAttributeValues: mapAttributeValueMapToTypes(input.ExpressionAttributeValues),
		Aliases:                   input.ExpressionAttributeNames,
		ExclusiveStartKey:         mapAttributeValueMapToTypes(input.ExclusiveStartKey),
		FilterExpression:          aws.ToString(input.FilterExpression),
		ProjectionExpression:      aws.ToString(input.ProjectionExpression),
		EmptyExpressions:          core.EmptySearchExpressions(nil, input.FilterExpression, input.ProjectionExpression),
		Select:                    string(input.Select),
		ConsistentRead:            aws.ToBool(input.ConsistentRead),
		Limit:                     int64(aws.ToInt32(input.Limit)),
		LimitSet:                  input.Limit != nil,
		Scan:                      true,
		Segment:                   input.Segment,
		TotalSegments:             input.TotalSegments,
		ScanIndexForward:          true,
		TrackRead:                 mode != capacity.ModeNone,
		Legacy: types.LegacyParameters{
			ConditionalOperator: input.ConditionalOperator != "",
			ScanFilter:          len(input.ScanFilter) > 0,
			AttributesToGet:     len(input.AttributesToGet) > 0,
		},
	})
	if err != nil {
		return nil, mapKnownError(err)
	}

	if modeErr != nil {
		return nil, mapKnownError(modeErr)
	}

	out := &ScanOutput{
		Count:            int32(len(res.Items)),
		ScannedCount:     int32(res.ScannedCount),
		LastEvaluatedKey: mapTypesMapToAttributeValue(res.LastEvaluatedKey),
	}

	if input.Select != ddbtypes.SelectCount {
		out.Items = mapTypesSliceToAttributeValue(res.Items)
	}

	if mode != capacity.ModeNone {
		out.ConsumedCapacity = toWireConsumed(capacity.ForSearch(
			mode,
			aws.ToString(input.TableName), aws.ToString(input.IndexName), table.IndexKind(aws.ToString(input.IndexName)),
			res, aws.ToBool(input.ConsistentRead),
		))
	}

	return out, nil
}

const (
	batchWriteItemRequestsLimit = 25
)

// malformedWriteRequest is the shape check of a write request: DynamoDB rejects a WriteRequest that
// has both Put and Delete, or neither.
func malformedWriteRequest(req WriteRequest) bool {
	return (req.PutRequest != nil) == (req.DeleteRequest != nil)
}

func validateBatchWriteItemInput(input *BatchWriteItemInput) error {
	if input == nil {
		return nil
	}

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

	if count > batchWriteItemRequestsLimit {
		return mapKnownError(core.TooManyItemsError("BatchWriteItem", count, batchWriteItemRequestsLimit))
	}

	return nil
}

func batchWriteRequestKey(req WriteRequest) map[string]*AttributeValue {
	if req.PutRequest != nil {
		return req.PutRequest.Item
	}

	if req.DeleteRequest != nil {
		return req.DeleteRequest.Key
	}

	return nil
}

// BatchWriteItem runs put and delete sub-requests in order. An emulated failure
// (global EmulateFailure or table-scoped EmulateFailureForTable touching any table in
// the batch) hard-fails the whole call, mirroring DynamoDB returning a 500 for the
// request. UnprocessedItems is produced only by EmulateUnprocessedItems, whose
// predicate selects individual sub-requests to leave unprocessed while the rest are
// applied.
func (c *Client) BatchWriteItem(ctx context.Context, input *BatchWriteItemInput) (*BatchWriteItemOutput, error) {
	c.engine.Lock()
	defer c.engine.Unlock()

	if err := validateBatchWriteItemInput(input); err != nil {
		return nil, err
	}

	input = withBatchWriteTableARNs(input)

	emulation := c.batchEmulationLocked(sdkmap.TableNames(input.RequestItems)...)
	if emulation.failErr != nil {
		return nil, emulation.failErr
	}

	if err := c.validateBatchWriteRequests(input.RequestItems); err != nil {
		return nil, err
	}

	// DynamoDB Local never checks ReturnConsumedCapacity, so an invalid one is rejected, as the docs
	// say, only when nothing else fails and right before the writes (#448, D12).
	mode, modeErr := capacity.ParseMode(string(input.ReturnConsumedCapacity))
	if modeErr != nil {
		return nil, mapKnownError(modeErr)
	}

	unprocessed := map[string][]WriteRequest{}
	acc := capacity.NewWriteAccumulator()

	for tableName, reqs := range input.RequestItems {
		for i, req := range reqs {
			if emulation.unprocessed(tableName, i, batchWriteRequestKey(req)) {
				unprocessed[tableName] = append(unprocessed[tableName], req)

				continue
			}

			if err := c.applyBatchWriteRequest(ctx, tableName, req, mode, acc); err != nil {
				return nil, err
			}
		}
	}

	return &BatchWriteItemOutput{
		UnprocessedItems: unprocessed,
		ConsumedCapacity: wireConsumedList(acc.Consumed(mode)),
	}, nil
}

// validateBatchWriteRequests rejects the whole batch when any request is invalid, so no request
// is applied before one fails (D8). The checks and their order live in core.ValidateBatchWrite.
// Callers must hold the client lock.
func (c *Client) validateBatchWriteRequests(requestItems map[string][]WriteRequest) error {
	requests := make(map[string][]core.WriteRequest, len(requestItems))

	for name, reqs := range requestItems {
		requests[name] = nil

		for _, req := range reqs {
			var r core.WriteRequest

			switch {
			case req.PutRequest != nil:
				r.Put = mapAttributeValueMapToTypes(req.PutRequest.Item)
			case req.DeleteRequest != nil:
				r.Delete = mapAttributeValueMapToTypes(req.DeleteRequest.Key)
			}

			requests[name] = append(requests[name], r)
		}
	}

	lookup := func(name string) (*core.Table, bool) {
		table, ok := c.engine.LockedTables()[name]

		return table, ok
	}

	if err := core.ValidateBatchWrite(lookup, requests); err != nil {
		return mapKnownError(err)
	}

	return nil
}

// applyBatchWriteRequest runs one put or delete sub-request and, when consumed capacity is
// reported, bills it into acc. Sizes are measured before the request is applied: a delete bills
// the item it removes and a put the larger of the item it replaces and the item it writes.
// Callers must hold the client lock.
func (c *Client) applyBatchWriteRequest(ctx context.Context, tableName string, req WriteRequest, mode capacity.Mode, acc *capacity.WriteAccumulator) error {
	var target capacity.WriteTarget

	if mode != capacity.ModeNone {
		target = batchWriteTarget(tableName, req)
		target.Snapshot(c.tableOrNil)
	}

	var err error
	if req.PutRequest != nil {
		_, err = c.putItemLocked(ctx, &PutItemInput{
			TableName: aws.String(tableName),
			Item:      req.PutRequest.Item,
		})
	}

	if req.DeleteRequest != nil {
		_, err = c.deleteItemLocked(ctx, &DeleteItemInput{
			TableName: aws.String(tableName),
			Key:       req.DeleteRequest.Key,
		})
	}

	if err != nil {
		return err
	}

	if mode != capacity.ModeNone {
		size, indexes := target.Bill(c.tableOrNil)
		acc.Add(tableName, size, indexes, 1)
	}

	return nil
}

// batchWriteTarget describes a put or delete sub-request for billing.
func batchWriteTarget(tableName string, req WriteRequest) capacity.WriteTarget {
	if req.PutRequest != nil {
		return capacity.WriteTarget{Table: tableName, Kind: capacity.WritePut, Key: mapAttributeValueMapToTypes(req.PutRequest.Item)}
	}

	if req.DeleteRequest != nil {
		return capacity.WriteTarget{Table: tableName, Kind: capacity.WriteDelete, Key: mapAttributeValueMapToTypes(req.DeleteRequest.Key)}
	}

	return capacity.WriteTarget{Table: tableName, Kind: capacity.WriteCheck}
}

// validateBatchGetKeys runs the checks DynamoDB makes on the keys of a BatchGetItem before it looks
// at any of them (core.ValidateBatchGetKeys), and returns the keys it mapped, by the reference of
// each entry, for the read.
func validateBatchGetKeys(requestItems map[string]KeysAndAttributes) (map[string][]map[string]*types.Item, error) {
	requests := make(map[string][]map[string]*types.Item, len(requestItems))

	for name, reqs := range requestItems {
		keys := make([]map[string]*types.Item, len(reqs.Keys))
		for i, key := range reqs.Keys {
			keys[i] = mapAttributeValueMapToTypes(key)
		}

		requests[name] = keys
	}

	if err := core.ValidateBatchGetKeys(requests); err != nil {
		return nil, mapKnownError(err)
	}

	// the entries of one table, by its name and by its ARN, are one list of keys for the duplicates
	if len(sdkmap.BatchTableNames(requestItems)) < len(requestItems) {
		merged := make(map[string][]map[string]*types.Item, len(requestItems))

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

// BatchGetItem retrieves multiple items across one or more tables. Validation errors
// (invalid key schema, malformed AttributeValues, or missing tables) fail the whole
// batch. An emulated failure (global EmulateFailure or table-scoped
// EmulateFailureForTable touching any table in the batch) hard-fails the whole call.
// UnprocessedKeys is produced only by EmulateUnprocessedItems, whose predicate selects
// individual keys to leave unprocessed while the rest are fetched.
func (c *Client) BatchGetItem(ctx context.Context, input *BatchGetItemInput) (*BatchGetItemOutput, error) {
	c.engine.Lock()
	defer c.engine.Unlock()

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
		if err := core.ValidateLegacyParameters(types.LegacyParameters{AttributesToGet: len(input.RequestItems[ref].AttributesToGet) > 0}); err != nil {
			return nil, mapKnownError(err)
		}
	}

	// DynamoDB Local never checks ReturnConsumedCapacity, so an invalid one is rejected, as the docs
	// say, only when nothing else in the request fails: after every table was
	// read (#243).
	mode, modeErr := capacity.ParseMode(string(input.ReturnConsumedCapacity))

	emulation := c.batchEmulationLocked(names...)
	if emulation.failErr != nil {
		return nil, emulation.failErr
	}

	keys, err := validateBatchGetKeys(input.RequestItems)
	if err != nil {
		return nil, err
	}

	responses := make(map[string][]map[string]*AttributeValue, len(names))
	for _, name := range names {
		responses[name] = []map[string]*AttributeValue{}
	}

	unprocessed := map[string]KeysAndAttributes{}
	unitsByTable := map[string]float64{}
	read := map[string]int{}

	// core.ReadBatchGet checks the batch in Local's order (the tables and keys of every entry, then
	// the projection of each entry) and reads the items of an entry as its projection passes.
	if err := c.batchGetReads(refs, entries, keys); err != nil {
		return nil, err
	}

	for i, ref := range refs {
		tableName := core.TableNameOf(ref)
		reqs := input.RequestItems[ref]

		tableResponses, unprocessedKeys, units := c.batchGetItemForTable(tableName, reqs, entries[i].Read, read[tableName], emulation, mode)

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

	return &BatchGetItemOutput{
		Responses:        responses,
		UnprocessedKeys:  unprocessed,
		ConsumedCapacity: wireConsumedSlice(mode, unitsByTable),
	}, nil
}

// withUnprocessedKeys is the entry of UnprocessedKeys of a table with the keys of an entry of the
// batch left to retry: the keys go together under the name, with the options of the first entry.
func withUnprocessedKeys(unprocessed map[string]KeysAndAttributes, tableName string, reqs KeysAndAttributes, keys []map[string]*AttributeValue) KeysAndAttributes {
	again, retried := unprocessed[tableName]
	if !retried {
		again = reqs
		again.Keys = nil
	}

	again.Keys = append(again.Keys, keys...)

	return again
}

// batchGetItemForTable answers one entry of a BatchGetItem from the items core read for it: the
// items, the keys the emulation left unprocessed, and the capacity used. Callers must hold the client lock.
func (c *Client) batchGetItemForTable(tableName string, reqs KeysAndAttributes, read []core.ReadItem, first int, emulation batchEmulation, mode capacity.Mode) ([]map[string]*AttributeValue, []map[string]*AttributeValue, float64) {
	responses := make([]map[string]*AttributeValue, 0, len(reqs.Keys))
	unprocessedKeys := make([]map[string]*AttributeValue, 0, len(reqs.Keys))

	consistent := aws.ToBool(reqs.ConsistentRead)
	units := 0.0

	for i, key := range reqs.Keys {
		// the keys of a table named twice go on counting where the entry before stopped (first)
		if emulation.unprocessed(tableName, first+i, key) {
			unprocessedKeys = append(unprocessedKeys, key)

			continue
		}

		item := mapTypesMapToAttributeValue(read[i].Projected)

		// A read is billed by the stored item, whatever the projection (#282).
		if mode != capacity.ModeNone {
			units += capacity.ReadUnits(capacity.Size(read[i].Stored), consistent)
		}

		if len(item) > 0 {
			responses = append(responses, item)
		}
	}

	return responses, unprocessedKeys, units
}

// batchGetEntries is the entry of each reference of a BatchGetItem, in the order of refs, with the
// table, the projection and the names; the keys come after they are checked.
func batchGetEntries(refs []string, requestItems map[string]KeysAndAttributes) []core.BatchGetEntry {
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
func (c *Client) batchGetReads(refs []string, entries []core.BatchGetEntry, keys map[string][]map[string]*types.Item) error {
	for i, ref := range refs {
		entries[i].Keys = keys[ref]
	}

	return mapKnownError(core.ReadBatchGet(entries, c.getTable))
}

// TransactWriteItems executes a set of Put, Update, Delete, and ConditionCheck operations atomically.
// If any operation fails the entire transaction is rolled back with an undo log of the items it wrote (core.Undo).
func (c *Client) TransactWriteItems(ctx context.Context, input *TransactWriteItemsInput) (*TransactWriteItemsOutput, error) {
	consumed, err := c.engine.TransactWriteItems(&frontend.TransactWrite{
		Items:                  len(input.TransactItems),
		ItemsNull:              input.TransactItems == nil,
		Token:                  input.ClientRequestToken,
		ReturnConsumedCapacity: string(input.ReturnConsumedCapacity),
	}, func() []core.TransactWriteOp { return transactWriteOps(input.TransactItems) })
	if err != nil {
		return nil, err
	}

	return &TransactWriteItemsOutput{ConsumedCapacity: wireConsumedList(consumed)}, nil
}

// transactWriteOps maps the request once: one operation for each Put, Update, Delete and
// ConditionCheck a member sets, in request order. An empty member has none and a member that sets
// several has one each, which the engine rejects.
func transactWriteOps(items []TransactWriteItem) []core.TransactWriteOp {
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

func transactWriteOp(index int, kind core.TransactItemKind, table *string, item map[string]*AttributeValue, update, condition *string, names map[string]string, values map[string]*AttributeValue, rv string) core.TransactWriteOp {
	return core.TransactWriteOp{
		Index: index, Kind: kind, Table: aws.ToString(table),
		Item:                                mapAttributeValueMapToTypes(item),
		UpdateExpression:                    update,
		ConditionExpression:                 condition,
		Names:                               names,
		Values:                              mapAttributeValueMapToTypes(values),
		ReturnValuesOnConditionCheckFailure: rv,
	}
}

// TransactGetItems atomically retrieves multiple items from one or more tables.
func (c *Client) TransactGetItems(ctx context.Context, input *TransactGetItemsInput) (*TransactGetItemsOutput, error) {
	// a nil input is an empty request, as in the client of the SDK
	if input == nil {
		input = &TransactGetItemsInput{}
	}

	var out *TransactGetItemsOutput

	err := c.engine.TransactGetItems(&frontend.TransactGet{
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
	}, func(i int) map[string]*types.Item {
		return mapAttributeValueMapToTypes(input.TransactItems[i].Get.Key)
	}, func(entries []frontend.TransactGetEntry, consumed []*capacity.Consumed) {
		responses := make([]ItemResponse, len(entries))

		for i := range entries {
			responses[i] = ItemResponse{Item: mapTypesMapToAttributeValue(entries[i].Item)}
		}

		out = &TransactGetItemsOutput{Responses: responses, ConsumedCapacity: wireConsumedList(consumed)}
	})

	return out, err
}

// Utilities
func mapTypesSliceToAttributeValue(items []map[string]*types.Item) []map[string]*AttributeValue {
	out := make([]map[string]*AttributeValue, len(items))
	for i, it := range items {
		out[i] = mapTypesMapToAttributeValue(it)
	}

	return out
}

// mapKnownError is sdkmap.MapKnownError, with the empty item an error carries as nil, as server
// answers.
func mapKnownError(err error) error {
	return sdkmap.MapKnownError(err, sdkmap.EmptyAsNil)
}

func toStringPtrMap(in map[string]string) map[string]*string {
	if len(in) == 0 {
		return nil
	}

	out := make(map[string]*string, len(in))

	for k, v := range in {
		out[k] = aws.String(v)
	}

	return out
}

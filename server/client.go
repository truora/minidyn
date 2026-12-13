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

// setClientRequestTokenClock sets the clock the 10 minute window of a TransactWriteItems
// ClientRequestToken is measured with. A nil clock restores the wall clock.
func (c *Client) setClientRequestTokenClock(now func() time.Time) {
	c.engine.SetClientRequestTokenClock(now)
}

func (c *Client) setIndexActivationDelay(delay time.Duration) {
	c.engine.SetIndexActivationDelay(delay)
}

// Table helpers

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

	return c.putItem(input)
}

// putItem runs a PutItem in the engine. The engine calls load and done, which map the rest of the
// request and the answer; they are closures that only the engine calls, which is what keeps the
// inputs on the stack. The engine sets the TableName and the ReturnConsumedCapacity of the mapped
// input.
func (c *Client) putItem(input *PutItemInput) (*PutItemOutput, error) {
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

	err := c.engine.PutItem(&req, load, done)

	return out, err
}

// DeleteItem removes an item and optionally returns old values.
func (c *Client) DeleteItem(ctx context.Context, input *DeleteItemInput) (*DeleteItemOutput, error) {
	input = sdkmap.WithTableARN(input, func(in *DeleteItemInput) **string { return &in.TableName })

	return c.deleteItem(input)
}

// deleteItem runs a DeleteItem in the engine, as putItem does a PutItem.
func (c *Client) deleteItem(input *DeleteItemInput) (*DeleteItemOutput, error) {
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

	err := c.engine.DeleteItem(&req, load, done)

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

// malformedWriteRequest is the shape check of a write request: DynamoDB rejects a WriteRequest that
// has both Put and Delete, or neither.
func malformedWriteRequest(req WriteRequest) bool {
	return (req.PutRequest != nil) == (req.DeleteRequest != nil)
}

// batchWriteRequestKey is the raw payload a matcher sees, of a request that passed the shape check.
func batchWriteRequestKey(req WriteRequest) map[string]*AttributeValue {
	if req.PutRequest != nil {
		return req.PutRequest.Item
	}

	return req.DeleteRequest.Key
}

// BatchWriteItem runs put and delete sub-requests in order. An emulated failure
// (global EmulateFailure or table-scoped EmulateFailureForTable touching any table in
// the batch) hard-fails the whole call, mirroring DynamoDB returning a 500 for the
// request. UnprocessedItems is produced only by EmulateUnprocessedItems, whose
// predicate selects individual sub-requests to leave unprocessed while the rest are
// applied.
func (c *Client) BatchWriteItem(ctx context.Context, input *BatchWriteItemInput) (*BatchWriteItemOutput, error) {
	req, requests := frontend.NewBatchWrite(input.RequestItems, malformedWriteRequest, string(input.ReturnConsumedCapacity))

	// the predicate runs under the client lock, and only when a matcher is armed
	unprocessed := func(table string, i int) bool {
		stored, _ := c.engine.UnprocessedMatcher(table)
		match, ok := stored.(func(int, map[string]*AttributeValue) bool)

		return ok && match(i, batchWriteRequestKey(requests[table][i]))
	}

	consumed, err := c.engine.BatchWriteItem(&req, unprocessed, func(tables []frontend.BatchWriteTable) {
		frontend.MapBatchWrite(tables, requests, mapWriteRequest)
	})
	if err != nil {
		return nil, err
	}

	return &BatchWriteItemOutput{
		UnprocessedItems: frontend.UnprocessedWrites(req.Tables, requests),
		ConsumedCapacity: wireConsumedList(consumed),
	}, nil
}

// mapWriteRequest maps a put or delete of a batch into core's request, which keeps an empty Item or
// Key as an empty non-nil map, so core validates it instead of taking it for a missing one. The
// engine has checked that a request sets a put or a delete, and only one, before this runs.
func mapWriteRequest(req WriteRequest) core.WriteRequest {
	if req.PutRequest != nil {
		return core.WriteRequest{Put: mapAttributeValueMapToTypes(req.PutRequest.Item)}
	}

	return core.WriteRequest{Delete: mapAttributeValueMapToTypes(req.DeleteRequest.Key)}
}

// BatchGetItem retrieves multiple items across one or more tables. Validation errors
// (invalid key schema, malformed AttributeValues, or missing tables) fail the whole
// batch. An emulated failure (global EmulateFailure or table-scoped
// EmulateFailureForTable touching any table in the batch) hard-fails the whole call.
// UnprocessedKeys is produced only by EmulateUnprocessedItems, whose predicate selects
// individual keys to leave unprocessed while the rest are fetched.
func (c *Client) BatchGetItem(ctx context.Context, input *BatchGetItemInput) (*BatchGetItemOutput, error) {
	// the answer is mapped under the client lock: its items may be the stored ones
	var out *BatchGetItemOutput

	// the predicate runs under the client lock, and only when a matcher is armed: it is key i of the
	// table, counted over the entries that name it
	arn := sdkmap.NamesATableARN(input.RequestItems)
	unprocessed := func(table string, i int) bool {
		stored, _ := c.engine.UnprocessedMatcher(table)

		match, ok := stored.(func(int, map[string]*AttributeValue) bool)
		if !ok {
			return false
		}

		return match(i, sdkmap.BatchGetKey(input.RequestItems, arn, table, i, requestedKeys))
	}

	err := c.engine.BatchGetItem(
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
			frontend.MapBatchGetKeys(entries, input.RequestItems, requestedKeys, mapAttributeValueMapToTypes)
		},
		func(entries []core.BatchGetEntry, consumed []*capacity.Consumed) {
			out = &BatchGetItemOutput{
				Responses:        make(map[string][]map[string]*AttributeValue, len(entries)),
				UnprocessedKeys:  map[string]KeysAndAttributes{},
				ConsumedCapacity: wireConsumedList(consumed),
			}

			for i := range entries {
				answerBatchGetEntry(out, &entries[i], input.RequestItems[entries[i].Table])
			}
		},
	)

	return out, err
}

// requestedKeys lists the keys of the request of a table.
func requestedKeys(reqs KeysAndAttributes) []map[string]*AttributeValue { return reqs.Keys }

// answerBatchGetEntry adds one entry of a BatchGetItem to the answer, under the name of its table:
// the items it found, and the keys the emulation left unprocessed, which go together under the name
// with the options of the first entry that had any.
func answerBatchGetEntry(out *BatchGetItemOutput, entry *core.BatchGetEntry, reqs KeysAndAttributes) {
	name := core.TableNameOf(entry.Table)

	items, answered := out.Responses[name]
	if !answered {
		items = make([]map[string]*AttributeValue, 0, len(entry.Keys))
	}

	left := entry.Unprocessed

	for j := range entry.Keys {
		if len(left) > 0 && left[0] == j {
			left = left[1:]

			continue
		}

		if item := mapTypesMapToAttributeValue(entry.Read[j].Projected); len(item) > 0 {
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
		again.Keys = make([]map[string]*AttributeValue, 0, len(entry.Unprocessed))
	}

	for _, j := range entry.Unprocessed {
		again.Keys = append(again.Keys, reqs.Keys[j])
	}

	out.UnprocessedKeys[name] = again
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

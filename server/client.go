package server

import (
	"context"
	"errors"
	"maps"
	"slices"
	"sync"
	"time"

	"github.com/aws/aws-sdk-go-v2/aws"
	ddbtypes "github.com/aws/aws-sdk-go-v2/service/dynamodb/types"
	"github.com/aws/smithy-go"
	"github.com/truora/minidyn/capacity"
	"github.com/truora/minidyn/core"
	"github.com/truora/minidyn/interpreter"
	"github.com/truora/minidyn/types"
)

// Client implements a DynamoDB-like engine backed by core.Table.
type Client struct {
	tables               map[string]*core.Table
	mu                   sync.Mutex
	langInterpreter      *interpreter.Language
	nativeInterpreter    *interpreter.Native
	useNativeInterpreter bool
	forceFailureErr      error
	tableFailureErrs     map[string]error
	unprocessedMatchers  map[string]func(int, map[string]*AttributeValue) bool
	indexActivationDelay time.Duration
	// tokens remembers the ClientRequestToken of every successful TransactWriteItems (#345).
	tokens core.TransactTokens
}

// NewClient creates a new in-memory DynamoDB-compatible client used by the HTTP server.
func NewClient() *Client {
	return &Client{
		tables:              map[string]*core.Table{},
		mu:                  sync.Mutex{},
		nativeInterpreter:   interpreter.NewNativeInterpreter(),
		langInterpreter:     &interpreter.Language{},
		tableFailureErrs:    map[string]error{},
		unprocessedMatchers: map[string]func(int, map[string]*AttributeValue) bool{},
	}
}

func (c *Client) setFailureCondition(err error) {
	c.mu.Lock()
	defer c.mu.Unlock()

	c.forceFailureErr = err
}

// failureKey builds the lookup key for a table-scoped failure. An empty index
// means the failure applies to the whole table.
func failureKey(table, index string) string {
	return table + "\x00" + index
}

// setTableFailureCondition scopes a failure to a table, or to a specific index of
// that table when index is not empty. A nil err clears that exact scope.
func (c *Client) setTableFailureCondition(table, index string, err error) {
	c.mu.Lock()
	defer c.mu.Unlock()

	key := failureKey(table, index)

	if err == nil {
		delete(c.tableFailureErrs, key)

		return
	}

	c.tableFailureErrs[key] = err
}

// failureErrFor resolves the emulated error for an operation targeting the given
// table and index. A global failure overrides everything; otherwise an
// index-scoped failure (when index is set) wins over a table-wide one. Callers
// must hold c.mu.
func (c *Client) failureErrFor(table, index string) error {
	if c.forceFailureErr != nil {
		return c.forceFailureErr
	}

	if index != "" {
		if err := c.tableFailureErrs[failureKey(table, index)]; err != nil {
			return err
		}
	}

	return c.tableFailureErrs[failureKey(table, "")]
}

// tableOnlyFailureErr returns the table-scoped failure armed for the whole
// table, ignoring the global failure. CreateTable, UpdateTable, DeleteTable and
// DescribeTable use it so that a global failure armed before the tables are
// created does not break the setup (#300). Callers must hold c.mu.
func (c *Client) tableOnlyFailureErr(table string) error {
	return c.tableFailureErrs[failureKey(table, "")]
}

// setUnprocessedMatcher installs a predicate that marks matching sub-requests of a
// batch operation on tableName as unprocessed. A nil match clears the predicate for
// that table.
func (c *Client) setUnprocessedMatcher(tableName string, match func(int, map[string]*AttributeValue) bool) {
	c.mu.Lock()
	defer c.mu.Unlock()

	if match == nil {
		delete(c.unprocessedMatchers, tableName)

		return
	}

	c.unprocessedMatchers[tableName] = match
}

// clearUnprocessedMatchers removes every batch partial-failure predicate.
func (c *Client) clearUnprocessedMatchers() {
	c.mu.Lock()
	defer c.mu.Unlock()

	c.unprocessedMatchers = map[string]func(int, map[string]*AttributeValue) bool{}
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
// failure hard-fails the whole batch. Callers must hold c.mu.
func (c *Client) batchEmulationLocked(tables ...string) batchEmulation {
	snap := batchEmulation{}

	if c.forceFailureErr != nil {
		snap.failErr = c.forceFailureErr

		return snap
	}

	for _, table := range tables {
		if err := c.failureErrFor(table, ""); err != nil {
			snap.failErr = err

			return snap
		}
	}

	for _, table := range tables {
		if match, ok := c.unprocessedMatchers[table]; ok {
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
	c.mu.Lock()
	defer c.mu.Unlock()

	c.tokens.SetClock(now)
}

func (c *Client) setIndexActivationDelay(delay time.Duration) {
	c.mu.Lock()
	defer c.mu.Unlock()

	c.indexActivationDelay = delay

	for _, table := range c.tables {
		table.IndexActivationDelay = delay
	}
}

// Table helpers

// withTableARN returns input with the name of the table an ARN stands for in place of the ARN: a
// table is named by its ARN wherever DynamoDB takes a table name (#348). Everything after it, the
// failures armed for the table, the lookup, the capacity and the names in the answer, goes by the
// name of the table, as DynamoDB Local answers. What is not the ARN of a table is left as it is, for
// the check of the name to report. input is not changed: a request that names its table by ARN is
// copied.
func withTableARN[T any](input *T, table func(*T) **string) *T {
	name := aws.ToString(*table(input))

	resolved := core.TableNameOf(name)
	if resolved == name {
		return input
	}

	out := *input
	*table(&out) = &resolved

	return &out
}

// withBatchWriteTableARNs names the tables of a BatchWriteItem by their names, where the request
// names them by ARN. A table named twice, by its name and by an ARN, is one table with the requests
// of both, so its keys are compared with each other. DynamoDB Local keeps them apart (#348).
func withBatchWriteTableARNs(input *BatchWriteItemInput) *BatchWriteItemInput {
	if !namesATableARN(input.RequestItems) {
		return input
	}

	requests := make(map[string][]WriteRequest, len(input.RequestItems))

	for _, ref := range tableNames(input.RequestItems) {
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
	if !namesATableARN(requestItems) {
		return nil
	}

	return mapKnownError(core.ValidateBatchWriteLists(listLengths(requestItems)))
}

// listLengths is the length of the list of each entry of a batch.
func listLengths[V any](requestItems map[string][]V) map[string]int {
	lengths := make(map[string]int, len(requestItems))
	for ref, list := range requestItems {
		lengths[ref] = len(list)
	}

	return lengths
}

// namesATableARN reports whether a key of a batch is the ARN of a table.
func namesATableARN[V any](requestItems map[string]V) bool {
	for ref := range requestItems {
		if core.TableNameOf(ref) != ref {
			return true
		}
	}

	return false
}

// withTransactWriteTableARNs names the table of every operation of a TransactWriteItems by its
// name, where the request names it by ARN. DynamoDB Local answers a missing table to an ARN here;
// the API reference takes it (#348).
func withTransactWriteTableARNs(input *TransactWriteItemsInput) *TransactWriteItemsInput {
	named := false

	for _, item := range input.TransactItems {
		for _, ref := range transactWriteOperationTables(item) {
			named = named || core.TableNameOf(ref) != ref
		}
	}

	if !named {
		return input
	}

	items := make([]TransactWriteItem, len(input.TransactItems))

	for i, item := range input.TransactItems {
		if item.Put != nil {
			put := *item.Put
			put.TableName = resolvedTable(put.TableName)
			item.Put = &put
		}

		if item.Update != nil {
			update := *item.Update
			update.TableName = resolvedTable(update.TableName)
			item.Update = &update
		}

		if item.Delete != nil {
			del := *item.Delete
			del.TableName = resolvedTable(del.TableName)
			item.Delete = &del
		}

		if item.ConditionCheck != nil {
			check := *item.ConditionCheck
			check.TableName = resolvedTable(check.TableName)
			item.ConditionCheck = &check
		}

		items[i] = item
	}

	out := *input
	out.TransactItems = items

	return &out
}

// withTransactGetTableARNs is withTransactWriteTableARNs for a TransactGetItems.
func withTransactGetTableARNs(input *TransactGetItemsInput) *TransactGetItemsInput {
	named := false

	for _, item := range input.TransactItems {
		if item.Get != nil {
			named = named || core.TableNameOf(aws.ToString(item.Get.TableName)) != aws.ToString(item.Get.TableName)
		}
	}

	if !named {
		return input
	}

	items := make([]TransactGetItem, len(input.TransactItems))

	for i, item := range input.TransactItems {
		if item.Get != nil {
			get := *item.Get
			get.TableName = resolvedTable(get.TableName)
			item.Get = &get
		}

		items[i] = item
	}

	out := *input
	out.TransactItems = items

	return &out
}

// resolvedTable is the name of the table a reference stands for, as core.TableNameOf.
func resolvedTable(ref *string) *string {
	if ref == nil {
		return nil
	}

	name := core.TableNameOf(aws.ToString(ref))
	if name == *ref {
		return ref
	}

	return &name
}

// checkTableName rejects the name of a table that DynamoDB would not accept (#342). It is the
// first check of the request after an emulated failure (D13), ahead of its expressions and the
// lookup of the table. A table ARN is checked as DynamoDB Local does (#348), and a null name, which
// only raw JSON sends, is not the same as an empty one (#417).
func checkTableName(name *string) error {
	return mapKnownError(core.ValidateTableReferenceOf(name))
}

// getTable returns the named table. Callers must hold c.mu.
func (c *Client) getTable(tableName string) (*core.Table, error) {
	table, ok := c.tables[tableName]
	if !ok {
		return nil, &ddbtypes.ResourceNotFoundException{Message: aws.String("Cannot do operations on a non-existent table")}
	}

	return table, nil
}

// CreateTable creates a new table in the in-memory engine.
func (c *Client) CreateTable(ctx context.Context, input *CreateTableInput) (*CreateTableOutput, error) {
	c.mu.Lock()
	defer c.mu.Unlock()

	tableName := aws.ToString(input.TableName)

	if ferr := c.tableOnlyFailureErr(tableName); ferr != nil {
		return nil, ferr
	}

	// the name is the first thing DynamoDB checks of the request, and an ARN is no name here
	if err := core.ValidateTableName(tableName); err != nil {
		return nil, mapKnownError(err)
	}

	if _, ok := c.tables[tableName]; ok {
		return nil, &ddbtypes.ResourceInUseException{Message: aws.String("Cannot create preexisting table")}
	}

	table := core.NewTable(tableName)

	primary := &types.CreateTableInput{
		KeySchema:                 mapKeySchema(input.KeySchema),
		ProvisionedThroughput:     mapProvisionedThroughput(input.ProvisionedThroughput),
		DeletionProtectionEnabled: input.DeletionProtectionEnabled,
		OnDemandThroughput:        mapOnDemandThroughput(input.OnDemandThroughput),
	}

	gsis, lsis := mapGSI(input.GlobalSecondaryIndexes), mapLSI(input.LocalSecondaryIndexes)
	input.raw.apply(primary.KeySchema, gsis, lsis)

	// DynamoDB reads the shape of the key schema before the attribute definitions
	if err := table.ValidateCreateKeySchema(primary.KeySchema); err != nil {
		return nil, mapKnownError(err)
	}

	if err := table.SetCreateAttributeDefinitions(mapAttributeDefinitions(input.AttributeDefinitions)); err != nil {
		return nil, mapKnownError(err)
	}

	table.BillingMode = toStringPtr(string(input.BillingMode))
	table.NativeInterpreter = c.nativeInterpreter
	table.UseNativeInterpreter = c.useNativeInterpreter
	table.LangInterpreter = c.langInterpreter
	table.IndexActivationDelay = c.indexActivationDelay

	if err := table.CreatePrimaryIndex(primary); err != nil {
		return nil, mapKnownError(err)
	}

	if err := table.AddIndexes(gsis, lsis); err != nil {
		return nil, mapKnownError(err)
	}

	if err := table.ValidateCreate(primary); err != nil {
		return nil, mapKnownError(err)
	}

	c.tables[tableName] = table

	return &CreateTableOutput{TableDescription: describeTableJSON(table.Description(tableName))}, nil
}

// UpdateTable applies metadata changes, including GSI updates.
func (c *Client) UpdateTable(ctx context.Context, input *UpdateTableInput) (*UpdateTableOutput, error) {
	c.mu.Lock()
	defer c.mu.Unlock()

	input = withTableARN(input, func(in *UpdateTableInput) **string { return &in.TableName })

	tableName := aws.ToString(input.TableName)

	if ferr := c.tableOnlyFailureErr(tableName); ferr != nil {
		return nil, ferr
	}

	if err := checkTableName(input.TableName); err != nil {
		return nil, err
	}

	table, ok := c.tables[tableName]
	if !ok {
		return nil, &ddbtypes.ResourceNotFoundException{Message: aws.String("Cannot do operations on a non-existent table")}
	}

	updates := mapGSIUpdate(input.GlobalSecondaryIndexUpdates)
	input.raw.apply(updates)

	desc, err := table.UpdateTable(tableName, &types.UpdateTableInput{
		AttributeDefinitions:        mapAttributeDefinitions(input.AttributeDefinitions),
		BillingMode:                 toStringPtr(string(input.BillingMode)),
		DeletionProtectionEnabled:   input.DeletionProtectionEnabled,
		GlobalSecondaryIndexUpdates: updates,
		OnDemandThroughput:          mapOnDemandThroughput(input.OnDemandThroughput),
		ProvisionedThroughput:       mapProvisionedThroughput(input.ProvisionedThroughput),
		UnsupportedChanges:          types.HasUnsupportedUpdateTableChanges(input),
	})

	return &UpdateTableOutput{TableDescription: describeTableJSON(desc)}, mapKnownError(err)
}

// DeleteTable removes a table and its data.
func (c *Client) DeleteTable(ctx context.Context, input *DeleteTableInput) (*DeleteTableOutput, error) {
	c.mu.Lock()
	defer c.mu.Unlock()

	input = withTableARN(input, func(in *DeleteTableInput) **string { return &in.TableName })

	tableName := aws.ToString(input.TableName)

	if ferr := c.tableOnlyFailureErr(tableName); ferr != nil {
		return nil, ferr
	}

	if err := checkTableName(input.TableName); err != nil {
		return nil, err
	}

	table, err := c.getTable(tableName)
	if err != nil {
		return nil, err
	}

	if err := table.CheckDeletable(); err != nil {
		return nil, mapKnownError(err)
	}

	desc := describeTableJSON(table.Description(tableName))

	table.ForgetNativeRegistrations()
	delete(c.tables, tableName)

	return &DeleteTableOutput{TableDescription: desc}, nil
}

// DescribeTable returns table metadata.
func (c *Client) DescribeTable(ctx context.Context, input *DescribeTableInput) (*DescribeTableOutput, error) {
	c.mu.Lock()
	defer c.mu.Unlock()

	input = withTableARN(input, func(in *DescribeTableInput) **string { return &in.TableName })

	tableName := aws.ToString(input.TableName)

	if ferr := c.tableOnlyFailureErr(tableName); ferr != nil {
		return nil, ferr
	}

	if err := checkTableName(input.TableName); err != nil {
		return nil, err
	}

	table, err := c.getTable(tableName)
	if err != nil {
		return nil, err
	}

	return &DescribeTableOutput{Table: describeTableJSON(table.Description(tableName))}, nil
}

// ListTables returns the table names in byte order, one page at a time.
func (c *Client) ListTables(ctx context.Context, input *ListTablesInput) (*ListTablesOutput, error) {
	c.mu.Lock()
	defer c.mu.Unlock()

	// ListTables names no table, so it fails under the global failure only (#300).
	if ferr := c.forceFailureErr; ferr != nil {
		return nil, ferr
	}

	names, last, err := core.ListTableNames(c.tables, input.ExclusiveStartTableName, input.Limit)
	if err != nil {
		return nil, mapKnownError(err)
	}

	return &ListTablesOutput{TableNames: names, LastEvaluatedTableName: last}, nil
}

// ClearTable removes all data from a specific table, including its indexes.
func (c *Client) ClearTable(tableName string) error {
	c.mu.Lock()
	defer c.mu.Unlock()

	table, err := c.getTable(tableName)
	if err != nil {
		return err
	}

	table.Clear()

	for _, index := range table.Indexes {
		index.Clear()
	}

	return nil
}

// ClearAllTables removes all data from every table and its indexes.
func (c *Client) ClearAllTables() {
	c.mu.Lock()
	defer c.mu.Unlock()

	for _, table := range c.tables {
		table.Clear()

		for _, index := range table.Indexes {
			index.Clear()
		}
	}
}

// Reset removes all tables and their indexes from the in-memory client.
func (c *Client) Reset() {
	c.mu.Lock()
	defer c.mu.Unlock()

	for name, table := range c.tables {
		table.ForgetNativeRegistrations()
		delete(c.tables, name)
	}

	c.tokens.Reset()
}

// PutItem inserts or replaces an item.
func (c *Client) PutItem(ctx context.Context, input *PutItemInput) (*PutItemOutput, error) {
	c.mu.Lock()
	defer c.mu.Unlock()

	input = withTableARN(input, func(in *PutItemInput) **string { return &in.TableName })

	return c.putItemLocked(ctx, input)
}

// checkLegacyWrite reports the legacy parameters of a PutItem or DeleteItem where DynamoDB Local
// reports the mixed-parameter error: after the format of the table name, the table lookup and
// ReturnValues, and ahead of the placeholders (#156). The other checks stay where they were.
func (c *Client) checkLegacyWrite(tableName *string, legacy types.LegacyParameters, returnValues *string) error {
	legacyErr := core.ValidateLegacyParameters(legacy)
	if legacyErr == nil {
		return nil
	}

	if _, err := c.getTable(aws.ToString(tableName)); err != nil {
		return err
	}

	if err := core.ValidateNoneOrAllOldReturnValues(returnValues); err != nil {
		return mapKnownError(err)
	}

	return mapKnownError(legacyErr)
}

// putItemLocked is PutItem for callers that hold c.mu.
func (c *Client) putItemLocked(_ context.Context, input *PutItemInput) (*PutItemOutput, error) {
	mode, modeErr := capacity.ParseMode(string(input.ReturnConsumedCapacity))
	if modeErr != nil {
		return nil, mapKnownError(modeErr)
	}

	if ferr := c.failureErrFor(aws.ToString(input.TableName), ""); ferr != nil {
		return nil, ferr
	}

	if err := checkTableName(input.TableName); err != nil {
		return nil, err
	}

	if err := validateEmptyMaps(input.ExpressionAttributeNames, input.ExpressionAttributeValues, input.ConditionExpression); err != nil {
		return nil, err
	}

	if err := c.checkLegacyWrite(input.TableName, types.LegacyParameters{Expected: len(input.Expected) > 0, ConditionalOperator: input.ConditionalOperator != ""}, toStringPtr(string(input.ReturnValues))); err != nil {
		return nil, err
	}

	if err := validateExpressionAttributes(
		types.EmptyOf(input.ConditionExpression, types.ConditionExpr),
		input.ExpressionAttributeNames,
		keysFromAttributeValueMap(input.ExpressionAttributeValues),
		aws.ToString(input.ConditionExpression),
	); err != nil {
		return nil, err
	}

	table, err := c.getTable(aws.ToString(input.TableName))
	if err != nil {
		return nil, err
	}

	putItem := mapAttributeValueMapToTypes(input.Item)

	var before map[string]*types.Item
	if mode != capacity.ModeNone {
		before = table.StoredItem(putItem)
	}

	item, err := table.Put(&types.PutItemInput{
		TableName:                           input.TableName,
		Legacy:                              types.LegacyParameters{Expected: len(input.Expected) > 0, ConditionalOperator: input.ConditionalOperator != ""},
		ConditionExpression:                 input.ConditionExpression,
		ConditionalOperator:                 toStringPtr(string(input.ConditionalOperator)),
		ExpressionAttributeNames:            input.ExpressionAttributeNames,
		ExpressionAttributeValues:           mapAttributeValueMapToTypes(input.ExpressionAttributeValues),
		Item:                                putItem,
		ReturnConsumedCapacity:              toStringPtr(string(input.ReturnConsumedCapacity)),
		ReturnItemCollectionMetrics:         toStringPtr(string(input.ReturnItemCollectionMetrics)),
		ReturnValues:                        toStringPtr(string(input.ReturnValues)),
		ReturnValuesOnConditionCheckFailure: toStringPtr(string(input.ReturnValuesOnConditionCheckFailure)),
	})
	if err != nil {
		return nil, mapKnownError(err)
	}

	return &PutItemOutput{
		Attributes: mapTypesMapToAttributeValue(item),
		ConsumedCapacity: toWireConsumed(capacity.ForItemWrite(
			mode, table, aws.ToString(input.TableName), putItem, before, putItem,
		)),
	}, nil
}

// DeleteItem removes an item and optionally returns old values.
func (c *Client) DeleteItem(ctx context.Context, input *DeleteItemInput) (*DeleteItemOutput, error) {
	c.mu.Lock()
	defer c.mu.Unlock()

	input = withTableARN(input, func(in *DeleteItemInput) **string { return &in.TableName })

	return c.deleteItemLocked(ctx, input)
}

// deleteItemLocked is DeleteItem for callers that hold c.mu.
func (c *Client) deleteItemLocked(_ context.Context, input *DeleteItemInput) (*DeleteItemOutput, error) {
	mode, modeErr := capacity.ParseMode(string(input.ReturnConsumedCapacity))
	if modeErr != nil {
		return nil, mapKnownError(modeErr)
	}

	if ferr := c.failureErrFor(aws.ToString(input.TableName), ""); ferr != nil {
		return nil, ferr
	}

	if err := checkTableName(input.TableName); err != nil {
		return nil, err
	}

	if err := validateEmptyMaps(input.ExpressionAttributeNames, input.ExpressionAttributeValues, input.ConditionExpression); err != nil {
		return nil, err
	}

	if err := c.checkLegacyWrite(input.TableName, types.LegacyParameters{Expected: len(input.Expected) > 0, ConditionalOperator: input.ConditionalOperator != ""}, toStringPtr(string(input.ReturnValues))); err != nil {
		return nil, err
	}

	if err := core.ValidateReturnValuesOnConditionCheckFailure(toStringPtr(string(input.ReturnValuesOnConditionCheckFailure))); err != nil {
		return nil, mapKnownError(err)
	}

	if err := validateExpressionAttributes(
		types.EmptyOf(input.ConditionExpression, types.ConditionExpr),
		input.ExpressionAttributeNames,
		keysFromAttributeValueMap(input.ExpressionAttributeValues),
		aws.ToString(input.ConditionExpression),
	); err != nil {
		return nil, err
	}

	table, err := c.getTable(aws.ToString(input.TableName))
	if err != nil {
		return nil, err
	}

	deleteKey := mapAttributeValueMapToTypes(input.Key)

	// Delete only returns the old item for ALL_OLD, so measure it before deleting.
	var stored map[string]*types.Item
	if mode != capacity.ModeNone {
		stored = table.StoredItem(deleteKey)
	}

	item, err := table.Delete(&types.DeleteItemInput{
		TableName:                           input.TableName,
		Legacy:                              types.LegacyParameters{Expected: len(input.Expected) > 0, ConditionalOperator: input.ConditionalOperator != ""},
		ConditionExpression:                 input.ConditionExpression,
		ConditionalOperator:                 toStringPtr(string(input.ConditionalOperator)),
		ExpressionAttributeNames:            toStringPtrMap(input.ExpressionAttributeNames),
		ExpressionAttributeValues:           mapAttributeValueMapToTypes(input.ExpressionAttributeValues),
		Key:                                 deleteKey,
		ReturnValues:                        toStringPtr(string(input.ReturnValues)),
		ReturnValuesOnConditionCheckFailure: toStringPtr(string(input.ReturnValuesOnConditionCheckFailure)),
	})
	if err != nil {
		return nil, mapKnownError(err)
	}

	consumed := toWireConsumed(capacity.ForItemWrite(
		mode, table, aws.ToString(input.TableName), deleteKey, stored, nil,
	))

	if item == nil {
		return &DeleteItemOutput{ConsumedCapacity: consumed}, nil
	}

	return &DeleteItemOutput{Attributes: mapTypesMapToAttributeValue(item), ConsumedCapacity: consumed}, nil
}

// validateUpdateItemLimits runs the checks of an UpdateItem that DynamoDB makes after the table is
// known: ReturnValues, the legacy parameters (#156), the Key, the placeholder keys (#140), then the
// limits of the values, the names and the SET and ADD operands (#343, #344).
func validateUpdateItemLimits(table *core.Table, input *UpdateItemInput, updateInput *types.UpdateItemInput) error {
	if err := core.ValidateUpdateItemReturnValues(toStringPtr(string(input.ReturnValues))); err != nil {
		return mapKnownError(err)
	}

	// DynamoDB reports the legacy parameters right after ReturnValues (#156).
	if err := core.ValidateLegacyParameters(updateInput.Legacy); err != nil {
		return mapKnownError(err)
	}

	if err := table.ValidatePrimaryKeyMap(updateInput.Key); err != nil {
		return mapKnownError(err)
	}

	// DynamoDB Local checks the placeholder keys before the numbers, the sizes and the update
	// expression (#140).
	if err := validateExpressionKeys(core.EmptyWriteExpressions(input.UpdateExpression, input.ConditionExpression), input.ExpressionAttributeNames, keysFromAttributeValueMap(input.ExpressionAttributeValues), aws.ToString(input.UpdateExpression), aws.ToString(input.ConditionExpression)); err != nil {
		return err
	}

	return mapKnownError(table.ValidateUpdateLimits(updateInput))
}

// UpdateItem modifies attributes of an item using an update expression.
func (c *Client) UpdateItem(ctx context.Context, input *UpdateItemInput) (*UpdateItemOutput, error) {
	c.mu.Lock()
	defer c.mu.Unlock()

	input = withTableARN(input, func(in *UpdateItemInput) **string { return &in.TableName })

	mode, modeErr := capacity.ParseMode(string(input.ReturnConsumedCapacity))
	if modeErr != nil {
		return nil, mapKnownError(modeErr)
	}

	if ferr := c.failureErrFor(aws.ToString(input.TableName), ""); ferr != nil {
		return nil, ferr
	}

	if err := checkTableName(input.TableName); err != nil {
		return nil, err
	}

	if err := validateEmptyMaps(input.ExpressionAttributeNames, input.ExpressionAttributeValues, input.UpdateExpression, input.ConditionExpression); err != nil {
		return nil, err
	}

	// DynamoDB reports ReturnValues, then the Key, then the limits of the values, the names and the
	// SET and ADD operands, ahead of the rest of the request (#343, #344). An unknown table is
	// reported where it always was, after the expressions.
	updateKeyMap := mapAttributeValueMapToTypes(input.Key)
	updateValues := mapAttributeValueMapToTypes(input.ExpressionAttributeValues)

	updateInput := &types.UpdateItemInput{
		TableName: input.TableName,
		Legacy: types.LegacyParameters{
			Expected:            len(input.Expected) > 0,
			ConditionalOperator: input.ConditionalOperator != "",
			AttributeUpdates:    len(input.AttributeUpdates) > 0,
		},
		ConditionExpression:                 input.ConditionExpression,
		ConditionalOperator:                 toStringPtr(string(input.ConditionalOperator)),
		ExpressionAttributeNames:            input.ExpressionAttributeNames,
		ExpressionAttributeValues:           updateValues,
		Key:                                 updateKeyMap,
		UpdateExpression:                    aws.ToString(input.UpdateExpression),
		EmptyExpressions:                    types.EmptyOf(input.UpdateExpression, types.UpdateExpr),
		ReturnValues:                        toStringPtr(string(input.ReturnValues)),
		ReturnValuesOnConditionCheckFailure: toStringPtr(string(input.ReturnValuesOnConditionCheckFailure)),
	}

	if table, tableErr := c.getTable(aws.ToString(input.TableName)); tableErr == nil {
		if err := validateUpdateItemLimits(table, input, updateInput); err != nil {
			return nil, err
		}
	} else if core.ValidateLegacyParameters(updateInput.Legacy) != nil {
		// With a legacy parameter, DynamoDB looks the table up before the placeholders and RVOCCF
		// (#156), as checkLegacyWrite does for PutItem and DeleteItem.
		return nil, tableErr
	}

	if err := core.ValidateReturnValuesOnConditionCheckFailure(toStringPtr(string(input.ReturnValuesOnConditionCheckFailure))); err != nil {
		return nil, mapKnownError(err)
	}

	if err := validateExpressionAttributes(
		core.EmptyWriteExpressions(input.UpdateExpression, input.ConditionExpression),
		input.ExpressionAttributeNames,
		keysFromAttributeValueMap(input.ExpressionAttributeValues),
		aws.ToString(input.UpdateExpression),
		aws.ToString(input.ConditionExpression),
	); err != nil {
		return nil, err
	}

	table, err := c.getTable(aws.ToString(input.TableName))
	if err != nil {
		return nil, err
	}

	var before map[string]*types.Item
	if mode != capacity.ModeNone {
		before = table.StoredItem(updateKeyMap)
	}

	item, err := table.Update(updateInput)
	if err != nil {
		return nil, mapKnownError(err)
	}

	var after map[string]*types.Item
	if mode != capacity.ModeNone {
		after = table.StoredItem(updateKeyMap)
	}

	return &UpdateItemOutput{
		Attributes: mapTypesMapToAttributeValue(item),
		ConsumedCapacity: toWireConsumed(capacity.ForItemWrite(
			mode, table, aws.ToString(input.TableName), updateKeyMap, before, after,
		)),
	}, nil
}

// GetItem returns a single item by key.
func (c *Client) GetItem(ctx context.Context, input *GetItemInput) (*GetItemOutput, error) {
	c.mu.Lock()
	defer c.mu.Unlock()

	input = withTableARN(input, func(in *GetItemInput) **string { return &in.TableName })

	return c.getItemLocked(ctx, input)
}

// getItemLocked is GetItem for callers that hold c.mu.
func (c *Client) getItemLocked(ctx context.Context, input *GetItemInput) (*GetItemOutput, error) {
	out, _, err := c.getItemStoredLocked(ctx, input)

	return out, err
}

// getItemStoredLocked is getItemLocked that also returns the item a read is billed by: the stored
// item, whatever the projection, or the key when nothing is stored.
func (c *Client) getItemStoredLocked(_ context.Context, input *GetItemInput) (*GetItemOutput, map[string]*types.Item, error) {
	mode, modeErr := capacity.ParseMode(string(input.ReturnConsumedCapacity))
	if modeErr != nil {
		return nil, nil, mapKnownError(modeErr)
	}

	if ferr := c.failureErrFor(aws.ToString(input.TableName), ""); ferr != nil {
		return nil, nil, ferr
	}

	if err := checkTableName(input.TableName); err != nil {
		return nil, nil, err
	}

	if err := validateEmptyMaps(input.ExpressionAttributeNames, nil, input.ProjectionExpression); err != nil {
		return nil, nil, err
	}

	// DynamoDB reports the legacy parameters after the format of the table name and before the
	// table is looked up (#156).
	if err := core.ValidateLegacyParameters(types.LegacyParameters{AttributesToGet: len(input.AttributesToGet) > 0}); err != nil {
		return nil, nil, mapKnownError(err)
	}

	if err := validateProjectionAttributes(types.EmptyOf(input.ProjectionExpression, types.ProjectionExpr),
		input.ExpressionAttributeNames, aws.ToString(input.ProjectionExpression)); err != nil {
		return nil, nil, err
	}

	table, err := c.getTable(aws.ToString(input.TableName))
	if err != nil {
		return nil, nil, err
	}

	keyMap := mapAttributeValueMapToTypes(input.Key)

	read, err := table.GetItem(keyMap, input.ProjectionExpression, input.ExpressionAttributeNames)
	if err != nil {
		return nil, nil, mapKnownError(err)
	}

	item := mapTypesMapToAttributeValue(read.Projected)

	out := &GetItemOutput{Item: item}

	sizeSource := read.Stored
	if len(sizeSource) == 0 {
		sizeSource = keyMap
	}

	if mode != capacity.ModeNone {
		out.ConsumedCapacity = toWireConsumed(capacity.ForRead(
			mode,
			aws.ToString(input.TableName), "", "",
			capacity.Size(sizeSource), aws.ToBool(input.ConsistentRead),
		))
	}

	return out, sizeSource, nil
}

// Query searches items by key condition and optional filter.
func (c *Client) Query(ctx context.Context, input *QueryInput) (*QueryOutput, error) {
	c.mu.Lock()
	defer c.mu.Unlock()

	input = withTableARN(input, func(in *QueryInput) **string { return &in.TableName })

	mode, modeErr := capacity.ParseMode(string(input.ReturnConsumedCapacity))
	if modeErr != nil {
		return nil, mapKnownError(modeErr)
	}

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
	c.mu.Lock()
	defer c.mu.Unlock()

	input = withTableARN(input, func(in *ScanInput) **string { return &in.TableName })

	mode, modeErr := capacity.ParseMode(string(input.ReturnConsumedCapacity))
	if modeErr != nil {
		return nil, mapKnownError(modeErr)
	}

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

// DynamoDB returns this message when a WriteRequest has both Put and Delete, or neither.
var errBatchWriteRequestShape = &smithy.GenericAPIError{
	Code:    "ValidationException",
	Message: "Supplied AttributeValue has more than one datatypes set, must contain exactly one of the supported datatypes",
}

func validateWriteRequest(req WriteRequest) error {
	hasPut := req.PutRequest != nil

	hasDel := req.DeleteRequest != nil
	if hasPut == hasDel {
		return errBatchWriteRequestShape
	}

	return nil
}

func validateBatchWriteItemInput(input *BatchWriteItemInput) error {
	if input == nil {
		return nil
	}

	if err := validateBatchWriteLists(input.RequestItems); err != nil {
		return err
	}

	count := 0

	for _, reqs := range input.RequestItems {
		for _, req := range reqs {
			if err := validateWriteRequest(req); err != nil {
				return err
			}

			count++
		}
	}

	if count > batchWriteItemRequestsLimit {
		return &smithy.GenericAPIError{
			Code:    "ValidationException",
			Message: "Too many items requested for the BatchWriteItem call",
		}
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
	c.mu.Lock()
	defer c.mu.Unlock()

	if err := validateBatchWriteItemInput(input); err != nil {
		return nil, err
	}

	input = withBatchWriteTableARNs(input)

	mode, modeErr := capacity.ParseMode(string(input.ReturnConsumedCapacity))
	if modeErr != nil {
		return nil, mapKnownError(modeErr)
	}

	emulation := c.batchEmulationLocked(tableNames(input.RequestItems)...)
	if emulation.failErr != nil {
		return nil, emulation.failErr
	}

	if err := c.validateBatchWriteRequests(input.RequestItems); err != nil {
		return nil, err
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
// Callers must hold c.mu.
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
		table, ok := c.tables[name]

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
// Callers must hold c.mu.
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

func tableNames[V any](requestItems map[string]V) []string {
	return slices.Sorted(maps.Keys(requestItems))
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
	if len(batchTableNames(requestItems)) < len(requestItems) {
		merged := make(map[string][]map[string]*types.Item, len(requestItems))

		for _, ref := range tableNames(requests) {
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
	c.mu.Lock()
	defer c.mu.Unlock()

	// An entry is a reference to a table, its name or its ARN, with the keys and the options of its
	// own. One table named twice is read entry by entry and answered once, by its name (#348).
	refs := tableNames(input.RequestItems)
	names := batchTableNames(input.RequestItems)

	// DynamoDB reports the legacy parameters of an entry before anything else about the batch,
	// ReturnConsumedCapacity included, and an emulated failure comes after the validation of the
	// input (D13, #156).
	for _, ref := range refs {
		if err := core.ValidateLegacyParameters(types.LegacyParameters{AttributesToGet: len(input.RequestItems[ref].AttributesToGet) > 0}); err != nil {
			return nil, mapKnownError(err)
		}
	}

	mode, modeErr := capacity.ParseMode(string(input.ReturnConsumedCapacity))
	if modeErr != nil {
		return nil, mapKnownError(modeErr)
	}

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

	for _, ref := range refs {
		tableName := core.TableNameOf(ref)
		reqs := input.RequestItems[ref]

		tableResponses, unprocessedKeys, units, err := c.batchGetItemForTable(ctx, tableName, reqs, keys[ref], read[tableName], emulation, mode)
		if err != nil {
			return nil, err
		}

		read[tableName] += len(reqs.Keys)
		responses[tableName] = append(responses[tableName], tableResponses...)
		unitsByTable[tableName] += units

		if len(unprocessedKeys) > 0 {
			unprocessed[tableName] = withUnprocessedKeys(unprocessed, tableName, reqs, unprocessedKeys)
		}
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

// batchTableNames lists the table of each entry of a batch, by name, once each.
func batchTableNames[V any](requestItems map[string]V) []string {
	names := make([]string, 0, len(requestItems))
	for ref := range requestItems {
		names = append(names, core.TableNameOf(ref))
	}

	slices.Sort(names)

	return slices.Compact(names)
}

// batchGetItemForTable reads one entry of a BatchGetItem. Callers must hold c.mu.
func (c *Client) batchGetItemForTable(ctx context.Context, tableName string, reqs KeysAndAttributes, keys []map[string]*types.Item, first int, emulation batchEmulation, mode capacity.Mode) ([]map[string]*AttributeValue, []map[string]*AttributeValue, float64, error) {
	read, err := c.batchGetTable(tableName, reqs, keys)
	if err != nil {
		return nil, nil, 0, err
	}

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

	return responses, unprocessedKeys, units, nil
}

// batchGetTable reads every key of one table of a BatchGetItem, checking all the keys, then the
// projection once. Keys the unprocessed emulation skips are checked too. keys are the mapped
// reqs.Keys. Callers must hold c.mu.
func (c *Client) batchGetTable(tableName string, reqs KeysAndAttributes, keys []map[string]*types.Item) ([]core.ReadItem, error) {
	if err := validateEmptyMaps(reqs.ExpressionAttributeNames, nil, reqs.ProjectionExpression); err != nil {
		return nil, err
	}

	if err := validateProjectionAttributes(types.EmptyOf(reqs.ProjectionExpression, types.ProjectionExpr),
		reqs.ExpressionAttributeNames, aws.ToString(reqs.ProjectionExpression)); err != nil {
		return nil, err
	}

	table, err := c.getTable(tableName)
	if err != nil {
		return nil, err
	}

	read, err := table.BatchGetItem(keys, reqs.ProjectionExpression, reqs.ExpressionAttributeNames)
	if err != nil {
		return nil, mapKnownError(err)
	}

	return read, nil
}

// transactWriteItemTarget returns the table, the key (the whole item for a Put) and the billing
// kind of a transaction item. ok is false when the item holds no operation.
func transactWriteItemTarget(item TransactWriteItem) (table string, key map[string]*AttributeValue, kind capacity.WriteKind, ok bool) {
	switch {
	case item.Put != nil:
		return aws.ToString(item.Put.TableName), item.Put.Item, capacity.WritePut, true
	case item.Update != nil:
		return aws.ToString(item.Update.TableName), item.Update.Key, capacity.WriteUpdate, true
	case item.Delete != nil:
		return aws.ToString(item.Delete.TableName), item.Delete.Key, capacity.WriteDelete, true
	case item.ConditionCheck != nil:
		return aws.ToString(item.ConditionCheck.TableName), item.ConditionCheck.Key, capacity.WriteCheck, true
	}

	return "", nil, capacity.WritePut, false
}

// transactWriteOperationTables lists the table of every operation an item sets, not only the
// first: an item with several is invalid, but a failure armed for the table of any of them
// still comes first (D13).
func transactWriteOperationTables(item TransactWriteItem) []string {
	var names []string

	if item.Put != nil {
		names = append(names, aws.ToString(item.Put.TableName))
	}

	if item.Update != nil {
		names = append(names, aws.ToString(item.Update.TableName))
	}

	if item.Delete != nil {
		names = append(names, aws.ToString(item.Delete.TableName))
	}

	if item.ConditionCheck != nil {
		names = append(names, aws.ToString(item.ConditionCheck.TableName))
	}

	return names
}

// transactWriteTableNames lists the table of every operation of every item of a transaction,
// skipping the ones without a name.
func transactWriteTableNames(items []TransactWriteItem) []string {
	names := make([]string, 0, len(items))

	for _, item := range items {
		for _, name := range transactWriteOperationTables(item) {
			if name != "" {
				names = append(names, name)
			}
		}
	}

	return names
}

// prepareTransact checks the tables of the items of a transaction and starts recording their
// writes for rollback (core.Undo); the caller releases it. The second
// operation on one item is found while the items are applied (core.ApplyTransactWrite). Callers
// must hold c.mu.
func (c *Client) prepareTransact(items []TransactWriteItem) (*core.Undo, error) {
	undo := core.NewUndo()
	checked := map[string]struct{}{}

	for _, item := range items {
		tableName, _, _, ok := transactWriteItemTarget(item)

		// an item with no operation was rejected before; a name that is empty is not a valid one
		if !ok {
			continue
		}

		if _, done := checked[tableName]; !done {
			checked[tableName] = struct{}{}

			// where DynamoDB Local looks the table up, a name it does not accept fails first
			if err := checkTableName(&tableName); err != nil {
				undo.Release()

				return nil, err
			}

			table, err := c.getTable(tableName)
			if err != nil {
				undo.Release()

				return nil, mapKnownError(err)
			}

			undo.Watch(table)
		}
	}

	return undo, nil
}

// TransactWriteItems executes a set of Put, Update, Delete, and ConditionCheck operations atomically.
// If any operation fails the entire transaction is rolled back with an undo log of the items it wrote (core.Undo).
func (c *Client) TransactWriteItems(ctx context.Context, input *TransactWriteItemsInput) (*TransactWriteItemsOutput, error) {
	c.mu.Lock()
	defer c.mu.Unlock()

	// The ClientRequestToken is bound to the references as written, as in DynamoDB Local: the
	// name and the ARN of one table are other parameters (#345). Everything else goes by the name.
	written := input
	input = withTransactWriteTableARNs(input)

	// The order is the batches' (D13): the item count, the ClientRequestToken length
	// (#319), ReturnConsumedCapacity, the emulated failure, then each item. The first pass checks the
	// numbers and that the item sets exactly one operation together, in request order, as DynamoDB
	// Local does (#291), and it comes before the ClientRequestToken lookup (#345). A
	// ReturnValuesOnConditionCheckFailure outside ALL_OLD and NONE is an item-level check, as in
	// the single-item operations.
	if err := core.ValidateTransactWriteCount(len(input.TransactItems), input.TransactItems == nil); err != nil {
		return nil, mapKnownError(err)
	}

	if err := core.ValidateClientRequestToken(input.ClientRequestToken); err != nil {
		return nil, mapKnownError(err)
	}

	mode, modeErr := capacity.ParseMode(string(input.ReturnConsumedCapacity))
	if modeErr != nil {
		return nil, mapKnownError(modeErr)
	}

	if emulation := c.batchEmulationLocked(transactWriteTableNames(input.TransactItems)...); emulation.failErr != nil {
		return nil, emulation.failErr
	}

	// DynamoDB Local reports an invalid number or a wrong operation count anywhere in the request,
	// item by item, before the ClientRequestToken is looked up and before any other problem (#345).
	if err := core.ValidateWriteValues(transactWriteValues(input.TransactItems)); err != nil {
		return nil, mapKnownError(err)
	}

	fingerprint, replay, tokenErr := c.checkClientRequestToken(written, input, mode)
	if tokenErr != nil || replay != nil {
		return replay, tokenErr
	}

	if err := validateTransactReturnValuesOnConditionCheckFailure(input.TransactItems); err != nil {
		return nil, err
	}

	undo, err := c.prepareTransact(input.TransactItems)
	if err != nil {
		return nil, err
	}
	defer undo.Release()

	// Sizes are measured before the writes: a delete bills the item it removes and an update
	// the larger of the item before and after.
	targets := c.snapshotWriteTargets(mode, input.TransactItems)

	run := &transactRun{c: c, items: input.TransactItems, undo: undo}

	// A transaction that does not apply is rolled back, whatever stopped it.
	cancel, execErr := core.ApplyTransactWrite(len(input.TransactItems), run)
	if execErr == nil && cancel.Failed() {
		execErr = newServerTransactionCanceledError(&cancel)
	}

	if execErr != nil {
		run.Rewind()

		return nil, execErr
	}

	c.tokens.Remember(input.ClientRequestToken, fingerprint)

	return &TransactWriteItemsOutput{
		ConsumedCapacity: wireConsumedList(c.transactWriteConsumed(mode, targets)),
	}, nil
}

// snapshotWriteTargets measures the items a transaction is about to write, when the caller asked
// for consumed capacity.
func (c *Client) snapshotWriteTargets(mode capacity.Mode, items []TransactWriteItem) []capacity.WriteTarget {
	if mode == capacity.ModeNone {
		return nil
	}

	targets := transactWriteTargets(items)

	for i := range targets {
		targets[i].Snapshot(c.tableOrNil)
	}

	return targets
}

// transactWriteConsumed bills the writes of a transaction that has been applied.
func (c *Client) transactWriteConsumed(mode capacity.Mode, targets []capacity.WriteTarget) []*capacity.Consumed {
	acc := capacity.NewWriteAccumulator()

	for i := range targets {
		size, indexes := targets[i].Bill(c.tableOrNil)
		acc.AddTransact(targets[i].Table, size, indexes)
	}

	return acc.Consumed(mode)
}

// checkClientRequestToken is the idempotency step of TransactWriteItems (#345). A token that was
// used by an earlier call that applied its writes replays that call (the output returned) or, with
// other parameters, is rejected, before any item is looked at, as in DynamoDB Local. It also
// returns the fingerprint the call must remember once it succeeds. A call that fails is not
// remembered, so the retry of an emulated failure applies. The token is bound to written, the
// request with the table references it names; input is the same with the tables named by their
// names, which the capacity of a replay is reported by.
func (c *Client) checkClientRequestToken(written, input *TransactWriteItemsInput, mode capacity.Mode) (core.Fingerprint, *TransactWriteItemsOutput, error) {
	if input.ClientRequestToken == nil {
		return core.Fingerprint{}, nil, nil
	}

	fingerprint := core.FingerprintTransactWriteItems(transactWriteOps(written.TransactItems))

	replay, err := c.tokens.Check(input.ClientRequestToken, fingerprint)
	if err != nil {
		return fingerprint, nil, mapKnownError(err)
	}

	if replay {
		return fingerprint, &TransactWriteItemsOutput{
			ConsumedCapacity: c.transactReplayConsumed(mode, input.TransactItems),
		}, nil
	}

	return fingerprint, nil, nil
}

// transactReplayConsumed is the consumed capacity of a TransactWriteItems that repeats an earlier
// call with the same ClientRequestToken: the API reference says a repeat reports read capacity.
// Each target costs two reads of the item stored now (D12).
func (c *Client) transactReplayConsumed(mode capacity.Mode, items []TransactWriteItem) []ConsumedCapacity {
	if mode == capacity.ModeNone {
		return nil
	}

	unitsByTable := map[string]float64{}

	for _, target := range transactWriteTargets(items) {
		unitsByTable[target.Table] += target.TransactReadUnits(c.tableOrNil)
	}

	return wireConsumedSlice(mode, unitsByTable)
}

// transactWriteOps maps the operations of a transaction to what the ClientRequestToken is bound
// to, one list of operations per item: an empty item and an item that sets several operations
// keep their boundaries.
func transactWriteOps(items []TransactWriteItem) [][]core.TransactWriteOp {
	groups := make([][]core.TransactWriteOp, 0, len(items))

	for _, item := range items {
		var ops []core.TransactWriteOp

		if item.Put != nil {
			ops = append(ops, core.TransactWriteOp{
				Kind: core.TransactItemPut, Table: aws.ToString(item.Put.TableName),
				Item:                                mapAttributeValueMapToTypes(item.Put.Item),
				ConditionExpression:                 item.Put.ConditionExpression,
				Names:                               item.Put.ExpressionAttributeNames,
				Values:                              mapAttributeValueMapToTypes(item.Put.ExpressionAttributeValues),
				ReturnValuesOnConditionCheckFailure: string(item.Put.ReturnValuesOnConditionCheckFailure),
			})
		}

		if item.Update != nil {
			ops = append(ops, core.TransactWriteOp{
				Kind: core.TransactItemUpdate, Table: aws.ToString(item.Update.TableName),
				Item:                                mapAttributeValueMapToTypes(item.Update.Key),
				UpdateExpression:                    item.Update.UpdateExpression,
				ConditionExpression:                 item.Update.ConditionExpression,
				Names:                               item.Update.ExpressionAttributeNames,
				Values:                              mapAttributeValueMapToTypes(item.Update.ExpressionAttributeValues),
				ReturnValuesOnConditionCheckFailure: string(item.Update.ReturnValuesOnConditionCheckFailure),
			})
		}

		if item.Delete != nil {
			ops = append(ops, core.TransactWriteOp{
				Kind: core.TransactItemDelete, Table: aws.ToString(item.Delete.TableName),
				Item:                                mapAttributeValueMapToTypes(item.Delete.Key),
				ConditionExpression:                 item.Delete.ConditionExpression,
				Names:                               item.Delete.ExpressionAttributeNames,
				Values:                              mapAttributeValueMapToTypes(item.Delete.ExpressionAttributeValues),
				ReturnValuesOnConditionCheckFailure: string(item.Delete.ReturnValuesOnConditionCheckFailure),
			})
		}

		if item.ConditionCheck != nil {
			ops = append(ops, core.TransactWriteOp{
				Kind: core.TransactItemConditionCheck, Table: aws.ToString(item.ConditionCheck.TableName),
				Item:                                mapAttributeValueMapToTypes(item.ConditionCheck.Key),
				ConditionExpression:                 item.ConditionCheck.ConditionExpression,
				Names:                               item.ConditionCheck.ExpressionAttributeNames,
				Values:                              mapAttributeValueMapToTypes(item.ConditionCheck.ExpressionAttributeValues),
				ReturnValuesOnConditionCheckFailure: string(item.ConditionCheck.ReturnValuesOnConditionCheckFailure),
			})
		}

		groups = append(groups, ops)
	}

	return groups
}

// transactWriteValues lists the attribute values of every operation of a transaction, in order.
func transactWriteValues(items []TransactWriteItem) []core.WriteValues {
	ops := make([]core.WriteValues, 0, len(items))

	for _, item := range items {
		op := core.WriteValues{Operations: transactOperationCount(item)}

		// An item that sets several operations (or none) is invalid whatever they hold: no values
		// are mapped for it.
		if op.Operations != 1 {
			ops = append(ops, op)

			continue
		}

		switch {
		case item.Put != nil:
			op.Expression, op.Item = mapAttributeValueMapToTypes(item.Put.ExpressionAttributeValues), mapAttributeValueMapToTypes(item.Put.Item)
			op.Names, op.Sized = item.Put.ExpressionAttributeNames, core.LabeledWriteExpressions(nil, item.Put.ConditionExpression)
			op.Put = true
		case item.Update != nil:
			op.Expression, op.Item = mapAttributeValueMapToTypes(item.Update.ExpressionAttributeValues), mapAttributeValueMapToTypes(item.Update.Key)
			op.Names, op.Sized = item.Update.ExpressionAttributeNames, core.LabeledWriteExpressions(item.Update.UpdateExpression, item.Update.ConditionExpression)
			op.Expressions = []string{aws.ToString(item.Update.UpdateExpression), aws.ToString(item.Update.ConditionExpression)}
			op.Update, op.UpdateExpression = true, aws.ToString(item.Update.UpdateExpression)
		case item.Delete != nil:
			op.Expression, op.Item = mapAttributeValueMapToTypes(item.Delete.ExpressionAttributeValues), mapAttributeValueMapToTypes(item.Delete.Key)
			op.Names, op.Sized = item.Delete.ExpressionAttributeNames, core.LabeledWriteExpressions(nil, item.Delete.ConditionExpression)
		case item.ConditionCheck != nil:
			op.Expression, op.Item = mapAttributeValueMapToTypes(item.ConditionCheck.ExpressionAttributeValues), mapAttributeValueMapToTypes(item.ConditionCheck.Key)
			op.Names, op.Sized = item.ConditionCheck.ExpressionAttributeNames, core.LabeledWriteExpressions(nil, item.ConditionCheck.ConditionExpression)
		}

		ops = append(ops, op)
	}

	return ops
}

// transactOperationCount is how many of Put, Update, Delete and ConditionCheck the item sets.
func transactOperationCount(item TransactWriteItem) int {
	count := 0

	for _, set := range []bool{item.Put != nil, item.Update != nil, item.Delete != nil, item.ConditionCheck != nil} {
		if set {
			count++
		}
	}

	return count
}

// validateTransactReturnValuesOnConditionCheckFailure rejects the whole transaction, before any
// write, when an item has a ReturnValuesOnConditionCheckFailure outside ALL_OLD and NONE.
// DynamoDB Local accepts the value; minidyn follows the API reference (see e2e/README.md).
func validateTransactReturnValuesOnConditionCheckFailure(items []TransactWriteItem) error {
	for i, item := range items {
		var shape string

		var rv ddbtypes.ReturnValuesOnConditionCheckFailure

		switch {
		case item.Put != nil:
			shape, rv = "put", item.Put.ReturnValuesOnConditionCheckFailure
		case item.Update != nil:
			shape, rv = "update", item.Update.ReturnValuesOnConditionCheckFailure
		case item.Delete != nil:
			shape, rv = "delete", item.Delete.ReturnValuesOnConditionCheckFailure
		case item.ConditionCheck != nil:
			shape, rv = "conditionCheck", item.ConditionCheck.ReturnValuesOnConditionCheckFailure
		default:
			continue
		}

		if err := core.ValidateTransactItemReturnValuesOnConditionCheckFailure(i, shape, toStringPtr(string(rv))); err != nil {
			return mapKnownError(err)
		}
	}

	return nil
}

// transactWriteTargets describes every write of the transaction for billing. A ConditionCheck is
// billed by its key.
func transactWriteTargets(items []TransactWriteItem) []capacity.WriteTarget {
	targets := make([]capacity.WriteTarget, 0, len(items))

	for _, item := range items {
		table, key, kind, ok := transactWriteItemTarget(item)
		if !ok {
			continue
		}

		targets = append(targets, capacity.WriteTarget{Table: table, Kind: kind, Key: mapAttributeValueMapToTypes(key)})
	}

	return targets
}

// validateTransactGetItemsShape checks the number of items (#319).
func validateTransactGetItemsShape(input *TransactGetItemsInput) error {
	if input == nil {
		return nil
	}

	return mapKnownError(core.ValidateTransactGetCount(len(input.TransactItems)))
}

// transactGetTableNames lists the table of every item of a transaction that has a Get. The
// shape is valid.
func transactGetTableNames(input *TransactGetItemsInput) []string {
	names := make([]string, 0, len(input.TransactItems))

	for _, item := range input.TransactItems {
		if item.Get != nil {
			names = append(names, aws.ToString(item.Get.TableName))
		}
	}

	return names
}

// checkTransactGetExpressions checks the expression of one TransactGetItems item like a GetItem,
// ahead of its key, and returns the checked projection: an empty names map (#336), the placeholder
// keys, the entries of ExpressionAttributeNames (#344), their 2 MiB and the size of the projection
// (#140), its syntax (a projection sent as "" included) and undeclared names, then a name no expression uses,
// which comes before the key of the item, as in DynamoDB Local (#181).
func checkTransactGetExpressions(get *Get) (*core.CheckedProjection, error) {
	if presentErr := validateEmptyMaps(get.ExpressionAttributeNames, nil, get.ProjectionExpression); presentErr != nil {
		return nil, presentErr
	}

	projection := aws.ToString(get.ProjectionExpression)
	empty := types.EmptyOf(get.ProjectionExpression, types.ProjectionExpr)

	if err := validateExpressionKeys(empty, get.ExpressionAttributeNames, nil, projection); err != nil {
		return nil, mapKnownError(err)
	}

	checked, err := core.ValidateReadExpressions(get.ProjectionExpression, get.ExpressionAttributeNames)
	if err != nil {
		return nil, mapKnownError(err)
	}

	if uErr := validateProjectionAttributes(empty, get.ExpressionAttributeNames, projection); uErr != nil {
		return nil, uErr
	}

	return checked, nil
}

// validateTransactGetItems walks the items in request order, as DynamoDB Local does, and
// returns two errors: entryErr for an entry without a Get, which answers before
// ReturnConsumedCapacity and the emulated failure (#319), and itemErr for the first other
// problem (a missing table, an empty table name included, an invalid key, a key of the wrong
// type, which cancels the transaction (#367), a duplicate), which answers after them (D13). The
// walk stops at the first error of either kind, so an item that comes after an itemErr is never
// examined. It also returns the checked projection of each item, for the reads. The caller must
// hold c.mu.
func validateTransactGetItems(c *Client, input *TransactGetItemsInput) (projections []*core.CheckedProjection, entryErr, itemErr error) {
	seenKeys := make(map[string]struct{}, len(input.TransactItems))
	projections = make([]*core.CheckedProjection, 0, len(input.TransactItems))

	for i, item := range input.TransactItems {
		get := item.Get
		if get == nil {
			return nil, mapKnownError(core.TransactGetNoGetError(i)), nil
		}

		tableName := aws.ToString(get.TableName)

		table, err := c.getTable(tableName)
		if err != nil {
			return nil, nil, mapKnownError(err)
		}

		checked, err := checkTransactGetExpressions(get)
		if err != nil {
			return nil, nil, err
		}

		key, err := table.CheckedKeyOf(mapAttributeValueMapToTypes(get.Key))
		if err != nil {
			// A key of the wrong type cancels the transaction. The table is looked up to know it,
			// so it answers after ReturnConsumedCapacity and the emulated failure (#367, D13).
			if message, ok := core.TransactGetKeyCancellation(err); ok {
				return nil, nil, &ddbtypes.TransactionCanceledException{Message: aws.String(message)}
			}

			return nil, nil, mapKnownError(err)
		}

		id := tableName + "|" + key

		if _, exists := seenKeys[id]; exists {
			return nil, nil, &smithy.GenericAPIError{
				Code:    "ValidationException",
				Message: "Transaction request cannot include multiple operations on one item",
			}
		}

		seenKeys[id] = struct{}{}

		projections = append(projections, checked)
	}

	return projections, nil, nil
}

// TransactGetItems atomically retrieves multiple items from one or more tables.
func (c *Client) TransactGetItems(ctx context.Context, input *TransactGetItemsInput) (*TransactGetItemsOutput, error) {
	c.mu.Lock()
	defer c.mu.Unlock()

	// a nil input is an empty request, as in the client of the SDK
	if input == nil {
		input = &TransactGetItemsInput{}
	}

	input = withTransactGetTableARNs(input)

	// The order is the batches' (D13): input shape, ReturnConsumedCapacity, the emulated
	// failure, then each item, except that an entry without a Get answers before
	// ReturnConsumedCapacity, as in DynamoDB Local (#319).
	if err := validateTransactGetItemsShape(input); err != nil {
		return nil, err
	}

	projections, entryErr, itemErr := validateTransactGetItems(c, input)
	if entryErr != nil {
		return nil, entryErr
	}

	mode, modeErr := capacity.ParseMode(string(input.ReturnConsumedCapacity))
	if modeErr != nil {
		return nil, mapKnownError(modeErr)
	}

	if emulation := c.batchEmulationLocked(transactGetTableNames(input)...); emulation.failErr != nil {
		return nil, emulation.failErr
	}

	if itemErr != nil {
		return nil, itemErr
	}

	responses := make([]ItemResponse, 0, len(input.TransactItems))
	unitsByTable := map[string]float64{}

	// The items were checked, projections included, by validateTransactGetItems: they are read
	// with what it parsed.
	for i, item := range input.TransactItems {
		get := item.Get
		keyMap := mapAttributeValueMapToTypes(get.Key)

		read, err := c.tables[aws.ToString(get.TableName)].ReadChecked(keyMap, projections[i])
		if err != nil {
			return nil, mapKnownError(err)
		}

		stored := read.Stored
		if len(stored) == 0 {
			stored = keyMap
		}

		responses = append(responses, ItemResponse{Item: mapTypesMapToAttributeValue(read.Projected)})

		// A read is billed by the stored item, whatever the projection (#282).
		if mode != capacity.ModeNone {
			unitsByTable[aws.ToString(get.TableName)] += capacity.TransactReadUnits(capacity.Size(stored))
		}
	}

	return &TransactGetItemsOutput{
		Responses:        responses,
		ConsumedCapacity: wireConsumedSlice(mode, unitsByTable),
	}, nil
}

// runTransactItem and the runTransact* helpers below apply one transaction item. Callers must
// hold c.mu.
func (c *Client) runTransactItem(item TransactWriteItem) (core.CancellationReason, bool, error) {
	switch {
	case item.Put != nil:
		return c.runTransactPut(item.Put)
	case item.Update != nil:
		return c.runTransactUpdate(item.Update)
	case item.Delete != nil:
		return c.runTransactDelete(item.Delete)
	// ValidateWriteValues guarantees exactly one operation, so this is the ConditionCheck.
	default:
		return c.runTransactConditionCheck(item.ConditionCheck)
	}
}

// transactRun is the TransactWrite of one TransactWriteItems call, whose items are valid in shape
// and whose tables exist. The caller holds c.mu.
type transactRun struct {
	c     *Client
	items []TransactWriteItem
	undo  *core.Undo
}

func (r *transactRun) Target(i int) (string, bool) {
	// The items are valid in shape: each sets one operation.
	name, key, _, _ := transactWriteItemTarget(r.items[i])

	return r.c.tables[name].TransactTarget(mapAttributeValueMapToTypes(key))
}

func (r *transactRun) Rewind() { r.undo.Rewind() }

func (r *transactRun) Apply(i int) (core.CancellationReason, bool, error) {
	return r.c.runTransactItem(r.items[i])
}

func (r *transactRun) Duplicate() error {
	return &smithy.GenericAPIError{
		Code:    "ValidationException",
		Message: "Transaction request cannot include multiple operations on one item",
	}
}

func (c *Client) runTransactPut(put *Put) (core.CancellationReason, bool, error) {
	if vErr := validateExpressionAttributes(types.EmptyOf(put.ConditionExpression, types.ConditionExpr),
		put.ExpressionAttributeNames, keysFromAttributeValueMap(put.ExpressionAttributeValues), aws.ToString(put.ConditionExpression)); vErr != nil {
		return core.CancellationReason{}, false, vErr
	}

	table, tErr := c.getTable(aws.ToString(put.TableName))
	if tErr != nil {
		return core.CancellationReason{}, false, mapKnownError(tErr)
	}

	if _, opErr := table.PutInTransaction(&types.PutItemInput{
		TableName:                           put.TableName,
		ConditionExpression:                 put.ConditionExpression,
		ExpressionAttributeNames:            put.ExpressionAttributeNames,
		ExpressionAttributeValues:           mapAttributeValueMapToTypes(put.ExpressionAttributeValues),
		Item:                                mapAttributeValueMapToTypes(put.Item),
		ReturnValuesOnConditionCheckFailure: toStringPtr(string(put.ReturnValuesOnConditionCheckFailure)),
	}); opErr != nil {
		return serverTransactFailure(core.TransactItemPut, opErr)
	}

	return core.CancellationReason{}, false, nil
}

func (c *Client) runTransactUpdate(update *Update) (core.CancellationReason, bool, error) {
	empty := core.EmptyWriteExpressions(update.UpdateExpression, update.ConditionExpression)

	if vErr := validateExpressionAttributes(empty, update.ExpressionAttributeNames, keysFromAttributeValueMap(update.ExpressionAttributeValues), aws.ToString(update.UpdateExpression), aws.ToString(update.ConditionExpression)); vErr != nil {
		return core.CancellationReason{}, false, vErr
	}

	table, tErr := c.getTable(aws.ToString(update.TableName))
	if tErr != nil {
		return core.CancellationReason{}, false, mapKnownError(tErr)
	}

	_, opErr := table.Update(&types.UpdateItemInput{
		TableName:                           update.TableName,
		ConditionExpression:                 update.ConditionExpression,
		ExpressionAttributeNames:            update.ExpressionAttributeNames,
		ExpressionAttributeValues:           mapAttributeValueMapToTypes(update.ExpressionAttributeValues),
		Key:                                 mapAttributeValueMapToTypes(update.Key),
		UpdateExpression:                    aws.ToString(update.UpdateExpression),
		EmptyExpressions:                    empty & types.UpdateExpr,
		ReturnValuesOnConditionCheckFailure: toStringPtr(string(update.ReturnValuesOnConditionCheckFailure)),
	})
	if opErr != nil {
		return serverTransactFailure(core.TransactItemUpdate, opErr)
	}

	return core.CancellationReason{}, false, nil
}

func (c *Client) runTransactDelete(del *Delete) (core.CancellationReason, bool, error) {
	if vErr := validateExpressionAttributes(types.EmptyOf(del.ConditionExpression, types.ConditionExpr),
		del.ExpressionAttributeNames, keysFromAttributeValueMap(del.ExpressionAttributeValues), aws.ToString(del.ConditionExpression)); vErr != nil {
		return core.CancellationReason{}, false, vErr
	}

	table, tErr := c.getTable(aws.ToString(del.TableName))
	if tErr != nil {
		return core.CancellationReason{}, false, mapKnownError(tErr)
	}

	if _, opErr := table.Delete(&types.DeleteItemInput{
		TableName:                           del.TableName,
		ConditionExpression:                 del.ConditionExpression,
		ExpressionAttributeNames:            toStringPtrMap(del.ExpressionAttributeNames),
		ExpressionAttributeValues:           mapAttributeValueMapToTypes(del.ExpressionAttributeValues),
		Key:                                 mapAttributeValueMapToTypes(del.Key),
		ReturnValuesOnConditionCheckFailure: toStringPtr(string(del.ReturnValuesOnConditionCheckFailure)),
	}); opErr != nil {
		return serverTransactFailure(core.TransactItemDelete, opErr)
	}

	return core.CancellationReason{}, false, nil
}

func (c *Client) runTransactConditionCheck(check *ConditionCheck) (core.CancellationReason, bool, error) {
	if vErr := validateExpressionAttributes(types.EmptyOf(check.ConditionExpression, types.ConditionExpr),
		check.ExpressionAttributeNames, keysFromAttributeValueMap(check.ExpressionAttributeValues), aws.ToString(check.ConditionExpression)); vErr != nil {
		return core.CancellationReason{}, false, vErr
	}

	table, tErr := c.getTable(aws.ToString(check.TableName))
	if tErr != nil {
		return core.CancellationReason{}, false, mapKnownError(tErr)
	}

	read, kErr := table.GetItem(mapAttributeValueMapToTypes(check.Key), nil, nil)
	if kErr != nil {
		return serverTransactFailure(core.TransactItemConditionCheck, kErr)
	}

	stored := read.Stored

	matched, mErr := table.MatchConditionCheck(
		aws.ToString(check.ConditionExpression),
		check.ExpressionAttributeNames,
		mapAttributeValueMapToTypes(check.ExpressionAttributeValues),
		stored,
	)
	if mErr != nil {
		return core.CancellationReason{}, false, mapConditionCheckError(mErr)
	}

	if !matched {
		mode := string(check.ReturnValuesOnConditionCheckFailure)

		checkErr := core.ConditionalCheckFailed(&mode, stored)

		return serverTransactFailure(core.TransactItemConditionCheck, checkErr)
	}

	return core.CancellationReason{}, false, nil
}

// mapConditionCheckError is the error of evaluating a ConditionCheck's condition. One that has a
// type already (a validation error of core) is mapped as the rest of the front end maps them, so its
// text has the code once; an interpreter error has none and is a ValidationException.
func mapConditionCheckError(err error) error {
	if _, ok := errors.AsType[types.Error](err); ok {
		return mapKnownError(err)
	}

	return &smithy.GenericAPIError{Code: "ValidationException", Message: err.Error()}
}

// serverTransactFailure is the answer to a write item that failed with opErr: its cancellation
// reason, or the error of the whole request.
func serverTransactFailure(kind core.TransactItemKind, opErr error) (core.CancellationReason, bool, error) {
	if reason, ok := core.TransactItemReason(kind, opErr); ok {
		return reason, true, nil
	}

	return core.CancellationReason{}, false, mapKnownError(opErr)
}

// newServerTransactionCanceledError is the TransactionCanceledException for the items that failed.
func newServerTransactionCanceledError(cancel *core.TransactCancellation) error {
	reasons := cancel.Reasons()
	out := make([]ddbtypes.CancellationReason, len(reasons))

	for i, r := range reasons {
		out[i] = ddbtypes.CancellationReason{Code: aws.String(r.Code)}

		if r.Message != "" {
			out[i].Message = aws.String(r.Message)
		}

		if r.Item != nil {
			out[i].Item = mapTypesMapToDDBAttributeValue(r.Item)
		}
	}

	return &ddbtypes.TransactionCanceledException{
		Message:             aws.String(cancel.Message()),
		CancellationReasons: out,
	}
}

// Utilities
func mapTypesSliceToAttributeValue(items []map[string]*types.Item) []map[string]*AttributeValue {
	out := make([]map[string]*AttributeValue, len(items))
	for i, it := range items {
		out[i] = mapTypesMapToAttributeValue(it)
	}

	return out
}

func mapKnownError(err error) error {
	if err == nil {
		return nil
	}

	intErr, ok := errors.AsType[types.Error](err)
	if !ok {
		return err
	}

	switch intErr.Code() {
	case "ConditionalCheckFailedException":
		checkErr := &ddbtypes.ConditionalCheckFailedException{
			Message: aws.String(intErr.Message()),
		}

		if conditionalErr, ok := errors.AsType[*types.ConditionalCheckFailedException](err); ok {
			checkErr.Item = mapTypesMapToDDBAttributeValue(conditionalErr.Item)
		}

		return checkErr
	case "ResourceNotFoundException":
		return &ddbtypes.ResourceNotFoundException{Message: aws.String(intErr.Message())}
	case "IdempotentParameterMismatchException":
		return &ddbtypes.IdempotentParameterMismatchException{Message: aws.String(intErr.Message())}
	default:
		return &smithy.GenericAPIError{Code: intErr.Code(), Message: intErr.Message()}
	}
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

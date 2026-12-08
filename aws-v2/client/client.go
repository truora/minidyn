package client

import (
	"context"
	"errors"
	"maps"
	"math"
	"reflect"
	"slices"
	"sync"
	"time"

	"github.com/aws/aws-sdk-go-v2/aws"
	"github.com/aws/aws-sdk-go-v2/service/dynamodb"
	"github.com/aws/aws-sdk-go-v2/service/dynamodb/types"
	"github.com/aws/smithy-go"
	"github.com/truora/minidyn/capacity"
	"github.com/truora/minidyn/core"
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
	tables                map[string]*core.Table
	mu                    sync.Mutex
	itemCollectionMetrics map[string][]types.ItemCollectionMetrics
	langInterpreter       *interpreter.Language
	nativeInterpreter     interpreter.Interpreter
	useNativeInterpreter  bool
	forceFailureErr       error
	tableFailureErrs      map[string]error
	unprocessedMatchers   map[string]func(int, map[string]types.AttributeValue) bool
	indexActivationDelay  time.Duration
	// tokens remembers the ClientRequestToken of every successful TransactWriteItems (#345).
	tokens core.TransactTokens
}

// NewClient initializes dynamodb client with a mock
func NewClient() *Client {
	fake := Client{
		tables:              map[string]*core.Table{},
		mu:                  sync.Mutex{},
		nativeInterpreter:   interpreter.NewNativeInterpreter(),
		langInterpreter:     &interpreter.Language{},
		tableFailureErrs:    map[string]error{},
		unprocessedMatchers: map[string]func(int, map[string]types.AttributeValue) bool{},
	}

	return &fake
}

// ActivateDebug it activates the debug mode
func (fd *Client) ActivateDebug() {
	fd.mu.Lock()
	defer fd.mu.Unlock()

	fd.langInterpreter.Debug = true
}

// ActivateNativeInterpreter it activates the debug mode
func (fd *Client) ActivateNativeInterpreter() {
	fd.mu.Lock()
	defer fd.mu.Unlock()

	fd.useNativeInterpreter = true

	for _, table := range fd.tables {
		table.UseNativeInterpreter = true
	}
}

func (fd *Client) setFailureCondition(condition FailureCondition) {
	fd.mu.Lock()
	defer fd.mu.Unlock()

	fd.forceFailureErr = emulatingErrors[condition]
}

// failureKey builds the lookup key for a table-scoped failure. An empty index
// means the failure applies to the whole table.
func failureKey(table, index string) string {
	return table + "\x00" + index
}

// setTableFailureCondition scopes a failure to a table, or to a specific index of
// that table when index is not empty. FailureConditionNone clears that exact scope.
func (fd *Client) setTableFailureCondition(table, index string, condition FailureCondition) {
	fd.mu.Lock()
	defer fd.mu.Unlock()

	key := failureKey(table, index)

	err := emulatingErrors[condition]
	if err == nil {
		delete(fd.tableFailureErrs, key)

		return
	}

	fd.tableFailureErrs[key] = err
}

// failureErrFor resolves the emulated error for an operation targeting the given
// table and index. A global failure overrides everything; otherwise an
// index-scoped failure (when index is set) wins over a table-wide one. Callers
// must hold fd.mu.
func (fd *Client) failureErrFor(table, index string) error {
	if fd.forceFailureErr != nil {
		return fd.forceFailureErr
	}

	if index != "" {
		if err := fd.tableFailureErrs[failureKey(table, index)]; err != nil {
			return err
		}
	}

	return fd.tableFailureErrs[failureKey(table, "")]
}

// tableOnlyFailureErr returns the table-scoped failure armed for the whole
// table, ignoring the global failure. CreateTable, UpdateTable, DeleteTable and
// DescribeTable use it so that a global failure armed before the tables are
// created does not break the setup (#300). Callers must hold fd.mu.
func (fd *Client) tableOnlyFailureErr(table string) error {
	return fd.tableFailureErrs[failureKey(table, "")]
}

// setUnprocessedMatcher installs a predicate that marks matching sub-requests of a
// batch operation on tableName as unprocessed. A nil match clears the predicate for
// that table.
func (fd *Client) setUnprocessedMatcher(tableName string, match func(int, map[string]types.AttributeValue) bool) {
	fd.mu.Lock()
	defer fd.mu.Unlock()

	if match == nil {
		delete(fd.unprocessedMatchers, tableName)

		return
	}

	fd.unprocessedMatchers[tableName] = match
}

// clearUnprocessedMatchers removes every batch partial-failure predicate.
func (fd *Client) clearUnprocessedMatchers() {
	fd.mu.Lock()
	defer fd.mu.Unlock()

	fd.unprocessedMatchers = map[string]func(int, map[string]types.AttributeValue) bool{}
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
// failure hard-fails the whole batch. Callers must hold fd.mu.
func (fd *Client) batchEmulationLocked(tables ...string) batchEmulation {
	snap := batchEmulation{}

	if fd.forceFailureErr != nil {
		snap.failErr = fd.forceFailureErr

		return snap
	}

	for _, table := range tables {
		if err := fd.failureErrFor(table, ""); err != nil {
			snap.failErr = err

			return snap
		}
	}

	for _, table := range tables {
		if match, ok := fd.unprocessedMatchers[table]; ok {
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
	fd.mu.Lock()
	defer fd.mu.Unlock()

	fd.tokens.SetClock(now)
}

func (fd *Client) setIndexActivationDelay(delay time.Duration) {
	fd.mu.Lock()
	defer fd.mu.Unlock()

	fd.indexActivationDelay = delay

	for _, table := range fd.tables {
		table.IndexActivationDelay = delay
	}
}

// SetInterpreter assigns the interpreter that tables use once ActivateNativeInterpreter is
// called. It accepts any Interpreter. A nil one panics, whether a nil interface or a typed nil
// pointer (or map, func, slice, channel) of any Interpreter: it would fail later inside Match or
// Update.
func (fd *Client) SetInterpreter(i interpreter.Interpreter) {
	if isNilInterpreter(i) {
		panic("invalid interpreter type")
	}

	fd.mu.Lock()
	defer fd.mu.Unlock()

	fd.nativeInterpreter = i

	for _, table := range fd.tables {
		table.NativeInterpreter = i
	}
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
	fd.mu.Lock()
	defer fd.mu.Unlock()

	native, _ := fd.nativeInterpreter.(*interpreter.Native)

	return native
}

// CreateTable creates a new table
func (fd *Client) CreateTable(ctx context.Context, input *dynamodb.CreateTableInput, opt ...func(*dynamodb.Options)) (*dynamodb.CreateTableOutput, error) {
	input = orEmpty(input)

	fd.mu.Lock()
	defer fd.mu.Unlock()

	tableName := aws.ToString(input.TableName)

	if ferr := fd.tableOnlyFailureErr(tableName); ferr != nil {
		return nil, ferr
	}

	// the name is the first thing DynamoDB checks of the request, and an ARN is no name here
	if err := core.ValidateTableName(tableName); err != nil {
		return nil, mapKnownError(err)
	}

	if _, ok := fd.tables[tableName]; ok {
		return nil, &types.ResourceInUseException{Message: aws.String("Cannot create preexisting table")}
	}

	newTable := core.NewTable(tableName)

	primary := mapDynamoToTypesCreateTableInput(input)

	// DynamoDB reads the shape of the key schema before the attribute definitions
	if err := newTable.ValidateCreateKeySchema(primary.KeySchema); err != nil {
		return nil, mapKnownError(err)
	}

	if err := newTable.SetCreateAttributeDefinitions(mapDynamoToTypesAttributeDefinitionSlice(input.AttributeDefinitions)); err != nil {
		return nil, mapKnownError(err)
	}

	if input.BillingMode != "" {
		newTable.BillingMode = aws.String(string(input.BillingMode))
	}

	newTable.NativeInterpreter = fd.nativeInterpreter
	newTable.UseNativeInterpreter = fd.useNativeInterpreter
	newTable.LangInterpreter = fd.langInterpreter
	newTable.IndexActivationDelay = fd.indexActivationDelay

	if err := newTable.CreatePrimaryIndex(primary); err != nil {
		return nil, mapKnownError(err)
	}

	if err := newTable.AddIndexes(
		mapDynamoToTypesGlobalSecondaryIndexes(input.GlobalSecondaryIndexes),
		mapDynamoToTypesLocalSecondaryIndexes(input.LocalSecondaryIndexes),
	); err != nil {
		return nil, mapKnownError(err)
	}

	if err := newTable.ValidateCreate(primary); err != nil {
		return nil, mapKnownError(err)
	}

	fd.tables[tableName] = newTable

	return &dynamodb.CreateTableOutput{
		TableDescription: mapTypesToDynamoTableDescription(newTable.Description(tableName)),
	}, nil
}

// DeleteTable deletes a table
func (fd *Client) DeleteTable(ctx context.Context, input *dynamodb.DeleteTableInput, opt ...func(*dynamodb.Options)) (*dynamodb.DeleteTableOutput, error) {
	input = withTableARN(orEmpty(input), func(in *dynamodb.DeleteTableInput) **string { return &in.TableName })

	fd.mu.Lock()
	defer fd.mu.Unlock()

	tableName := aws.ToString(input.TableName)

	if ferr := fd.tableOnlyFailureErr(tableName); ferr != nil {
		return nil, ferr
	}

	if err := checkTableName(tableName); err != nil {
		return nil, err
	}

	table, err := fd.getTable(tableName)
	if err != nil {
		return nil, mapKnownError(err)
	}

	if err := table.CheckDeletable(); err != nil {
		return nil, mapKnownError(err)
	}

	desc := mapTypesToDynamoTableDescription(table.Description(tableName))

	table.ForgetNativeRegistrations()
	delete(fd.tables, tableName)

	return &dynamodb.DeleteTableOutput{
		TableDescription: desc,
	}, nil
}

// UpdateTable update a table
func (fd *Client) UpdateTable(ctx context.Context, input *dynamodb.UpdateTableInput, opts ...func(*dynamodb.Options)) (*dynamodb.UpdateTableOutput, error) {
	input = withTableARN(orEmpty(input), func(in *dynamodb.UpdateTableInput) **string { return &in.TableName })

	fd.mu.Lock()
	defer fd.mu.Unlock()

	tableName := aws.ToString(input.TableName)

	if ferr := fd.tableOnlyFailureErr(tableName); ferr != nil {
		return nil, ferr
	}

	if err := checkTableName(tableName); err != nil {
		return nil, err
	}

	table, ok := fd.tables[tableName]
	if !ok {
		return nil, &types.ResourceNotFoundException{Message: aws.String("Cannot do operations on a non-existent table")}
	}

	desc, err := table.UpdateTable(tableName, mapDynamoToTypesUpdateTableInput(input))

	return &dynamodb.UpdateTableOutput{
		TableDescription: mapTypesToDynamoTableDescription(desc),
	}, mapKnownError(err)
}

// DescribeTable returns information about the table
func (fd *Client) DescribeTable(ctx context.Context, input *dynamodb.DescribeTableInput, ops ...func(*dynamodb.Options)) (*dynamodb.DescribeTableOutput, error) {
	input = withTableARN(orEmpty(input), func(in *dynamodb.DescribeTableInput) **string { return &in.TableName })

	fd.mu.Lock()
	defer fd.mu.Unlock()

	tableName := aws.ToString(input.TableName)

	if ferr := fd.tableOnlyFailureErr(tableName); ferr != nil {
		return nil, ferr
	}

	if err := checkTableName(tableName); err != nil {
		return nil, err
	}

	table, err := fd.getTable(tableName)
	if err != nil {
		return nil, mapKnownError(err)
	}

	output := &dynamodb.DescribeTableOutput{
		Table: mapTypesToDynamoTableDescription(table.Description(tableName)),
	}

	return output, nil
}

// ListTables returns the table names in byte order, one page at a time
func (fd *Client) ListTables(ctx context.Context, input *dynamodb.ListTablesInput, opts ...func(*dynamodb.Options)) (*dynamodb.ListTablesOutput, error) {
	input = orEmpty(input)

	fd.mu.Lock()
	defer fd.mu.Unlock()

	// ListTables names no table, so it fails under the global failure only (#300).
	if ferr := fd.forceFailureErr; ferr != nil {
		return nil, ferr
	}

	names, last, err := core.ListTableNames(fd.tables, input.ExclusiveStartTableName, input.Limit)
	if err != nil {
		return nil, mapKnownError(err)
	}

	return &dynamodb.ListTablesOutput{TableNames: names, LastEvaluatedTableName: last}, nil
}

// PutItem mock response for dynamodb
func (fd *Client) PutItem(ctx context.Context, input *dynamodb.PutItemInput, opts ...func(*dynamodb.Options)) (*dynamodb.PutItemOutput, error) {
	input = withTableARN(orEmpty(input), func(in *dynamodb.PutItemInput) **string { return &in.TableName })

	fd.mu.Lock()
	defer fd.mu.Unlock()

	return fd.putItemLocked(ctx, input)
}

// checkLegacyWrite reports the legacy parameters of a PutItem or DeleteItem where DynamoDB Local
// reports the mixed-parameter error: after the format of the table name, the table lookup and
// ReturnValues, and ahead of the placeholders (#156). The other checks stay where they were.
func (fd *Client) checkLegacyWrite(tableName *string, legacy mtypes.LegacyParameters, returnValues string) error {
	legacyErr := core.ValidateLegacyParameters(legacy)
	if legacyErr == nil {
		return nil
	}

	if _, err := fd.getTable(aws.ToString(tableName)); err != nil {
		return mapKnownError(err)
	}

	if err := core.ValidateNoneOrAllOldReturnValues(&returnValues); err != nil {
		return mapKnownError(err)
	}

	return mapKnownError(legacyErr)
}

// putItemLocked is PutItem for callers that hold fd.mu.
func (fd *Client) putItemLocked(_ context.Context, input *dynamodb.PutItemInput) (*dynamodb.PutItemOutput, error) {
	mode, modeErr := capacity.ParseMode(string(input.ReturnConsumedCapacity))
	if modeErr != nil {
		return nil, mapKnownError(modeErr)
	}

	if ferr := fd.failureErrFor(aws.ToString(input.TableName), ""); ferr != nil {
		return nil, ferr
	}

	if err := checkTableName(aws.ToString(input.TableName)); err != nil {
		return nil, err
	}

	if err := validateEmptyMaps(input.ExpressionAttributeNames, input.ExpressionAttributeValues, input.ConditionExpression); err != nil {
		return nil, err
	}

	if err := fd.checkLegacyWrite(input.TableName, mtypes.LegacyParameters{Expected: len(input.Expected) > 0, ConditionalOperator: input.ConditionalOperator != ""}, string(input.ReturnValues)); err != nil {
		return nil, err
	}

	err := validateExpressionAttributes(mtypes.EmptyOf(input.ConditionExpression, mtypes.ConditionExpr),
		input.ExpressionAttributeNames, input.ExpressionAttributeValues, aws.ToString(input.ConditionExpression))
	if err != nil {
		return nil, mapKnownError(err)
	}

	table, err := fd.getTable(aws.ToString(input.TableName))
	if err != nil {
		return nil, mapKnownError(err)
	}

	putInput := mapDynamoToTypesPutItemInput(input)

	var before map[string]*mtypes.Item
	if mode != capacity.ModeNone {
		before = table.StoredItem(putInput.Item)
	}

	item, err := table.Put(putInput)
	if err != nil {
		return &dynamodb.PutItemOutput{Attributes: mapTypesToDynamoMapItem(item)}, mapKnownError(err)
	}

	return &dynamodb.PutItemOutput{
		Attributes: mapTypesToDynamoMapItem(item),
		ConsumedCapacity: toSDKConsumed(capacity.ForItemWrite(
			mode, table, aws.ToString(input.TableName), putInput.Item, before, putInput.Item,
		)),
	}, nil
}

// DeleteItem mock response for dynamodb
func (fd *Client) DeleteItem(ctx context.Context, input *dynamodb.DeleteItemInput, opts ...func(*dynamodb.Options)) (*dynamodb.DeleteItemOutput, error) {
	input = withTableARN(orEmpty(input), func(in *dynamodb.DeleteItemInput) **string { return &in.TableName })

	fd.mu.Lock()
	defer fd.mu.Unlock()

	return fd.deleteItemLocked(ctx, input)
}

// deleteItemLocked is DeleteItem for callers that hold fd.mu.
func (fd *Client) deleteItemLocked(_ context.Context, input *dynamodb.DeleteItemInput) (*dynamodb.DeleteItemOutput, error) {
	mode, modeErr := capacity.ParseMode(string(input.ReturnConsumedCapacity))
	if modeErr != nil {
		return nil, mapKnownError(modeErr)
	}

	if ferr := fd.failureErrFor(aws.ToString(input.TableName), ""); ferr != nil {
		return nil, ferr
	}

	if err := checkTableName(aws.ToString(input.TableName)); err != nil {
		return nil, err
	}

	if err := validateEmptyMaps(input.ExpressionAttributeNames, input.ExpressionAttributeValues, input.ConditionExpression); err != nil {
		return nil, err
	}

	if err := fd.checkLegacyWrite(input.TableName, mtypes.LegacyParameters{Expected: len(input.Expected) > 0, ConditionalOperator: input.ConditionalOperator != ""}, string(input.ReturnValues)); err != nil {
		return nil, err
	}

	if err := core.ValidateReturnValuesOnConditionCheckFailure(aws.String(string(input.ReturnValuesOnConditionCheckFailure))); err != nil {
		return nil, mapKnownError(err)
	}

	err := validateExpressionAttributes(mtypes.EmptyOf(input.ConditionExpression, mtypes.ConditionExpr),
		input.ExpressionAttributeNames, input.ExpressionAttributeValues, aws.ToString(input.ConditionExpression))
	if err != nil {
		return nil, mapKnownError(err)
	}

	table, err := fd.getTable(aws.ToString(input.TableName))
	if err != nil {
		return nil, mapKnownError(err)
	}

	deleteInput := mapDynamoToTypesDeleteItemInput(input)

	// Delete only returns the old item for ALL_OLD, so measure it before deleting.
	var stored map[string]*mtypes.Item
	if mode != capacity.ModeNone {
		stored = table.StoredItem(deleteInput.Key)
	}

	item, err := table.Delete(deleteInput)
	if err != nil {
		return nil, mapKnownError(err)
	}

	consumed := toSDKConsumed(capacity.ForItemWrite(
		mode, table, aws.ToString(input.TableName), deleteInput.Key, stored, nil,
	))

	if item == nil {
		return &dynamodb.DeleteItemOutput{ConsumedCapacity: consumed}, nil
	}

	return &dynamodb.DeleteItemOutput{
		Attributes:       mapTypesToDynamoMapItem(item),
		ConsumedCapacity: consumed,
	}, nil
}

// validateUpdateItemLimits runs the checks of an UpdateItem that DynamoDB makes after the table
// is known: ReturnValues, the legacy parameters (#156), the Key, the placeholder keys (#140), then the limits of the values, the
// names and the SET and ADD operands (#343, #344). It returns the request as the core takes it.
func validateUpdateItemLimits(table *core.Table, input *dynamodb.UpdateItemInput) (*mtypes.UpdateItemInput, error) {
	if err := core.ValidateUpdateItemReturnValues(aws.String(string(input.ReturnValues))); err != nil {
		return nil, mapKnownError(err)
	}

	updateInput := mapDynamoToTypesUpdateItemInput(input)

	// The legacy parameters come right after ReturnValues, ahead of the Key and of every
	// expression check (#156).
	if err := core.ValidateLegacyParameters(updateInput.Legacy); err != nil {
		return nil, mapKnownError(err)
	}

	if err := table.ValidatePrimaryKeyMap(updateInput.Key); err != nil {
		return nil, mapKnownError(err)
	}

	// DynamoDB Local checks the placeholder keys before the numbers, the sizes and the update
	// expression (#140).
	if err := validateExpressionKeys(core.EmptyWriteExpressions(input.UpdateExpression, input.ConditionExpression), input.ExpressionAttributeNames, input.ExpressionAttributeValues, aws.ToString(input.UpdateExpression), aws.ToString(input.ConditionExpression)); err != nil {
		return nil, err
	}

	if err := table.ValidateUpdateLimits(updateInput); err != nil {
		return nil, mapKnownError(err)
	}

	return updateInput, nil
}

// UpdateItem mock response for dynamodb
func (fd *Client) UpdateItem(ctx context.Context, input *dynamodb.UpdateItemInput, opts ...func(*dynamodb.Options)) (*dynamodb.UpdateItemOutput, error) {
	input = withTableARN(orEmpty(input), func(in *dynamodb.UpdateItemInput) **string { return &in.TableName })

	fd.mu.Lock()
	defer fd.mu.Unlock()

	mode, modeErr := capacity.ParseMode(string(input.ReturnConsumedCapacity))
	if modeErr != nil {
		return nil, mapKnownError(modeErr)
	}

	if ferr := fd.failureErrFor(aws.ToString(input.TableName), ""); ferr != nil {
		return nil, ferr
	}

	if err := checkTableName(aws.ToString(input.TableName)); err != nil {
		return nil, err
	}

	if err := validateEmptyMaps(input.ExpressionAttributeNames, input.ExpressionAttributeValues, input.UpdateExpression, input.ConditionExpression); err != nil {
		return nil, err
	}

	// DynamoDB reports ReturnValues, then the Key, then the limits of the values, the names and the
	// SET and ADD operands, ahead of the rest of the request (#343, #344). An unknown table is
	// reported where it always was, after the expressions.
	var updateInput *mtypes.UpdateItemInput

	if table, tableErr := fd.getTable(aws.ToString(input.TableName)); tableErr == nil {
		var err error

		if updateInput, err = validateUpdateItemLimits(table, input); err != nil {
			return nil, err
		}
	} else if core.ValidateLegacyParameters(updateItemLegacy(input)) != nil {
		// With a legacy parameter, DynamoDB looks the table up before the placeholders and RVOCCF
		// (#156), as checkLegacyWrite does for PutItem and DeleteItem.
		return nil, mapKnownError(tableErr)
	}

	if err := core.ValidateReturnValuesOnConditionCheckFailure(aws.String(string(input.ReturnValuesOnConditionCheckFailure))); err != nil {
		return nil, mapKnownError(err)
	}

	err := validateExpressionAttributes(core.EmptyWriteExpressions(input.UpdateExpression, input.ConditionExpression), input.ExpressionAttributeNames, input.ExpressionAttributeValues, aws.ToString(input.UpdateExpression), aws.ToString(input.ConditionExpression))
	if err != nil {
		return nil, mapKnownError(err)
	}

	table, err := fd.getTable(aws.ToString(input.TableName))
	if err != nil {
		return nil, mapKnownError(err)
	}

	if updateInput == nil {
		updateInput = mapDynamoToTypesUpdateItemInput(input)
	}

	var before map[string]*mtypes.Item
	if mode != capacity.ModeNone {
		before = table.StoredItem(updateInput.Key)
	}

	item, err := table.Update(updateInput)
	if err != nil {
		return nil, mapKnownError(err)
	}

	var after map[string]*mtypes.Item
	if mode != capacity.ModeNone {
		after = table.StoredItem(updateInput.Key)
	}

	output := &dynamodb.UpdateItemOutput{
		ConsumedCapacity: toSDKConsumed(capacity.ForItemWrite(
			mode, table, aws.ToString(input.TableName), updateInput.Key, before, after,
		)),
	}

	if item != nil {
		output.Attributes = mapTypesToDynamoMapItem(item)
	}

	return output, nil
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
	input = withTableARN(orEmpty(input), func(in *dynamodb.GetItemInput) **string { return &in.TableName })

	fd.mu.Lock()
	defer fd.mu.Unlock()

	return fd.getItemLocked(ctx, input)
}

// getItemLocked is GetItem for callers that hold fd.mu.
func (fd *Client) getItemLocked(ctx context.Context, input *dynamodb.GetItemInput) (*dynamodb.GetItemOutput, error) {
	out, _, err := fd.getItemStoredLocked(ctx, input)

	return out, err
}

// getItemStoredLocked is getItemLocked that also returns the item a read is billed by: the stored
// item, whatever the projection, or the key when nothing is stored.
func (fd *Client) getItemStoredLocked(_ context.Context, input *dynamodb.GetItemInput) (*dynamodb.GetItemOutput, map[string]*mtypes.Item, error) {
	mode, modeErr := capacity.ParseMode(string(input.ReturnConsumedCapacity))
	if modeErr != nil {
		return nil, nil, mapKnownError(modeErr)
	}

	if ferr := fd.failureErrFor(aws.ToString(input.TableName), ""); ferr != nil {
		return nil, nil, ferr
	}

	if err := checkTableName(aws.ToString(input.TableName)); err != nil {
		return nil, nil, err
	}

	if err := validateEmptyMaps(input.ExpressionAttributeNames, nil, input.ProjectionExpression); err != nil {
		return nil, nil, err
	}

	// DynamoDB reports the legacy parameters after the format of the table name and before the
	// table is looked up (#156).
	if err := core.ValidateLegacyParameters(mtypes.LegacyParameters{AttributesToGet: len(input.AttributesToGet) > 0}); err != nil {
		return nil, nil, mapKnownError(err)
	}

	err := validateProjectionAttributes(mtypes.EmptyOf(input.ProjectionExpression, mtypes.ProjectionExpr),
		input.ExpressionAttributeNames, aws.ToString(input.ProjectionExpression))
	if err != nil {
		return nil, nil, mapKnownError(err)
	}

	table, err := fd.getTable(aws.ToString(input.TableName))
	if err != nil {
		return nil, nil, mapKnownError(err)
	}

	keyMap := mapDynamoToTypesMapItem(input.Key)

	read, err := table.GetItem(keyMap, input.ProjectionExpression, input.ExpressionAttributeNames)
	if err != nil {
		return nil, nil, mapKnownError(err)
	}

	item := mapTypesToDynamoMapItem(read.Projected)

	output := &dynamodb.GetItemOutput{
		Item: copyItem(item),
	}

	sizeSource := read.Stored
	if len(sizeSource) == 0 {
		sizeSource = keyMap
	}

	if mode != capacity.ModeNone {
		output.ConsumedCapacity = toSDKConsumed(capacity.ForRead(
			mode,
			aws.ToString(input.TableName), "", "",
			capacity.Size(sizeSource), aws.ToBool(input.ConsistentRead),
		))
	}

	return output, sizeSource, nil
}

// Query mock response for dynamodb
func (fd *Client) Query(ctx context.Context, input *dynamodb.QueryInput, opt ...func(*dynamodb.Options)) (*dynamodb.QueryOutput, error) {
	input = withTableARN(orEmpty(input), func(in *dynamodb.QueryInput) **string { return &in.TableName })

	fd.mu.Lock()
	defer fd.mu.Unlock()

	mode, modeErr := capacity.ParseMode(string(input.ReturnConsumedCapacity))
	if modeErr != nil {
		return nil, mapKnownError(modeErr)
	}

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
	input = withTableARN(orEmpty(input), func(in *dynamodb.ScanInput) **string { return &in.TableName })

	fd.mu.Lock()
	defer fd.mu.Unlock()

	mode, modeErr := capacity.ParseMode(string(input.ReturnConsumedCapacity))
	if modeErr != nil {
		return nil, mapKnownError(modeErr)
	}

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
	fd.mu.Lock()
	defer fd.mu.Unlock()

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

	fd.mu.Lock()
	defer fd.mu.Unlock()

	if err := validateBatchWriteItemInput(input); err != nil {
		return &dynamodb.BatchWriteItemOutput{}, err
	}

	input = withBatchWriteTableARNs(input)

	mode, modeErr := capacity.ParseMode(string(input.ReturnConsumedCapacity))
	if modeErr != nil {
		return nil, mapKnownError(modeErr)
	}

	emulation := fd.batchEmulationLocked(tableNames(input.RequestItems)...)
	if emulation.failErr != nil {
		return nil, emulation.failErr
	}

	if err := fd.validateBatchWriteRequests(input.RequestItems); err != nil {
		return &dynamodb.BatchWriteItemOutput{}, err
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
// Callers must hold fd.mu.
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
		table, ok := fd.tables[name]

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

func tableNames[V any](requestItems map[string]V) []string {
	return slices.Sorted(maps.Keys(requestItems))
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

	fd.mu.Lock()
	defer fd.mu.Unlock()

	// An entry is a reference to a table, its name or its ARN, with the keys and the options of its
	// own. One table named twice is read entry by entry and answered once, by its name (#348).
	refs := tableNames(input.RequestItems)
	names := batchTableNames(input.RequestItems)

	// DynamoDB reports the legacy parameters of an entry before anything else about the batch,
	// ReturnConsumedCapacity included, and an emulated failure comes after the validation of the
	// input (D13, #156).
	for _, ref := range refs {
		if err := core.ValidateLegacyParameters(mtypes.LegacyParameters{AttributesToGet: len(input.RequestItems[ref].AttributesToGet) > 0}); err != nil {
			return nil, mapKnownError(err)
		}
	}

	mode, modeErr := capacity.ParseMode(string(input.ReturnConsumedCapacity))
	if modeErr != nil {
		return nil, mapKnownError(modeErr)
	}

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

	for _, ref := range refs {
		tableName := core.TableNameOf(ref)
		reqs := input.RequestItems[ref]

		tableResponses, unprocessedKeys, units, err := fd.batchGetItemForTable(tableName, reqs, keys[ref], read[tableName], emulation, mode)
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

	return &dynamodb.BatchGetItemOutput{
		Responses:        responses,
		UnprocessedKeys:  unprocessed,
		ConsumedCapacity: sdkConsumedSlice(mode, unitsByTable),
	}, nil
}

// batchGetItemForTable reads one entry of a BatchGetItem, the keys it left unprocessed, and the
// capacity it used. first is the number of keys the entries of the table before it had. Callers must
// hold fd.mu.
func (fd *Client) batchGetItemForTable(tableName string, reqs types.KeysAndAttributes, keys []map[string]*mtypes.Item, first int, emulation batchEmulation, mode capacity.Mode) ([]map[string]types.AttributeValue, []map[string]types.AttributeValue, float64, error) {
	read, err := fd.batchGetTable(tableName, reqs, keys)
	if err != nil {
		return nil, nil, 0, err
	}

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

	return responses, unprocessedKeys, units, nil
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

// batchTableNames lists the table of each entry of a batch, by name, once each.
func batchTableNames[V any](requestItems map[string]V) []string {
	names := make([]string, 0, len(requestItems))
	for ref := range requestItems {
		names = append(names, core.TableNameOf(ref))
	}

	slices.Sort(names)

	return slices.Compact(names)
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
	if len(batchTableNames(requestItems)) < len(requestItems) {
		merged := make(map[string][]map[string]*mtypes.Item, len(requestItems))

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

// batchGetTable reads every key of one table of a BatchGetItem, checking all the keys, then the
// projection once. Keys the unprocessed emulation skips are checked too. keys are the mapped
// reqs.Keys. Callers must hold fd.mu.
func (fd *Client) batchGetTable(tableName string, reqs types.KeysAndAttributes, keys []map[string]*mtypes.Item) ([]core.ReadItem, error) {
	if err := validateEmptyMaps(reqs.ExpressionAttributeNames, nil, reqs.ProjectionExpression); err != nil {
		return nil, err
	}

	if err := validateProjectionAttributes(mtypes.EmptyOf(reqs.ProjectionExpression, mtypes.ProjectionExpr),
		reqs.ExpressionAttributeNames, aws.ToString(reqs.ProjectionExpression)); err != nil {
		return nil, mapKnownError(err)
	}

	table, err := fd.getTable(tableName)
	if err != nil {
		return nil, mapKnownError(err)
	}

	read, err := table.BatchGetItem(keys, reqs.ProjectionExpression, reqs.ExpressionAttributeNames)
	if err != nil {
		return nil, mapKnownError(err)
	}

	return read, nil
}

func validateWriteRequest(req types.WriteRequest) error {
	if req.DeleteRequest != nil && req.PutRequest != nil {
		return &smithy.GenericAPIError{Code: "ValidationException", Message: "Supplied AttributeValue has more than one datatypes set, must contain exactly one of the supported datatypes"}
	}

	if req.DeleteRequest == nil && req.PutRequest == nil {
		return &smithy.GenericAPIError{Code: "ValidationException", Message: "Supplied AttributeValue has more than one datatypes set, must contain exactly one of the supported datatypes"}
	}

	return nil
}

func validateBatchWriteItemInput(input *dynamodb.BatchWriteItemInput) error {
	if err := validateBatchWriteLists(input.RequestItems); err != nil {
		return err
	}

	count := 0

	for _, reqs := range input.RequestItems {
		for _, req := range reqs {
			err := validateWriteRequest(req)
			if err != nil {
				return err
			}

			count++
		}
	}

	if count > batchRequestsLimit {
		return &smithy.GenericAPIError{Code: "ValidationException", Message: "Too many items requested for the BatchWriteItem call"}
	}

	return nil
}

// executeBatchWriteRequest applies one put or delete sub-request. Callers must hold fd.mu.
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

// transactWriteItemTarget returns the table, the key (the whole item for a Put) and the billing
// kind of a transaction item. ok is false when the item holds no operation.
func transactWriteItemTarget(item types.TransactWriteItem) (table string, key map[string]types.AttributeValue, kind capacity.WriteKind, ok bool) {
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
func transactWriteOperationTables(item types.TransactWriteItem) []string {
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
func transactWriteTableNames(items []types.TransactWriteItem) []string {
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
// must hold fd.mu.
func (fd *Client) prepareTransact(items []types.TransactWriteItem) (*core.Undo, error) {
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
			if err := checkTableName(tableName); err != nil {
				undo.Release()

				return nil, err
			}

			table, err := fd.getTable(tableName)
			if err != nil {
				undo.Release()

				return nil, mapKnownError(err)
			}

			undo.Watch(table)
		}
	}

	return undo, nil
}

// TransactWriteItems mock response for dynamodb
func (fd *Client) TransactWriteItems(ctx context.Context, input *dynamodb.TransactWriteItemsInput, opts ...func(*dynamodb.Options)) (*dynamodb.TransactWriteItemsOutput, error) {
	input = orEmpty(input)
	// The ClientRequestToken is bound to the references as written, as in DynamoDB Local: the
	// name and the ARN of one table are other parameters (#345). Everything else goes by the name.
	written := input
	input = withTransactWriteTableARNs(input)

	fd.mu.Lock()
	defer fd.mu.Unlock()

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

	if emulation := fd.batchEmulationLocked(transactWriteTableNames(input.TransactItems)...); emulation.failErr != nil {
		return nil, emulation.failErr
	}

	// DynamoDB Local reports an invalid number or a wrong operation count anywhere in the request,
	// item by item, before the ClientRequestToken is looked up and before any other problem (#345).
	if err := core.ValidateWriteValues(transactWriteValues(input.TransactItems)); err != nil {
		return nil, mapKnownError(err)
	}

	fingerprint, replay, tokenErr := fd.checkClientRequestToken(written, input, mode)
	if tokenErr != nil || replay != nil {
		return replay, tokenErr
	}

	if err := validateTransactReturnValuesOnConditionCheckFailure(input.TransactItems); err != nil {
		return nil, err
	}

	undo, err := fd.prepareTransact(input.TransactItems)
	if err != nil {
		return nil, err
	}
	defer undo.Release()

	// Sizes are measured before the writes: a delete bills the item it removes and an update
	// the larger of the item before and after.
	targets := fd.snapshotWriteTargets(mode, input.TransactItems)

	run := &transactRun{fd: fd, items: input.TransactItems, undo: undo}

	// A transaction that does not apply is rolled back, whatever stopped it.
	cancel, execErr := core.ApplyTransactWrite(len(input.TransactItems), run)
	if execErr == nil && cancel.Failed() {
		execErr = newTransactionCanceledError(&cancel)
	}

	if execErr != nil {
		run.Rewind()

		return nil, execErr
	}

	fd.tokens.Remember(input.ClientRequestToken, fingerprint)

	return &dynamodb.TransactWriteItemsOutput{
		ConsumedCapacity: sdkConsumedList(fd.transactWriteConsumed(mode, targets)),
	}, nil
}

// snapshotWriteTargets measures the items a transaction is about to write, when the caller asked
// for consumed capacity.
func (fd *Client) snapshotWriteTargets(mode capacity.Mode, items []types.TransactWriteItem) []capacity.WriteTarget {
	if mode == capacity.ModeNone {
		return nil
	}

	targets := transactWriteTargets(items)

	for i := range targets {
		targets[i].Snapshot(fd.tableOrNil)
	}

	return targets
}

// transactWriteConsumed bills the writes of a transaction that has been applied.
func (fd *Client) transactWriteConsumed(mode capacity.Mode, targets []capacity.WriteTarget) []*capacity.Consumed {
	acc := capacity.NewWriteAccumulator()

	for i := range targets {
		size, indexes := targets[i].Bill(fd.tableOrNil)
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
func (fd *Client) checkClientRequestToken(written, input *dynamodb.TransactWriteItemsInput, mode capacity.Mode) (core.Fingerprint, *dynamodb.TransactWriteItemsOutput, error) {
	if input.ClientRequestToken == nil {
		return core.Fingerprint{}, nil, nil
	}

	fingerprint := core.FingerprintTransactWriteItems(transactWriteOps(written.TransactItems))

	replay, err := fd.tokens.Check(input.ClientRequestToken, fingerprint)
	if err != nil {
		return fingerprint, nil, mapKnownError(err)
	}

	if replay {
		return fingerprint, &dynamodb.TransactWriteItemsOutput{
			ConsumedCapacity: fd.transactReplayConsumed(mode, input.TransactItems),
		}, nil
	}

	return fingerprint, nil, nil
}

// transactReplayConsumed is the consumed capacity of a TransactWriteItems that repeats an earlier
// call with the same ClientRequestToken: the API reference says a repeat reports read capacity.
// Each target costs two reads of the item stored now (D12).
func (fd *Client) transactReplayConsumed(mode capacity.Mode, items []types.TransactWriteItem) []types.ConsumedCapacity {
	if mode == capacity.ModeNone {
		return nil
	}

	unitsByTable := map[string]float64{}

	for _, target := range transactWriteTargets(items) {
		unitsByTable[target.Table] += target.TransactReadUnits(fd.tableOrNil)
	}

	return sdkConsumedSlice(mode, unitsByTable)
}

// transactWriteOps maps the operations of a transaction to what the ClientRequestToken is bound
// to, one list of operations per item: an empty item and an item that sets several operations
// keep their boundaries.
func transactWriteOps(items []types.TransactWriteItem) [][]core.TransactWriteOp {
	groups := make([][]core.TransactWriteOp, 0, len(items))

	for _, item := range items {
		var ops []core.TransactWriteOp

		if item.Put != nil {
			ops = append(ops, core.TransactWriteOp{
				Kind: core.TransactItemPut, Table: aws.ToString(item.Put.TableName),
				Item:                                mapDynamoToTypesMapItem(item.Put.Item),
				ConditionExpression:                 item.Put.ConditionExpression,
				Names:                               item.Put.ExpressionAttributeNames,
				Values:                              mapDynamoToTypesMapItem(item.Put.ExpressionAttributeValues),
				ReturnValuesOnConditionCheckFailure: string(item.Put.ReturnValuesOnConditionCheckFailure),
			})
		}

		if item.Update != nil {
			ops = append(ops, core.TransactWriteOp{
				Kind: core.TransactItemUpdate, Table: aws.ToString(item.Update.TableName),
				Item:                                mapDynamoToTypesMapItem(item.Update.Key),
				UpdateExpression:                    item.Update.UpdateExpression,
				ConditionExpression:                 item.Update.ConditionExpression,
				Names:                               item.Update.ExpressionAttributeNames,
				Values:                              mapDynamoToTypesMapItem(item.Update.ExpressionAttributeValues),
				ReturnValuesOnConditionCheckFailure: string(item.Update.ReturnValuesOnConditionCheckFailure),
			})
		}

		if item.Delete != nil {
			ops = append(ops, core.TransactWriteOp{
				Kind: core.TransactItemDelete, Table: aws.ToString(item.Delete.TableName),
				Item:                                mapDynamoToTypesMapItem(item.Delete.Key),
				ConditionExpression:                 item.Delete.ConditionExpression,
				Names:                               item.Delete.ExpressionAttributeNames,
				Values:                              mapDynamoToTypesMapItem(item.Delete.ExpressionAttributeValues),
				ReturnValuesOnConditionCheckFailure: string(item.Delete.ReturnValuesOnConditionCheckFailure),
			})
		}

		if item.ConditionCheck != nil {
			ops = append(ops, core.TransactWriteOp{
				Kind: core.TransactItemConditionCheck, Table: aws.ToString(item.ConditionCheck.TableName),
				Item:                                mapDynamoToTypesMapItem(item.ConditionCheck.Key),
				ConditionExpression:                 item.ConditionCheck.ConditionExpression,
				Names:                               item.ConditionCheck.ExpressionAttributeNames,
				Values:                              mapDynamoToTypesMapItem(item.ConditionCheck.ExpressionAttributeValues),
				ReturnValuesOnConditionCheckFailure: string(item.ConditionCheck.ReturnValuesOnConditionCheckFailure),
			})
		}

		groups = append(groups, ops)
	}

	return groups
}

// transactWriteTargets describes every write of the transaction for billing. A ConditionCheck is
// billed by its key.
func transactWriteTargets(items []types.TransactWriteItem) []capacity.WriteTarget {
	targets := make([]capacity.WriteTarget, 0, len(items))

	for _, item := range items {
		table, key, kind, ok := transactWriteItemTarget(item)
		if !ok {
			continue
		}

		targets = append(targets, capacity.WriteTarget{Table: table, Kind: kind, Key: mapDynamoToTypesMapItem(key)})
	}

	return targets
}

// validateTransactGetItemsShape checks the number of items (#319).
func validateTransactGetItemsShape(input *dynamodb.TransactGetItemsInput) error {
	if input == nil {
		return nil
	}

	return mapKnownError(core.ValidateTransactGetCount(len(input.TransactItems)))
}

// transactGetTableNames lists the table of every item of a transaction that has a Get. The
// shape is valid.
func transactGetTableNames(input *dynamodb.TransactGetItemsInput) []string {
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
func checkTransactGetExpressions(get *types.Get) (*core.CheckedProjection, error) {
	if presentErr := validateEmptyMaps(get.ExpressionAttributeNames, nil, get.ProjectionExpression); presentErr != nil {
		return nil, presentErr
	}

	projection := aws.ToString(get.ProjectionExpression)
	empty := mtypes.EmptyOf(get.ProjectionExpression, mtypes.ProjectionExpr)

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
// hold fd.mu.
func validateTransactGetItems(fd *Client, input *dynamodb.TransactGetItemsInput) (projections []*core.CheckedProjection, entryErr, itemErr error) {
	seenKeys := make(map[string]struct{}, len(input.TransactItems))
	projections = make([]*core.CheckedProjection, 0, len(input.TransactItems))

	for i, item := range input.TransactItems {
		get := item.Get
		if get == nil {
			return nil, mapKnownError(core.TransactGetNoGetError(i)), nil
		}

		tableName := aws.ToString(get.TableName)

		table, err := fd.getTable(tableName)
		if err != nil {
			return nil, nil, mapKnownError(err)
		}

		checked, err := checkTransactGetExpressions(get)
		if err != nil {
			return nil, nil, err
		}

		key, err := table.CheckedKeyOf(mapDynamoToTypesMapItem(get.Key))
		if err != nil {
			// A key of the wrong type cancels the transaction. The table is looked up to know it,
			// so it answers after ReturnConsumedCapacity and the emulated failure (#367, D13).
			if message, ok := core.TransactGetKeyCancellation(err); ok {
				return nil, nil, &types.TransactionCanceledException{Message: aws.String(message)}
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

// TransactGetItems mock response for dynamodb.
func (fd *Client) TransactGetItems(ctx context.Context, input *dynamodb.TransactGetItemsInput, opts ...func(*dynamodb.Options)) (*dynamodb.TransactGetItemsOutput, error) {
	input = orEmpty(input)
	input = withTransactGetTableARNs(input)

	fd.mu.Lock()
	defer fd.mu.Unlock()

	// The order is the batches' (D13): input shape, ReturnConsumedCapacity, the emulated
	// failure, then each item, except that an entry without a Get answers before
	// ReturnConsumedCapacity, as in DynamoDB Local (#319).
	if err := validateTransactGetItemsShape(input); err != nil {
		return nil, err
	}

	projections, entryErr, itemErr := validateTransactGetItems(fd, input)
	if entryErr != nil {
		return nil, entryErr
	}

	mode, modeErr := capacity.ParseMode(string(input.ReturnConsumedCapacity))
	if modeErr != nil {
		return nil, mapKnownError(modeErr)
	}

	if emulation := fd.batchEmulationLocked(transactGetTableNames(input)...); emulation.failErr != nil {
		return nil, emulation.failErr
	}

	if itemErr != nil {
		return nil, itemErr
	}

	responses := make([]types.ItemResponse, 0, len(input.TransactItems))
	unitsByTable := map[string]float64{}

	// The items were checked, projections included, by validateTransactGetItems: they are read
	// with what it parsed.
	for i, item := range input.TransactItems {
		get := item.Get
		keyMap := mapDynamoToTypesMapItem(get.Key)

		read, err := fd.tables[aws.ToString(get.TableName)].ReadChecked(keyMap, projections[i])
		if err != nil {
			return nil, mapKnownError(err)
		}

		stored := read.Stored
		if len(stored) == 0 {
			stored = keyMap
		}

		responses = append(responses, types.ItemResponse{Item: copyItem(mapTypesToDynamoMapItem(read.Projected))})

		// A read is billed by the stored item, whatever the projection (#282).
		if mode != capacity.ModeNone {
			unitsByTable[aws.ToString(get.TableName)] += capacity.TransactReadUnits(capacity.Size(stored))
		}
	}

	return &dynamodb.TransactGetItemsOutput{
		Responses:        responses,
		ConsumedCapacity: sdkConsumedSlice(mode, unitsByTable),
	}, nil
}

// runTransactItem and the runTransact* helpers below apply one transaction item. Callers must
// hold fd.mu.
func (fd *Client) runTransactItem(item types.TransactWriteItem) (core.CancellationReason, bool, error) {
	switch {
	case item.Put != nil:
		return fd.runTransactPut(item.Put)
	case item.Update != nil:
		return fd.runTransactUpdate(item.Update)
	case item.Delete != nil:
		return fd.runTransactDelete(item.Delete)
	// ValidateWriteValues guarantees exactly one operation, so this is the ConditionCheck.
	default:
		return fd.runTransactConditionCheck(item.ConditionCheck)
	}
}

// transactRun is the TransactWrite of one TransactWriteItems call, whose items are valid in shape
// and whose tables exist. The caller holds fd.mu.
type transactRun struct {
	fd    *Client
	items []types.TransactWriteItem
	undo  *core.Undo
}

func (r *transactRun) Target(i int) (string, bool) {
	// The items are valid in shape: each sets one operation.
	name, key, _, _ := transactWriteItemTarget(r.items[i])

	return r.fd.tables[name].TransactTarget(mapDynamoToTypesMapItem(key))
}

func (r *transactRun) Rewind() { r.undo.Rewind() }

func (r *transactRun) Apply(i int) (core.CancellationReason, bool, error) {
	return r.fd.runTransactItem(r.items[i])
}

func (r *transactRun) Duplicate() error {
	return &smithy.GenericAPIError{
		Code:    "ValidationException",
		Message: "Transaction request cannot include multiple operations on one item",
	}
}

func (fd *Client) runTransactPut(put *types.Put) (core.CancellationReason, bool, error) {
	if vErr := validateExpressionAttributes(mtypes.EmptyOf(put.ConditionExpression, mtypes.ConditionExpr),
		put.ExpressionAttributeNames, put.ExpressionAttributeValues, aws.ToString(put.ConditionExpression)); vErr != nil {
		return core.CancellationReason{}, false, vErr
	}

	table, tErr := fd.getTable(aws.ToString(put.TableName))
	if tErr != nil {
		return core.CancellationReason{}, false, mapKnownError(tErr)
	}

	if _, opErr := table.PutInTransaction(mapDynamoToTypesTransactPut(put)); opErr != nil {
		return transactFailure(core.TransactItemPut, opErr)
	}

	return core.CancellationReason{}, false, nil
}

func (fd *Client) runTransactUpdate(update *types.Update) (core.CancellationReason, bool, error) {
	empty := core.EmptyWriteExpressions(update.UpdateExpression, update.ConditionExpression)

	if vErr := validateExpressionAttributes(empty, update.ExpressionAttributeNames, update.ExpressionAttributeValues, aws.ToString(update.UpdateExpression), aws.ToString(update.ConditionExpression)); vErr != nil {
		return core.CancellationReason{}, false, vErr
	}

	table, tErr := fd.getTable(aws.ToString(update.TableName))
	if tErr != nil {
		return core.CancellationReason{}, false, mapKnownError(tErr)
	}

	_, opErr := table.Update(mapDynamoToTypesTransactUpdate(update))
	if opErr != nil {
		return transactFailure(core.TransactItemUpdate, opErr)
	}

	return core.CancellationReason{}, false, nil
}

// mapValuesKeepEmpty is mapDynamoToTypesMapItem, except that a values map sent as {} stays an
// empty non-nil map, which core.ValidateWriteValues rejects (#336).
func mapValuesKeepEmpty(m map[string]types.AttributeValue) map[string]*mtypes.Item {
	if m != nil && len(m) == 0 {
		return map[string]*mtypes.Item{}
	}

	return mapDynamoToTypesMapItem(m)
}

// transactWriteValues lists the attribute values of every operation of a transaction, in order.
func transactWriteValues(items []types.TransactWriteItem) []core.WriteValues {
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
			op.Expression, op.Item = mapValuesKeepEmpty(item.Put.ExpressionAttributeValues), mapDynamoToTypesMapItem(item.Put.Item)
			op.Names, op.Sized = item.Put.ExpressionAttributeNames, core.LabeledWriteExpressions(nil, item.Put.ConditionExpression)
			op.Put = true
		case item.Update != nil:
			op.Expression, op.Item = mapValuesKeepEmpty(item.Update.ExpressionAttributeValues), mapDynamoToTypesMapItem(item.Update.Key)
			op.Names, op.Sized = item.Update.ExpressionAttributeNames, core.LabeledWriteExpressions(item.Update.UpdateExpression, item.Update.ConditionExpression)
			op.Expressions = []string{aws.ToString(item.Update.UpdateExpression), aws.ToString(item.Update.ConditionExpression)}
			op.Update, op.UpdateExpression = true, aws.ToString(item.Update.UpdateExpression)
		case item.Delete != nil:
			op.Expression, op.Item = mapValuesKeepEmpty(item.Delete.ExpressionAttributeValues), mapDynamoToTypesMapItem(item.Delete.Key)
			op.Names, op.Sized = item.Delete.ExpressionAttributeNames, core.LabeledWriteExpressions(nil, item.Delete.ConditionExpression)
		case item.ConditionCheck != nil:
			op.Expression, op.Item = mapValuesKeepEmpty(item.ConditionCheck.ExpressionAttributeValues), mapDynamoToTypesMapItem(item.ConditionCheck.Key)
			op.Names, op.Sized = item.ConditionCheck.ExpressionAttributeNames, core.LabeledWriteExpressions(nil, item.ConditionCheck.ConditionExpression)
		}

		ops = append(ops, op)
	}

	return ops
}

// transactOperationCount is how many of Put, Update, Delete and ConditionCheck the item sets.
func transactOperationCount(item types.TransactWriteItem) int {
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
func validateTransactReturnValuesOnConditionCheckFailure(items []types.TransactWriteItem) error {
	for i, item := range items {
		var shape string

		var rv types.ReturnValuesOnConditionCheckFailure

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

		if err := core.ValidateTransactItemReturnValuesOnConditionCheckFailure(i, shape, aws.String(string(rv))); err != nil {
			return mapKnownError(err)
		}
	}

	return nil
}

func (fd *Client) runTransactDelete(del *types.Delete) (core.CancellationReason, bool, error) {
	if vErr := validateExpressionAttributes(mtypes.EmptyOf(del.ConditionExpression, mtypes.ConditionExpr),
		del.ExpressionAttributeNames, del.ExpressionAttributeValues, aws.ToString(del.ConditionExpression)); vErr != nil {
		return core.CancellationReason{}, false, vErr
	}

	table, tErr := fd.getTable(aws.ToString(del.TableName))
	if tErr != nil {
		return core.CancellationReason{}, false, mapKnownError(tErr)
	}

	if _, opErr := table.Delete(mapDynamoToTypesTransactDelete(del)); opErr != nil {
		return transactFailure(core.TransactItemDelete, opErr)
	}

	return core.CancellationReason{}, false, nil
}

func (fd *Client) runTransactConditionCheck(check *types.ConditionCheck) (core.CancellationReason, bool, error) {
	if vErr := validateExpressionAttributes(mtypes.EmptyOf(check.ConditionExpression, mtypes.ConditionExpr),
		check.ExpressionAttributeNames, check.ExpressionAttributeValues, aws.ToString(check.ConditionExpression)); vErr != nil {
		return core.CancellationReason{}, false, vErr
	}

	table, tErr := fd.getTable(aws.ToString(check.TableName))
	if tErr != nil {
		return core.CancellationReason{}, false, mapKnownError(tErr)
	}

	read, kErr := table.GetItem(mapDynamoToTypesMapItem(check.Key), nil, nil)
	if kErr != nil {
		return transactFailure(core.TransactItemConditionCheck, kErr)
	}

	stored := read.Stored

	matched, mErr := table.MatchConditionCheck(
		aws.ToString(check.ConditionExpression),
		check.ExpressionAttributeNames,
		mapDynamoToTypesMapItem(check.ExpressionAttributeValues),
		stored,
	)
	if mErr != nil {
		return core.CancellationReason{}, false, mapConditionCheckError(mErr)
	}

	if !matched {
		mode := string(check.ReturnValuesOnConditionCheckFailure)

		checkErr := core.ConditionalCheckFailed(&mode, stored)

		return transactFailure(core.TransactItemConditionCheck, checkErr)
	}

	return core.CancellationReason{}, false, nil
}

// transactFailure is the answer to a write item that failed with opErr: its cancellation reason, or
// the error of the whole request.
func transactFailure(kind core.TransactItemKind, opErr error) (core.CancellationReason, bool, error) {
	if reason, ok := core.TransactItemReason(kind, opErr); ok {
		return reason, true, nil
	}

	return core.CancellationReason{}, false, mapKnownError(opErr)
}

// newTransactionCanceledError is the TransactionCanceledException for the items that failed.
func newTransactionCanceledError(cancel *core.TransactCancellation) error {
	reasons := cancel.Reasons()
	out := make([]types.CancellationReason, len(reasons))

	for i, r := range reasons {
		out[i] = types.CancellationReason{Code: aws.String(r.Code)}

		if r.Message != "" {
			out[i].Message = aws.String(r.Message)
		}

		if r.Item != nil {
			out[i].Item = mapTypesToDynamoMapItem(r.Item)
		}
	}

	return &types.TransactionCanceledException{
		Message:             aws.String(cancel.Message()),
		CancellationReasons: out,
	}
}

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
func withBatchWriteTableARNs(input *dynamodb.BatchWriteItemInput) *dynamodb.BatchWriteItemInput {
	if !namesATableARN(input.RequestItems) {
		return input
	}

	requests := make(map[string][]types.WriteRequest, len(input.RequestItems))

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
func validateBatchWriteLists(requestItems map[string][]types.WriteRequest) error {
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
func withTransactWriteTableARNs(input *dynamodb.TransactWriteItemsInput) *dynamodb.TransactWriteItemsInput {
	named := false

	for _, item := range input.TransactItems {
		for _, ref := range transactWriteOperationTables(item) {
			named = named || core.TableNameOf(ref) != ref
		}
	}

	if !named {
		return input
	}

	items := make([]types.TransactWriteItem, len(input.TransactItems))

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
func withTransactGetTableARNs(input *dynamodb.TransactGetItemsInput) *dynamodb.TransactGetItemsInput {
	named := false

	for _, item := range input.TransactItems {
		if item.Get != nil {
			named = named || core.TableNameOf(aws.ToString(item.Get.TableName)) != aws.ToString(item.Get.TableName)
		}
	}

	if !named {
		return input
	}

	items := make([]types.TransactGetItem, len(input.TransactItems))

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
// lookup of the table. A table ARN is checked as DynamoDB Local does (#348).
func checkTableName(name string) error {
	return mapKnownError(core.ValidateTableReference(name))
}

// getTable returns the named table. Callers must hold fd.mu.
func (fd *Client) getTable(tableName string) (*core.Table, error) {
	table, ok := fd.tables[tableName]
	if !ok {
		return nil, &types.ResourceNotFoundException{Message: aws.String("Cannot do operations on a non-existent table")}
	}

	return table, nil
}

// validateEmptyMaps is core.ValidateEmptyAttributeMaps: a names or values map sent as {} next to
// an expression, whatever its text (#336). The SDK's *string fields tell "" from absent here;
// core's inputs hold the text only. values is nil for an operation without them.
func validateEmptyMaps(names map[string]string, values map[string]types.AttributeValue, exprs ...*string) error {
	return mapKnownError(core.ValidateEmptyAttributeMaps(core.EmptyMap(names), core.EmptyMap(values), core.AnySent(exprs...)))
}

// validateExpressionKeys is core.ValidateExpressionKeys with the keys of the values of a request
// (see there for the order, UpdateItem and TransactGetItems). empty is the expressions the request
// sent as "".
func validateExpressionKeys(empty mtypes.ExpressionSet, exprNames map[string]string, exprValues map[string]types.AttributeValue, genericExpressions ...string) error {
	return mapKnownError(core.ValidateExpressionKeys(empty, exprNames, getKeysFromExpressionValues(exprValues), genericExpressions...))
}

// validateExpressionAttributes is core.ValidateExpressionAttributes: the pre-checks of the names
// and values of a request live once in the core (D2, D10).
func validateExpressionAttributes(empty mtypes.ExpressionSet, exprNames map[string]string, exprValues map[string]types.AttributeValue, genericExpressions ...string) error {
	return mapKnownError(core.ValidateExpressionAttributes(empty, exprNames, getKeysFromExpressionValues(exprValues), genericExpressions...))
}

// validateProjectionAttributes is core.ValidateProjectionAttributes: a ProjectionExpression has no
// operators to count.
func validateProjectionAttributes(empty mtypes.ExpressionSet, exprNames map[string]string, projection string) error {
	return mapKnownError(core.ValidateProjectionAttributes(empty, exprNames, projection))
}

func getKeysFromExpressionValues(m map[string]types.AttributeValue) []string {
	keys := make([]string, 0, len(m))

	for k := range m {
		keys = append(keys, k)
	}

	return keys
}

// orEmpty returns the empty input for a nil one, as every operation of the SDK
// client does, so a nil input is answered like an empty request.
func orEmpty[T any](input *T) *T {
	if input == nil {
		return new(T)
	}

	return input
}

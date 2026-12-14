package frontend

import (
	ddbtypes "github.com/aws/aws-sdk-go-v2/service/dynamodb/types"

	"github.com/truora/minidyn/core"
	"github.com/truora/minidyn/internal/sdkmap"
	"github.com/truora/minidyn/types"
)

// CreateTable is a CreateTable request in the types of minidyn.
type CreateTable struct {
	// Name is the name of the table, which a table ARN is not.
	Name string
	// Primary is the key schema, the capacity and the deletion protection of the table.
	Primary              *types.CreateTableInput
	AttributeDefinitions []*types.AttributeDefinition
	GSIs                 []*types.GlobalSecondaryIndex
	LSIs                 []*types.LocalSecondaryIndex
	// BillingMode is nil when the request sent none.
	BillingMode *string
}

// CreateTable creates a table and returns its description. A table whose name is taken is the SDK's
// ResourceInUseException. req and req.Primary must not be nil, which every caller guarantees: both
// front ends build them from the request, which aws-v2/client passes through orEmpty and server
// decoded.
func (e *Engine) CreateTable(req *CreateTable) (*types.TableDescription, error) {
	e.mu.Lock()
	defer e.mu.Unlock()

	if ferr := e.tableOnlyFailureErr(req.Name); ferr != nil {
		return nil, ferr
	}

	// the name is the first thing DynamoDB checks of the request, and an ARN is no name here
	if err := core.ValidateTableName(req.Name); err != nil {
		return nil, sdkmap.MapKnownError(err)
	}

	if _, ok := e.tables[req.Name]; ok {
		message := core.TableInUseMessage(req.Name)

		return nil, &ddbtypes.ResourceInUseException{Message: &message}
	}

	table := core.NewTable(req.Name)

	// DynamoDB reads the shape of the key schema before the attribute definitions
	if err := table.ValidateCreateKeySchema(req.Primary.KeySchema); err != nil {
		return nil, sdkmap.MapKnownError(err)
	}

	if err := table.SetCreateAttributeDefinitions(req.AttributeDefinitions); err != nil {
		return nil, sdkmap.MapKnownError(err)
	}

	table.BillingMode = req.BillingMode
	table.NativeInterpreter = e.nativeInterpreter
	table.UseNativeInterpreter = e.useNativeInterpreter
	table.LangInterpreter = e.langInterpreter
	table.IndexActivationDelay = e.indexActivationDelay

	if err := table.CreatePrimaryIndex(req.Primary); err != nil {
		return nil, sdkmap.MapKnownError(err)
	}

	if err := table.AddIndexes(req.GSIs, req.LSIs); err != nil {
		return nil, sdkmap.MapKnownError(err)
	}

	if err := table.ValidateCreate(req.Primary); err != nil {
		return nil, sdkmap.MapKnownError(err)
	}

	e.tables[req.Name] = table

	return table.Description(req.Name), nil
}

// UpdateTable applies metadata changes, including index updates, to the named table and returns its
// description. When the table rejects the update, the description comes back next to the error; an
// error that is found before that (a failure, an invalid or an unknown name) has no description. in
// must not be nil, which every caller guarantees: both front ends build it from the request, which
// aws-v2/client passes through orEmpty and server decoded.
func (e *Engine) UpdateTable(name *string, in *types.UpdateTableInput) (*types.TableDescription, error) {
	e.mu.Lock()
	defer e.mu.Unlock()

	tableName := nameOf(name)

	if ferr := e.tableOnlyFailureErr(tableName); ferr != nil {
		return nil, ferr
	}

	if err := e.checkTableName(name); err != nil {
		return nil, err
	}

	table, err := e.getTable(tableName)
	if err != nil {
		return nil, err
	}

	desc, err := table.UpdateTable(tableName, in)

	return desc, sdkmap.MapKnownError(err)
}

// DeleteTable removes a table and its data, and returns its description.
func (e *Engine) DeleteTable(name *string) (*types.TableDescription, error) {
	e.mu.Lock()
	defer e.mu.Unlock()

	tableName := nameOf(name)

	if ferr := e.tableOnlyFailureErr(tableName); ferr != nil {
		return nil, ferr
	}

	if err := e.checkTableName(name); err != nil {
		return nil, err
	}

	table, err := e.getTable(tableName)
	if err != nil {
		return nil, err
	}

	if err := table.CheckDeletable(); err != nil {
		return nil, sdkmap.MapKnownError(err)
	}

	desc := table.Description(tableName)

	table.ForgetNativeRegistrations()
	delete(e.tables, tableName)

	return desc, nil
}

// DescribeTable returns the description of the named table.
func (e *Engine) DescribeTable(name *string) (*types.TableDescription, error) {
	e.mu.Lock()
	defer e.mu.Unlock()

	tableName := nameOf(name)

	if ferr := e.tableOnlyFailureErr(tableName); ferr != nil {
		return nil, ferr
	}

	if err := e.checkTableName(name); err != nil {
		return nil, err
	}

	table, err := e.getTable(tableName)
	if err != nil {
		return nil, err
	}

	return table.Description(tableName), nil
}

// ListTables returns the table names in byte order, one page at a time, and the last name of the
// page when more tables remain.
func (e *Engine) ListTables(exclusiveStart *string, limit *int32) ([]string, *string, error) {
	e.mu.Lock()
	defer e.mu.Unlock()

	// ListTables names no table, so it fails under the global failure only (#300).
	if ferr := e.forceFailureErr; ferr != nil {
		return nil, nil, ferr
	}

	names, last, err := core.ListTableNames(e.tables, exclusiveStart, limit)
	if err != nil {
		return nil, nil, sdkmap.MapKnownError(err)
	}

	return names, last, nil
}

// ClearTable removes all data from a table, including its indexes.
func (e *Engine) ClearTable(name string) error {
	e.mu.Lock()
	defer e.mu.Unlock()

	table, err := e.getTable(name)
	if err != nil {
		return err
	}

	clearData(table)

	return nil
}

// ClearAllTables removes all data from every table and its indexes.
func (e *Engine) ClearAllTables() {
	e.mu.Lock()
	defer e.mu.Unlock()

	for _, table := range e.tables {
		clearData(table)
	}
}

// Reset removes all tables and their indexes, and forgets the ClientRequestTokens.
func (e *Engine) Reset() {
	e.mu.Lock()
	defer e.mu.Unlock()

	for name, table := range e.tables {
		table.ForgetNativeRegistrations()
		delete(e.tables, name)
	}

	e.tokens.Reset()
}

// clearData removes the data of a table and of its indexes.
func clearData(table *core.Table) {
	table.Clear()

	for _, index := range table.Indexes {
		index.Clear()
	}
}

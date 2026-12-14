package frontend

import (
	"errors"
	"fmt"
	"testing"

	ddbtypes "github.com/aws/aws-sdk-go-v2/service/dynamodb/types"
	"github.com/aws/smithy-go"
	"github.com/stretchr/testify/require"

	"github.com/truora/minidyn/core"
	"github.com/truora/minidyn/interpreter"
	"github.com/truora/minidyn/types"
)

// createRequest is the request that creates a pay per request table with a string hash key "id".
func createRequest(name string) *CreateTable {
	return &CreateTable{
		Name: name,
		Primary: &types.CreateTableInput{
			KeySchema: []*types.KeySchemaElement{{AttributeName: "id", KeyType: "HASH"}},
		},
		AttributeDefinitions: []*types.AttributeDefinition{{AttributeName: new("id"), AttributeType: new("S")}},
		BillingMode:          new("PAY_PER_REQUEST"),
	}
}

// requireError checks the code and the text a finished SDK error answers.
func requireError(t *testing.T, err error, code, message string) {
	t.Helper()

	apiErr, ok := errors.AsType[smithy.APIError](err)
	require.True(t, ok, "%T is an SDK error: %v", err, err)
	require.Equal(t, code, apiErr.ErrorCode())
	require.Contains(t, apiErr.ErrorMessage(), message)
}

// putItem stores an item with the string key id and the string attribute user, which the index
// by_user of createWithIndex has as its key: an item without it is not in that sparse index.
func putItem(t *testing.T, e *Engine, table, id string) {
	t.Helper()

	e.mu.Lock()
	defer e.mu.Unlock()

	tbl, err := e.getTable(table)
	require.NoError(t, err)

	_, err = tbl.Put(&types.PutItemInput{Item: map[string]*types.Item{"id": {S: new(id)}, "user": {S: new("u1")}}})
	require.NoError(t, err)
}

// indexCount is how many entries the index of the table holds, as a scan of the index reads them. It
// counts the entries, not the items the scan returns: an entry left behind by a clear that skipped
// the index points at an item that is gone, so the scan returns nothing for it and still reads it.
func indexCount(t *testing.T, e *Engine, table, index string) int {
	t.Helper()

	e.mu.Lock()
	defer e.mu.Unlock()

	tbl, err := e.getTable(table)
	require.NoError(t, err)

	res, err := tbl.SearchData(core.QueryInput{Index: index, Scan: true, ScanIndexForward: true})
	require.NoError(t, err)

	return int(res.ScannedCount)
}

// itemCount is how many items the table holds.
func itemCount(t *testing.T, e *Engine, table string) int {
	t.Helper()

	e.mu.Lock()
	defer e.mu.Unlock()

	tbl, err := e.getTable(table)
	require.NoError(t, err)

	return len(tbl.Data)
}

func TestCreateTableReturnsTheDescription(t *testing.T) {
	e := New(Options{})

	desc, err := e.CreateTable(createRequest("orders"))
	require.NoError(t, err)
	require.Equal(t, "orders", desc.TableName)
	require.Equal(t, "ACTIVE", desc.TableStatus)

	got, err := e.DescribeTable(new("orders"))
	require.NoError(t, err)
	require.Equal(t, desc, got)
}

func TestCreateTableErrors(t *testing.T) {
	e := New(Options{})

	_, err := e.CreateTable(createRequest("orders"))
	require.NoError(t, err)

	t.Run("a name that is taken is a ResourceInUseException", func(t *testing.T) {
		_, err := e.CreateTable(createRequest("orders"))

		inUse, ok := errors.AsType[*ddbtypes.ResourceInUseException](err)
		require.True(t, ok, "%T: %v", err, err)
		require.Contains(t, *inUse.Message, "Cannot create preexisting table")
	})

	t.Run("an invalid name is a finished validation error", func(t *testing.T) {
		_, err := e.CreateTable(createRequest("a"))
		requireError(t, err, "ValidationException", "Invalid table/index name")
	})

	t.Run("a table ARN is no name here", func(t *testing.T) {
		_, err := e.CreateTable(createRequest("arn:aws:dynamodb:us-east-1:123456789012:table/orders"))
		requireError(t, err, "ValidationException", "Invalid table/index name")
	})

	t.Run("a key schema without a hash key", func(t *testing.T) {
		req := createRequest("nokey")
		req.Primary.KeySchema = nil

		_, err := e.CreateTable(req)
		requireError(t, err, "ValidationException", "No defined key schema")

		_, err = e.DescribeTable(new("nokey"))
		requireError(t, err, "ResourceNotFoundException", "Cannot do operations on a non-existent table")
	})

	t.Run("a key that has no attribute definition", func(t *testing.T) {
		req := createRequest("nodefinition")
		req.AttributeDefinitions = nil

		_, err := e.CreateTable(req)
		requireError(t, err, "ValidationException", "No Attribute Schema Defined")
	})

	t.Run("an index that is not valid", func(t *testing.T) {
		req := createRequest("badindex")
		req.GSIs = []*types.GlobalSecondaryIndex{{
			IndexName:  new("by_other"),
			KeySchema:  []*types.KeySchemaElement{{AttributeName: "other", KeyType: "HASH"}},
			Projection: &types.Projection{ProjectionType: new("ALL")},
		}}

		_, err := e.CreateTable(req)
		requireError(t, err, "ValidationException", "Attribute other is not defined in AttributeDefinitions")
	})
}

func TestCreateTableKeepsTheBillingModeOfTheRequest(t *testing.T) {
	e := New(Options{})

	desc, err := e.CreateTable(createRequest("orders"))
	require.NoError(t, err)
	require.Equal(t, "PAY_PER_REQUEST", desc.BillingModeSummary.BillingMode)
}

// createWithIndex is createRequest with a global secondary index by_user on the string attribute user.
func createWithIndex(name string) *CreateTable {
	req := createRequest(name)
	req.AttributeDefinitions = append(req.AttributeDefinitions, &types.AttributeDefinition{AttributeName: new("user"), AttributeType: new("S")})
	req.GSIs = []*types.GlobalSecondaryIndex{{
		IndexName:  new("by_user"),
		KeySchema:  []*types.KeySchemaElement{{AttributeName: "user", KeyType: "HASH"}},
		Projection: &types.Projection{ProjectionType: new("ALL")},
	}}

	return req
}

func TestCreateTableWithAnIndexAndItsDescription(t *testing.T) {
	e := New(Options{})

	desc, err := e.CreateTable(createWithIndex("orders"))
	require.NoError(t, err)
	require.Len(t, desc.GlobalSecondaryIndexes, 1)
	require.Equal(t, "by_user", *desc.GlobalSecondaryIndexes[0].IndexName)
}

func TestUpdateTable(t *testing.T) {
	e := New(Options{})

	_, err := e.CreateTable(createRequest("orders"))
	require.NoError(t, err)

	t.Run("applies the change and describes the table", func(t *testing.T) {
		desc, err := e.UpdateTable(new("orders"), &types.UpdateTableInput{DeletionProtectionEnabled: new(true)})
		require.NoError(t, err)
		require.True(t, *desc.DeletionProtectionEnabled)
	})

	t.Run("a table that rejects the update comes back with its description", func(t *testing.T) {
		desc, err := e.UpdateTable(new("orders"), &types.UpdateTableInput{})
		requireError(t, err, "ValidationException", "Nothing to update")
		require.NotNil(t, desc, "the table answered, so there is a description next to the error")
		require.Equal(t, "orders", desc.TableName)
	})

	t.Run("an unknown table is a ResourceNotFoundException without a description", func(t *testing.T) {
		desc, err := e.UpdateTable(new("ghost"), &types.UpdateTableInput{DeletionProtectionEnabled: new(true)})
		requireError(t, err, "ResourceNotFoundException", "Cannot do operations on a non-existent table")
		require.Nil(t, desc)
	})

	t.Run("an invalid name is rejected before the lookup", func(t *testing.T) {
		desc, err := e.UpdateTable(new("a"), &types.UpdateTableInput{})
		requireError(t, err, "ValidationException", "Invalid table/index name")
		require.Nil(t, desc)
	})

	t.Run("a null name is not an empty one", func(t *testing.T) {
		_, err := e.UpdateTable(nil, &types.UpdateTableInput{})
		requireError(t, err, "ValidationException", "Member must not be null")

		_, err = e.UpdateTable(new(""), &types.UpdateTableInput{})
		requireError(t, err, "ValidationException", "Invalid table/index name")
	})
}

func TestDeleteTable(t *testing.T) {
	e := New(Options{})

	_, err := e.CreateTable(createRequest("orders"))
	require.NoError(t, err)

	t.Run("a table with deletion protection stays", func(t *testing.T) {
		_, err := e.UpdateTable(new("orders"), &types.UpdateTableInput{DeletionProtectionEnabled: new(true)})
		require.NoError(t, err)

		desc, err := e.DeleteTable(new("orders"))
		requireError(t, err, "ValidationException", "deletion protection")
		require.Nil(t, desc)

		_, err = e.DescribeTable(new("orders"))
		require.NoError(t, err)

		_, err = e.UpdateTable(new("orders"), &types.UpdateTableInput{DeletionProtectionEnabled: new(false)})
		require.NoError(t, err)
	})

	t.Run("removes the table and answers its description", func(t *testing.T) {
		desc, err := e.DeleteTable(new("orders"))
		require.NoError(t, err)
		require.Equal(t, "orders", desc.TableName)

		_, err = e.DescribeTable(new("orders"))
		requireError(t, err, "ResourceNotFoundException", "Cannot do operations on a non-existent table")
	})

	t.Run("an unknown table", func(t *testing.T) {
		_, err := e.DeleteTable(new("ghost"))
		requireError(t, err, "ResourceNotFoundException", "Cannot do operations on a non-existent table")
	})

	t.Run("an invalid or null name", func(t *testing.T) {
		_, err := e.DeleteTable(new("a"))
		requireError(t, err, "ValidationException", "Invalid table/index name")

		_, err = e.DeleteTable(nil)
		requireError(t, err, "ValidationException", "Member must not be null")
	})
}

func TestDeleteTableForgetsTheNativeRegistrationsOfTheTable(t *testing.T) {
	e := New(Options{})

	_, err := e.CreateTable(createRequest("orders"))
	require.NoError(t, err)

	native := e.Native()
	native.AddMatcher("orders", interpreter.ExpressionTypeConditional, "text", func(_, _ map[string]*types.Item) bool { return true })

	_, err = e.DeleteTable(new("orders"))
	require.NoError(t, err)

	_, err = e.CreateTable(createRequest("orders"))
	require.NoError(t, err)

	require.False(t, native.HasMatcher("orders", "text", interpreter.ExpressionTypeConditional), "a table that is created again starts without them")
}

// A DeleteTable that fails leaves the table, so it leaves what the native interpreter holds for it.
func TestAFailedDeleteTableKeepsTheNativeRegistrationsOfTheTable(t *testing.T) {
	register := func(t *testing.T) (*Engine, *interpreter.Native) {
		t.Helper()

		e := New(Options{})

		_, err := e.CreateTable(createRequest("orders"))
		require.NoError(t, err)

		native := e.Native()
		native.AddMatcher("orders", interpreter.ExpressionTypeConditional, "text", func(_, _ map[string]*types.Item) bool { return true })

		return e, native
	}

	t.Run("deletion protection", func(t *testing.T) {
		e, native := register(t)

		_, err := e.UpdateTable(new("orders"), &types.UpdateTableInput{DeletionProtectionEnabled: new(true)})
		require.NoError(t, err)

		_, err = e.DeleteTable(new("orders"))
		requireError(t, err, "ValidationException", "deletion protection")
		require.True(t, native.HasMatcher("orders", "text", interpreter.ExpressionTypeConditional))
	})

	t.Run("an emulated table failure", func(t *testing.T) {
		e, native := register(t)
		e.SetTableFailure("orders", "", errEmulated)

		_, err := e.DeleteTable(new("orders"))
		require.Equal(t, errEmulated, err)
		require.True(t, native.HasMatcher("orders", "text", interpreter.ExpressionTypeConditional))
	})
}

// A global failure stops the operations on items, not the operations on tables (#300): UpdateTable
// and DeleteTable apply under it, and ListTables, which names no table, fails.
func TestAGlobalFailureLetsUpdateTableAndDeleteTableApplyAndFailsListTables(t *testing.T) {
	e := New(Options{})

	_, err := e.CreateTable(createRequest("orders"))
	require.NoError(t, err)

	e.SetFailure(errEmulated)

	desc, err := e.UpdateTable(new("orders"), &types.UpdateTableInput{DeletionProtectionEnabled: new(true)})
	require.NoError(t, err)
	require.True(t, *desc.DeletionProtectionEnabled)

	_, err = e.UpdateTable(new("orders"), &types.UpdateTableInput{DeletionProtectionEnabled: new(false)})
	require.NoError(t, err)

	desc, err = e.DeleteTable(new("orders"))
	require.NoError(t, err)
	require.Equal(t, "orders", desc.TableName)

	names, last, err := e.ListTables(nil, new(int32(0)))
	require.Equal(t, errEmulated, err, "the failure comes before the check of the limit")
	require.Nil(t, names)
	require.Nil(t, last)
}

func TestCreateTableOfATableThatExistsHasTheWholeTextWithDetail(t *testing.T) {
	e := New(Options{})

	_, err := e.CreateTable(createRequest("orders"))
	require.NoError(t, err)

	_, err = e.CreateTable(createRequest("orders"))

	inUse, ok := errors.AsType[*ddbtypes.ResourceInUseException](err)
	require.True(t, ok, "%T: %v", err, err)
	require.Equal(t, "Cannot create preexisting table | table: orders", *inUse.Message)
}

func TestDescribeTableErrors(t *testing.T) {
	e := New(Options{})

	_, err := e.DescribeTable(new("ghost"))
	requireError(t, err, "ResourceNotFoundException", "Cannot do operations on a non-existent table")

	_, err = e.DescribeTable(new("a"))
	requireError(t, err, "ValidationException", "Invalid table/index name")

	_, err = e.DescribeTable(nil)
	requireError(t, err, "ValidationException", "Member must not be null")
}

func TestListTables(t *testing.T) {
	e := New(Options{})

	for _, name := range []string{"charlie", "alpha", "bravo"} {
		_, err := e.CreateTable(createRequest(name))
		require.NoError(t, err)
	}

	names, last, err := e.ListTables(nil, nil)
	require.NoError(t, err)
	require.Equal(t, []string{"alpha", "bravo", "charlie"}, names, "in byte order")
	require.Nil(t, last)

	names, last, err = e.ListTables(nil, new(int32(2)))
	require.NoError(t, err)
	require.Equal(t, []string{"alpha", "bravo"}, names)
	require.Equal(t, "bravo", *last)

	names, last, err = e.ListTables(last, new(int32(2)))
	require.NoError(t, err)
	require.Equal(t, []string{"charlie"}, names)
	require.Nil(t, last)

	_, _, err = e.ListTables(nil, new(int32(0)))
	requireError(t, err, "ValidationException", "Limit must be greater than or equal to 1")
}

func TestClearTableKeepsTheTableAndRemovesItsItems(t *testing.T) {
	e := New(Options{})

	for _, req := range []*CreateTable{createWithIndex("orders"), createRequest("users")} {
		_, err := e.CreateTable(req)
		require.NoError(t, err)

		putItem(t, e, req.Name, "1")
	}

	require.Equal(t, 1, indexCount(t, e, "orders", "by_user"), "the index holds the item before the clear")

	require.NoError(t, e.ClearTable("orders"))
	require.Zero(t, itemCount(t, e, "orders"))
	require.Zero(t, indexCount(t, e, "orders", "by_user"), "the index is cleared with the table")
	require.Equal(t, 1, itemCount(t, e, "users"), "another table keeps its items")

	_, err := e.DescribeTable(new("orders"))
	require.NoError(t, err, "the table stays")

	requireError(t, e.ClearTable("ghost"), "ResourceNotFoundException", "Cannot do operations on a non-existent table")
}

func TestClearAllTablesRemovesTheItemsOfEveryTable(t *testing.T) {
	e := New(Options{})

	for _, req := range []*CreateTable{createWithIndex("orders"), createRequest("users")} {
		_, err := e.CreateTable(req)
		require.NoError(t, err)

		putItem(t, e, req.Name, "1")
	}

	require.Equal(t, 1, indexCount(t, e, "orders", "by_user"), "the index holds the item before the clear")

	e.ClearAllTables()

	require.Zero(t, indexCount(t, e, "orders", "by_user"), "the index is cleared with the table")
	require.Zero(t, itemCount(t, e, "orders"))
	require.Zero(t, itemCount(t, e, "users"))

	names, _, err := e.ListTables(nil, nil)
	require.NoError(t, err)
	require.Len(t, names, 2)
}

func TestResetRemovesTheTablesAndTheTokens(t *testing.T) {
	e := New(Options{})

	_, err := e.CreateTable(createRequest("orders"))
	require.NoError(t, err)

	e.mu.Lock()
	e.tokens.Remember(new("token"), core.Fingerprint{})
	e.mu.Unlock()

	e.Reset()

	names, _, err := e.ListTables(nil, nil)
	require.NoError(t, err)
	require.Empty(t, names)

	e.mu.Lock()
	defer e.mu.Unlock()

	require.Zero(t, e.tokens.Len())
}

func TestResetForgetsTheNativeRegistrationsAndClearTableKeepsThem(t *testing.T) {
	e := New(Options{})

	_, err := e.CreateTable(createRequest("orders"))
	require.NoError(t, err)

	native := e.Native()
	native.AddMatcher("orders", interpreter.ExpressionTypeConditional, "text", func(_, _ map[string]*types.Item) bool { return true })

	require.NoError(t, e.ClearTable("orders"))
	require.True(t, native.HasMatcher("orders", "text", interpreter.ExpressionTypeConditional), "ClearTable removes items, not registrations")

	e.ClearAllTables()
	require.True(t, native.HasMatcher("orders", "text", interpreter.ExpressionTypeConditional), "neither does ClearAllTables")

	e.Reset()
	require.False(t, native.HasMatcher("orders", "text", interpreter.ExpressionTypeConditional), "Reset forgets them with the tables")
}

func TestTableOperationsCheckInOrder(t *testing.T) {
	t.Run("an emulated table failure comes before an invalid name", func(t *testing.T) {
		e := New(Options{})
		e.SetTableFailure("a", "", errEmulated)

		_, err := e.CreateTable(createRequest("a"))
		require.Equal(t, errEmulated, err)

		_, err = e.UpdateTable(new("a"), &types.UpdateTableInput{})
		require.Equal(t, errEmulated, err)

		_, err = e.DeleteTable(new("a"))
		require.Equal(t, errEmulated, err)

		_, err = e.DescribeTable(new("a"))
		require.Equal(t, errEmulated, err)
	})

	t.Run("the name check comes before the in-use check", func(t *testing.T) {
		e := New(Options{})

		// no request can create a table with an invalid name; the lock holder plants one
		e.mu.Lock()
		e.tables["a"] = core.NewTable("a")
		e.mu.Unlock()

		_, err := e.CreateTable(createRequest("a"))
		requireError(t, err, "ValidationException", "Invalid table/index name")
	})

	t.Run("ResourceInUseException comes before the key schema is validated", func(t *testing.T) {
		e := New(Options{})

		_, err := e.CreateTable(createRequest("orders"))
		require.NoError(t, err)

		req := createRequest("orders")
		req.Primary.KeySchema = nil
		req.AttributeDefinitions = nil

		_, err = e.CreateTable(req)
		_, ok := errors.AsType[*ddbtypes.ResourceInUseException](err)
		require.True(t, ok, "%T: %v", err, err)
	})

	t.Run("the key schema is validated before the attribute definitions", func(t *testing.T) {
		e := New(Options{})

		req := createRequest("orders")
		req.Primary.KeySchema = nil
		req.AttributeDefinitions = nil

		_, err := e.CreateTable(req)
		requireError(t, err, "ValidationException", "No defined key schema")
	})

	t.Run("a null name and an empty one look up the failure of the table named empty", func(t *testing.T) {
		e := New(Options{})
		e.SetTableFailure("", "", errEmulated)

		_, err := e.DescribeTable(nil)
		require.Equal(t, errEmulated, err, "a null name reads as the key \"\"")

		_, err = e.DescribeTable(new(""))
		require.Equal(t, errEmulated, err)

		e.SetTableFailure("", "", nil)

		_, err = e.DescribeTable(nil)
		requireError(t, err, "ValidationException", "Member must not be null")

		_, err = e.DescribeTable(new(""))
		requireError(t, err, "ValidationException", "Invalid table/index name")
	})
}

func TestATableARNReachesTheNameCheckUnresolved(t *testing.T) {
	e := New(Options{})

	_, err := e.CreateTable(createRequest("orders"))
	require.NoError(t, err)

	const wellFormed = "arn:aws:dynamodb:us-east-1:123456789012:table/orders"

	t.Run("a malformed ARN is DynamoDB Local's format error (#348)", func(t *testing.T) {
		for _, op := range []func(*string) error{
			func(n *string) error { _, err := e.DescribeTable(n); return err },
			func(n *string) error { _, err := e.DeleteTable(n); return err },
			func(n *string) error { _, err := e.UpdateTable(n, &types.UpdateTableInput{}); return err },
		} {
			requireError(t, op(new("arn:aws:dynamodb:us-east-1:table/orders")), "ValidationException", "Valid ARN format is")
		}
	})

	t.Run("a well-formed ARN passes the check and is looked up as the text it is, as before the move", func(t *testing.T) {
		_, err := e.DescribeTable(new(wellFormed))
		requireError(t, err, "ResourceNotFoundException", "Cannot do operations on a non-existent table")
	})

	t.Run("an ARN whose table name is not valid is the name error", func(t *testing.T) {
		_, err := e.DescribeTable(new("arn:aws:dynamodb:us-east-1:123456789012:table/a"))
		requireError(t, err, "ValidationException", "Invalid table/index name")
	})
}

// requireExactError checks the code and the whole text of a finished SDK error: the texts of the
// table and index validation are DynamoDB Local's, to the character.
func requireExactError(t *testing.T, err error, code, message string) {
	t.Helper()

	apiErr, ok := errors.AsType[smithy.APIError](err)
	require.True(t, ok, "%T is an SDK error: %v", err, err)
	require.Equal(t, code, apiErr.ErrorCode())
	require.Equal(t, message, apiErr.ErrorMessage())
}

const (
	noKeySchemaText = "No defined key schema.  A key schema containing at least a hash key must be defined for all tables"
	includeNeeds    = "If Projection type INCLUDE is specified, some non-key attributes to include in the projection " +
		"must be specified as well"
)

func schemaOf(names ...string) []*types.KeySchemaElement {
	keys := []*types.KeySchemaElement{{AttributeName: names[0], KeyType: "HASH"}}

	if len(names) > 1 {
		keys = append(keys, &types.KeySchemaElement{AttributeName: names[1], KeyType: "RANGE"})
	}

	return keys
}

func stringAttr(name string) *types.AttributeDefinition {
	return &types.AttributeDefinition{AttributeName: new(name), AttributeType: new("S")}
}

func projecting(kind string, names ...string) *types.Projection {
	p := &types.Projection{ProjectionType: new(kind)}

	for _, name := range names {
		p.NonKeyAttributes = append(p.NonKeyAttributes, new(name))
	}

	return p
}

// limitsRequest is a table with a string hash key pk and range key sk, globals global indexes on
// g0, g1... and locals local indexes on l0, l1..., each projecting everything.
func limitsRequest(globals, locals int) *CreateTable {
	req := &CreateTable{
		Name:                 "limits",
		Primary:              &types.CreateTableInput{KeySchema: schemaOf("pk", "sk")},
		AttributeDefinitions: []*types.AttributeDefinition{stringAttr("pk"), stringAttr("sk")},
		BillingMode:          new("PAY_PER_REQUEST"),
	}

	for i := range globals {
		attr := fmt.Sprintf("g%d", i)
		req.AttributeDefinitions = append(req.AttributeDefinitions, stringAttr(attr))
		req.GSIs = append(req.GSIs, &types.GlobalSecondaryIndex{
			IndexName: new("by-" + attr), KeySchema: schemaOf(attr), Projection: projecting("ALL"),
		})
	}

	for i := range locals {
		attr := fmt.Sprintf("l%d", i)
		req.AttributeDefinitions = append(req.AttributeDefinitions, stringAttr(attr))
		req.LSIs = append(req.LSIs, &types.LocalSecondaryIndex{
			IndexName: new("by-" + attr), KeySchema: schemaOf("pk", attr), Projection: projecting("ALL"),
		})
	}

	return req
}

// Each text below is asserted whole, as DynamoDB Local words it, with the detail the front ends
// put after the bar. Until the engine asserted them, only the tests of the front ends did.
func TestCreateTableRejectionsHaveTheExactTextOfDynamoDBLocal(t *testing.T) {
	const validation = "ValidationException"

	tests := []struct {
		name    string
		build   func() *CreateTable
		message string
	}{
		{"a GSI without a projection", func() *CreateTable {
			req := createRequest("tbl")
			req.GSIs = []*types.GlobalSecondaryIndex{{IndexName: new("by-id"), KeySchema: schemaOf("id")}}

			return req
		}, "Indexes must have a projection specified | index: by-id"},
		{"a GSI without a key schema", func() *CreateTable {
			req := createRequest("tbl")
			req.GSIs = []*types.GlobalSecondaryIndex{{IndexName: new("by-id"), Projection: projecting("ALL")}}

			return req
		}, noKeySchemaText + " | index: by-id"},
		{"two keys with the same name come before the attribute definitions", func() *CreateTable {
			req := createRequest("tbl")
			req.Primary.KeySchema = schemaOf("id", "id")
			req.AttributeDefinitions = []*types.AttributeDefinition{{AttributeType: new("S")}}

			return req
		}, "Two keys can not have the same name | table: tbl"},
		{"no attribute definitions", func() *CreateTable {
			req := createRequest("tbl")
			req.AttributeDefinitions = nil

			return req
		}, "No Attribute Schema Defined | table: tbl"},
		{"an empty list of global indexes", func() *CreateTable {
			req := createRequest("tbl")
			req.GSIs = []*types.GlobalSecondaryIndex{}

			return req
		}, "GSI list is empty/invalid | table: tbl"},
		{"an attribute definition without a type", func() *CreateTable {
			req := createRequest("tbl")
			req.AttributeDefinitions = []*types.AttributeDefinition{{AttributeName: new("id")}}

			return req
		}, "Invalid Attribute value. Must contain exactly one of the supported datatypes. | attribute: id; table: tbl"},
		{"a global index that projects names without INCLUDE", func() *CreateTable {
			req := limitsRequest(1, 0)
			req.GSIs[0].Projection = projecting("ALL", "a")

			return req
		}, "No attributes should be specified to be projected unless projection type is INCLUDE | index: by-g0"},
		{"a local index that projects names without INCLUDE", func() *CreateTable {
			req := limitsRequest(0, 1)
			req.LSIs[0].Projection = projecting("KEYS_ONLY", "a")

			return req
		}, "No attributes should be specified to be projected unless projection type is INCLUDE | index: by-l0"},
		{"INCLUDE without names", func() *CreateTable {
			req := limitsRequest(1, 0)
			req.GSIs[0].Projection = projecting("INCLUDE")

			return req
		}, includeNeeds + " | index: by-g0"},
		{"more projected names than the table allows", func() *CreateTable {
			req := limitsRequest(1, 0)

			names := make([]string, 101)
			for i := range names {
				names[i] = fmt.Sprintf("a%d", i)
			}

			req.GSIs[0].Projection = projecting("INCLUDE", names...)

			return req
		}, "No more than 20 attributes per table can be projected into Local Secondary Indices | index: by-g0; limit: 100"},
		{
			"six local indexes", func() *CreateTable { return limitsRequest(0, 6) },
			"Cannot have more than 5 local secondary indexes per table | table: limits",
		},
		{
			"twenty-one global indexes", func() *CreateTable { return limitsRequest(21, 0) },
			"GlobalSecondaryIndex count exceeds the per-table limit | table: limits",
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			e := New(Options{})

			req := tt.build()
			name := req.Name

			_, err := e.CreateTable(req)
			requireExactError(t, err, validation, tt.message)

			_, err = e.DescribeTable(&name)
			requireError(t, err, "ResourceNotFoundException", "Cannot do operations on a non-existent table")
		})
	}

	t.Run("the limits are met exactly: twenty global and five local indexes are fine", func(t *testing.T) {
		_, err := New(Options{}).CreateTable(limitsRequest(20, 5))
		require.NoError(t, err)
	})
}

func TestUpdateTableRejectionsHaveTheExactTextOfDynamoDBLocal(t *testing.T) {
	create := func(name string, keys []*types.KeySchemaElement, projection *types.Projection) *types.GlobalSecondaryIndexUpdate {
		action := &types.CreateGlobalSecondaryIndexAction{KeySchema: keys, Projection: projection}
		if name != "" {
			action.IndexName = new(name)
		}

		return &types.GlobalSecondaryIndexUpdate{Create: action}
	}

	all := projecting("ALL")
	idKeys := schemaOf("id")

	tests := []struct {
		name    string
		updates []*types.GlobalSecondaryIndexUpdate
		code    string
		message string
	}{
		{
			"a delete without a name",
			[]*types.GlobalSecondaryIndexUpdate{{Delete: &types.DeleteGlobalSecondaryIndexAction{}}},
			"ValidationException", "Invalid global secondary index name",
		},
		{
			"a create without a name",
			[]*types.GlobalSecondaryIndexUpdate{create("", idKeys, all)},
			"ValidationException", "Invalid global secondary index name",
		},
		{
			"an update without a name",
			[]*types.GlobalSecondaryIndexUpdate{{Update: &types.UpdateGlobalSecondaryIndexAction{}}},
			"ValidationException", "Invalid global secondary index name",
		},
		{
			"a create without a key schema",
			[]*types.GlobalSecondaryIndexUpdate{create("by-id", nil, all)},
			"ValidationException", noKeySchemaText + " | index: by-id",
		},
		{
			"a create without a projection",
			[]*types.GlobalSecondaryIndexUpdate{create("by-id", idKeys, nil)},
			"ValidationException", "Indexes must have a projection specified | index: by-id",
		},
		{
			"an update with no action",
			[]*types.GlobalSecondaryIndexUpdate{{}},
			"ValidationException", "Update global secondary index action is null",
		},
		{
			"two creates",
			[]*types.GlobalSecondaryIndexUpdate{create("by-a", idKeys, all), create("by-b", idKeys, all)},
			"LimitExceededException",
			"Subscriber limit exceeded: Only 1 online index can be created or deleted simultaneously per table | table: pokemons; changes: 2",
		},
		{
			"a create that projects names without INCLUDE",
			[]*types.GlobalSecondaryIndexUpdate{create("by-id", idKeys, projecting("ALL", "a"))},
			"ValidationException", "No attributes should be specified to be projected unless projection type is INCLUDE | index: by-id",
		},
		{
			"a create that projects names with KEYS_ONLY",
			[]*types.GlobalSecondaryIndexUpdate{create("by-id", idKeys, projecting("KEYS_ONLY", "a"))},
			"ValidationException", "No attributes should be specified to be projected unless projection type is INCLUDE | index: by-id",
		},
		{
			"a create with INCLUDE and no names",
			[]*types.GlobalSecondaryIndexUpdate{create("by-id", idKeys, projecting("INCLUDE"))},
			"ValidationException", includeNeeds + " | index: by-id",
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			e := New(Options{})

			_, err := e.CreateTable(createRequest("pokemons"))
			require.NoError(t, err)

			_, err = e.UpdateTable(new("pokemons"), &types.UpdateTableInput{
				AttributeDefinitions:        []*types.AttributeDefinition{stringAttr("id")},
				GlobalSecondaryIndexUpdates: tt.updates,
			})
			requireExactError(t, err, tt.code, tt.message)

			desc, err := e.DescribeTable(new("pokemons"))
			require.NoError(t, err)
			require.Empty(t, desc.GlobalSecondaryIndexes, "nothing was applied")
		})
	}

	t.Run("a create without attribute definitions of its own", func(t *testing.T) {
		e := New(Options{})

		_, err := e.CreateTable(createRequest("pokemons"))
		require.NoError(t, err)

		_, err = e.UpdateTable(new("pokemons"), &types.UpdateTableInput{
			GlobalSecondaryIndexUpdates: []*types.GlobalSecondaryIndexUpdate{create("by-type", schemaOf("type"), all)},
		})
		requireExactError(t, err, "ValidationException", "No Attribute Schema Defined | table: pokemons")
	})

	t.Run("the twenty-first global index is a LimitExceededException before its name", func(t *testing.T) {
		e := New(Options{})

		_, err := e.CreateTable(limitsRequest(19, 0))
		require.NoError(t, err)

		update := func(name string) error {
			_, err := e.UpdateTable(new("limits"), &types.UpdateTableInput{
				AttributeDefinitions:        []*types.AttributeDefinition{stringAttr("n1")},
				GlobalSecondaryIndexUpdates: []*types.GlobalSecondaryIndexUpdate{create(name, schemaOf("n1"), all)},
			})

			return err
		}

		require.NoError(t, update("by-n1"))

		const text = "Number of global secondary indexes exceeds per-table limit | table: limits; limit: 20"

		requireExactError(t, update("by-n2"), "LimitExceededException", text)
		requireExactError(t, update("ab"), "LimitExceededException", text)
	})
}

// A wrong-type value of the key of an index is rejected with DynamoDB Local's text, naming the
// index, the attribute and the two types (#213).
func TestPutItemRejectsAWrongTypeIndexKeyWithTheExactText(t *testing.T) {
	e := New(Options{})

	_, err := e.CreateTable(createWithIndex("orders"))
	require.NoError(t, err)

	item := func(user *types.Item) map[string]*types.Item {
		return map[string]*types.Item{"id": str("a"), "user": user}
	}

	_, err = put(e, types.PutItemInput{TableName: new("orders"), Item: item(&types.Item{N: new("1")})})
	requireExactError(t, err, "ValidationException",
		"One or more parameter values were invalid: Type mismatch for Index Key | index: by_user; attribute: user; expected: S; actual: N")

	_, err = put(e, types.PutItemInput{TableName: new("orders"), Item: item(&types.Item{NULL: new(true)})})
	requireExactError(t, err, "ValidationException",
		"Invalid attribute value type | index: by_user; attribute: user; expected: S; actual: NULL")
}

// The text of a table name that is not valid, and of an ARN that is not one, asserted whole: DynamoDB
// Local words them, with the double space and the missing one of "satisfyregular", and a front end
// only forwards them.
func TestATableNameAndAMalformedARNHaveTheExactTextOfDynamoDBLocal(t *testing.T) {
	const (
		validation  = "ValidationException"
		invalidName = "Invalid table/index name.  Table/index names must be between 3 and 255 characters long, " +
			"and may contain only the characters a-z, A-Z, 0-9, '_', '-', and '.'"
		malformedARN = "Valid ARN format is 'arn:<awsPartition>:<vendor>:<region>:<subscriber>:resourceType/resourceName', " +
			"where Resource name must have length less than or equal to 255, " +
			"Resource name must have length greater than or equal to 3, " +
			"Resource name must satisfyregular expression pattern: [a-zA-Z0-9_.-]+"
	)

	e := New(Options{})

	_, err := e.CreateTable(createRequest("ab"))
	requireExactError(t, err, validation, invalidName)

	_, err = e.DescribeTable(new("ab"))
	requireExactError(t, err, validation, invalidName)

	_, err = e.DeleteTable(new("a b"))
	requireExactError(t, err, validation, invalidName)

	_, err = e.DescribeTable(new("arn:aws:dynamodb:us-east-1:table/orders"))
	requireExactError(t, err, validation, malformedARN)

	_, _, err = e.ListTables(new("ab"), nil)
	requireExactError(t, err, validation, invalidName)
}

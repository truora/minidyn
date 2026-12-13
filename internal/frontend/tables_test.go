package frontend

import (
	"errors"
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

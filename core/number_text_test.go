package core

import (
	"testing"

	"github.com/stretchr/testify/require"
	"github.com/truora/minidyn/types"
)

func newNumberTextTable() *Table {
	table := NewTable(tableName)
	table.AttributesDef = map[string]string{"id": "N"}
	table.KeySchema = newKeySchema("id", "")

	return table
}

// onlyItem is the one item a table holds.
func onlyItem(t *testing.T, table *Table) map[string]*types.Item {
	t.Helper()
	require.Len(t, table.Data, 1)

	for _, item := range table.Data {
		return item
	}

	return nil
}

// A write stores a top-level number, a key included, and the members of a number set in the
// form DynamoDB stores them, as DynamoDB and DynamoDB Local do; numbers in a list or a map keep
// the text they were sent with, as in DynamoDB Local. The request's values are not changed.
func TestPutStoresTopLevelNumbersInCanonicalForm(t *testing.T) {
	table := newNumberTextTable()
	nested := &types.Item{L: []*types.Item{{N: new("1.0")}}}
	sent := map[string]*types.Item{
		"id":     {N: new("1.0")},
		"n":      {N: new("007")},
		"ns":     {NS: []*string{new("2.50"), new("1.0")}},
		"l":      nested,
		"s":      {S: new("007")},
		"m":      {M: map[string]*types.Item{"x": {N: new("2.50")}}},
		"normal": {N: new("5")},
	}
	normal := sent["normal"]

	_, err := table.Put(&types.PutItemInput{TableName: &table.Name, Item: sent})
	require.NoError(t, err)

	item := onlyItem(t, table)
	require.Equal(t, "1", types.StringValue(item["id"].N))
	require.Equal(t, "7", types.StringValue(item["n"].N))
	require.Equal(t, []*string{new("2.5"), new("1")}, item["ns"].NS)
	require.Same(t, nested, item["l"])
	require.Equal(t, "2.50", types.StringValue(item["m"].M["x"].N))
	require.Equal(t, "007", types.StringValue(item["s"].S))
	require.Same(t, normal, item["normal"])

	require.Equal(t, "1.0", types.StringValue(sent["id"].N))
	require.Equal(t, "007", types.StringValue(sent["n"].N))
	require.Equal(t, "2.50", types.StringValue(sent["ns"].NS[0]))
}

// The key of an item an update creates is stored in canonical form too.
func TestUpdateCreatesItemWithCanonicalKey(t *testing.T) {
	table := newNumberTextTable()
	key := map[string]*types.Item{"id": {N: new("2.0")}}

	_, err := table.Update(&types.UpdateItemInput{
		TableName:                 &table.Name,
		Key:                       key,
		UpdateExpression:          "SET v = :v",
		ExpressionAttributeValues: map[string]*types.Item{":v": {N: new("3.0")}},
	})
	require.NoError(t, err)

	item := onlyItem(t, table)
	require.Equal(t, "2", types.StringValue(item["id"].N))
	require.Equal(t, "3", types.StringValue(item["v"].N))
	require.Equal(t, "2.0", types.StringValue(key["id"].N))
}

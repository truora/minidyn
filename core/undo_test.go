package core

import (
	"slices"
	"testing"

	"github.com/aws/aws-sdk-go-v2/aws"
	"github.com/stretchr/testify/require"

	"github.com/truora/minidyn/types"
)

// undoState is a deep copy of what an Undo must put back: the data, the sorted keys and each
// index's sorted keys and refs.
type undoState struct {
	data       map[string]map[string]*types.Item
	sortedKeys []string
	indexes    map[string]struct {
		sortedKeys []string
		refs       map[string]string
	}
}

func captureUndoState(t *Table) undoState {
	s := undoState{
		data:       map[string]map[string]*types.Item{},
		sortedKeys: slices.Clone(t.SortedKeys),
		indexes: map[string]struct {
			sortedKeys []string
			refs       map[string]string
		}{},
	}

	for k, v := range t.Data {
		s.data[k] = deepCopyItemMap(v)
	}

	for name, idx := range t.Indexes {
		refs := map[string]string{}
		for k, v := range idx.refs {
			refs[k] = v
		}

		s.indexes[name] = struct {
			sortedKeys []string
			refs       map[string]string
		}{slices.Clone(idx.sortedKeys), refs}
	}

	return s
}

func undoTestTable(t *testing.T) *Table {
	t.Helper()

	table, err := createPokemonTable()
	require.NoError(t, err)

	table.AttributesDef["type"] = "S"

	byType := "by_type"
	all := "ALL"
	require.NoError(t, table.AddGlobalIndexes([]*types.GlobalSecondaryIndex{{
		IndexName: &byType,
		KeySchema: []*types.KeySchemaElement{{AttributeName: "type", KeyType: "HASH"}},
		Projection: &types.Projection{
			ProjectionType: &all,
		},
		ProvisionedThroughput: &types.ProvisionedThroughput{ReadCapacityUnits: 1, WriteCapacityUnits: 1},
	}}))

	return table
}

func undoPut(t *testing.T, table *Table, id, typ, name string) {
	t.Helper()

	_, err := table.Put(&types.PutItemInput{
		TableName: aws.String(tableName),
		Item:      createPokemon(pokemon{ID: id, Type: typ, Name: name}),
	})
	require.NoError(t, err)
}

func undoDelete(t *testing.T, table *Table, id, name string) {
	t.Helper()

	_, err := table.Delete(&types.DeleteItemInput{
		TableName: aws.String(tableName),
		Key:       map[string]*types.Item{"id": {S: aws.String(id)}, "name": {S: aws.String(name)}},
	})
	require.NoError(t, err)
}

func undoSetType(t *testing.T, table *Table, id, name, typ string) {
	t.Helper()

	_, err := table.Update(&types.UpdateItemInput{
		TableName:                 aws.String(tableName),
		Key:                       map[string]*types.Item{"id": {S: aws.String(id)}, "name": {S: aws.String(name)}},
		UpdateExpression:          "SET #t = :t",
		ExpressionAttributeNames:  map[string]string{"#t": "type"},
		ExpressionAttributeValues: map[string]*types.Item{":t": {S: aws.String(typ)}},
	})
	require.NoError(t, err)
}

func TestUndoRewindPutsBackWrittenKeys(t *testing.T) {
	c := require.New(t)
	table := undoTestTable(t)

	undoPut(t, table, "001", "grass", "Bulbasaur")
	undoPut(t, table, "007", "water", "Squirtle")
	before := captureUndoState(table)

	undo := NewUndo()
	undo.Watch(table)
	undo.Watch(table) // watching twice changes nothing

	undoPut(t, table, "004", "fire", "Charmander")      // absent before
	undoSetType(t, table, "001", "Bulbasaur", "poison") // moves its by_type entry
	undoDelete(t, table, "007", "Squirtle")             // present before

	c.Len(table.Data, 2)

	undo.Rewind()
	c.Equal(before, captureUndoState(table))

	// the table keeps its order and writes as any other
	undoPut(t, table, "004", "fire", "Charmander")
	c.Len(table.SortedKeys, 3)
	c.True(slices.IsSorted(table.SortedKeys))

	undo.Release()
}

func TestUndoKeyWrittenTwiceRecordsTheFirstState(t *testing.T) {
	c := require.New(t)
	table := undoTestTable(t)

	undoPut(t, table, "001", "grass", "Bulbasaur")
	before := captureUndoState(table)

	undo := NewUndo()
	undo.Watch(table)

	undoSetType(t, table, "001", "Bulbasaur", "poison")
	undoPut(t, table, "001", "bug", "Bulbasaur")
	undoDelete(t, table, "001", "Bulbasaur")
	undoPut(t, table, "001", "fire", "Bulbasaur")
	undoSetType(t, table, "001", "Bulbasaur", "ice")

	undo.Rewind()
	c.Equal(before, captureUndoState(table))
}

func TestUndoKeyAbsentBeforeEndsAbsent(t *testing.T) {
	c := require.New(t)
	table := undoTestTable(t)

	undoPut(t, table, "001", "grass", "Bulbasaur")
	before := captureUndoState(table)

	undo := NewUndo()
	undo.Watch(table)

	undoPut(t, table, "004", "fire", "Charmander")
	undoSetType(t, table, "004", "Charmander", "dragon")
	undoPut(t, table, "002", "grass", "Ivysaur")
	undoDelete(t, table, "002", "Ivysaur")

	undo.Rewind()
	c.Equal(before, captureUndoState(table))
	c.NotContains(table.Data, encS("004")+encS("Charmander"))
	c.NotContains(table.Data, encS("002")+encS("Ivysaur"))
}

// A transaction rewinds the tables when a second operation on an item shows up, keeps applying
// items, and rewinds them once more when it ends (#181, #414). What the table does between the
// two must be undone by the second rewind as well.
func TestUndoRewindTwice(t *testing.T) {
	c := require.New(t)
	table := undoTestTable(t)

	undoPut(t, table, "001", "grass", "Bulbasaur")
	before := captureUndoState(table)

	undo := NewUndo()
	undo.Watch(table)

	undoPut(t, table, "004", "fire", "Charmander")
	undoSetType(t, table, "001", "Bulbasaur", "poison")
	undo.Rewind()
	c.Equal(before, captureUndoState(table))

	undoPut(t, table, "007", "water", "Squirtle")
	undoDelete(t, table, "001", "Bulbasaur")
	undoPut(t, table, "004", "fire", "Charmander")

	undo.Rewind()
	c.Equal(before, captureUndoState(table))
}

func TestUndoWatchPanicsForATableAnotherUndoWatches(t *testing.T) {
	table := undoTestTable(t)

	first := NewUndo()
	first.Watch(table)
	first.Watch(table)

	require.PanicsWithValue(t, "core: table already watched by another transaction", func() {
		NewUndo().Watch(table)
	})

	first.Release()
	NewUndo().Watch(table)
}

func TestUndoReleaseStopsRecording(t *testing.T) {
	c := require.New(t)
	table := undoTestTable(t)

	undo := NewUndo()
	undo.Watch(table)
	undoPut(t, table, "001", "grass", "Bulbasaur")
	undo.Release()

	undoPut(t, table, "004", "fire", "Charmander")
	c.Nil(table.undo)

	// nothing is rewound after a release
	undo.Rewind()
	c.Len(table.Data, 2)
}

// What an Undo records depends on the items written, not on the size of the table.
func TestUndoRecordsOnlyWrittenKeys(t *testing.T) {
	c := require.New(t)
	table := undoTestTable(t)

	for _, id := range []string{"001", "002", "003", "004", "005"} {
		undoPut(t, table, id, "grass", "Mon"+id)
	}

	undo := NewUndo()
	undo.Watch(table)
	undoSetType(t, table, "003", "Mon003", "fire")

	c.Len(table.undo.entries, 1)
	c.Len(table.undo.seen, 1)
}

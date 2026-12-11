package core

import (
	"testing"

	"github.com/stretchr/testify/require"
	"github.com/truora/minidyn/types"
)

func newDeleteTestTable(t *testing.T) *Table {
	t.Helper()

	table := NewTable(tableName)
	table.AttributesDef = map[string]string{"id": "S"}
	table.KeySchema = newKeySchema("id", "")

	_, err := table.Put(&types.PutItemInput{
		TableName: &table.Name,
		Item:      map[string]*types.Item{"id": {S: new("025")}, "name": {S: new("Pikachu")}},
	})
	require.NoError(t, err)

	return table
}

func TestDeleteReturnValues(t *testing.T) {
	c := require.New(t)

	key := map[string]*types.Item{"id": {S: new("025")}}
	item := map[string]*types.Item{"id": {S: new("025")}, "name": {S: new("Pikachu")}}

	for _, rv := range []*string{nil, new(""), new("NONE")} {
		table := newDeleteTestTable(t)

		old, err := table.Delete(&types.DeleteItemInput{TableName: &table.Name, Key: key, ReturnValues: rv})
		c.NoError(err)
		c.Empty(old)
		c.Empty(table.Data)
	}

	table := newDeleteTestTable(t)

	old, err := table.Delete(&types.DeleteItemInput{TableName: &table.Name, Key: key, ReturnValues: new("ALL_OLD")})
	c.NoError(err)
	c.Equal(item, old)
	c.Empty(table.Data)

	old, err = table.Delete(&types.DeleteItemInput{TableName: &table.Name, Key: key, ReturnValues: new("ALL_OLD")})
	c.NoError(err)
	c.Empty(old)
}

func TestDeleteInvalidReturnValues(t *testing.T) {
	c := require.New(t)

	for _, rv := range []string{"ALL_NEW", "UPDATED_OLD", "UPDATED_NEW", "BOGUS"} {
		table := newDeleteTestTable(t)

		old, err := table.Delete(&types.DeleteItemInput{
			TableName:    &table.Name,
			Key:          map[string]*types.Item{"id": {S: new("025")}},
			ReturnValues: new(rv),
		})
		c.Error(err, rv)
		c.Nil(old)
		c.Contains(err.Error(), "Return values set to invalid value")
		c.Len(table.Data, 1)
	}
}

func TestDeleteInvalidReturnValuesWinsOverOtherFailures(t *testing.T) {
	c := require.New(t)
	table := newDeleteTestTable(t)

	// An invalid key and a failing condition must not mask the return values error.
	_, err := table.Delete(&types.DeleteItemInput{
		TableName:    &table.Name,
		Key:          map[string]*types.Item{"nope": {S: new("025")}},
		ReturnValues: new("ALL_NEW"),
	})
	c.ErrorContains(err, "Return values set to invalid value")

	_, err = table.Delete(&types.DeleteItemInput{
		TableName:                 &table.Name,
		Key:                       map[string]*types.Item{"id": {S: new("025")}},
		ConditionExpression:       new("#n = :n"),
		ExpressionAttributeNames:  map[string]*string{"#n": new("name")},
		ExpressionAttributeValues: map[string]*types.Item{":n": {S: new("Raichu")}},
		ReturnValues:              new("ALL_NEW"),
	})
	c.ErrorContains(err, "Return values set to invalid value")
	c.Len(table.Data, 1)
}

// A condition that matches item A must not let a delete of item B succeed, and B stays.
func TestDeleteConditionMatchingOnlyAnotherItemFails(t *testing.T) {
	c := require.New(t)
	table := newDeleteTestTable(t)

	_, err := table.Put(&types.PutItemInput{
		TableName: &table.Name,
		Item:      map[string]*types.Item{"id": {S: new("150")}, "name": {S: new("Mewtwo")}},
	})
	c.NoError(err)

	old, err := table.Delete(&types.DeleteItemInput{
		TableName:                 &table.Name,
		Key:                       map[string]*types.Item{"id": {S: new("150")}},
		ConditionExpression:       new("#n = :n"),
		ExpressionAttributeNames:  map[string]*string{"#n": new("name")},
		ExpressionAttributeValues: map[string]*types.Item{":n": {S: new("Pikachu")}},
	})

	var ccf *types.ConditionalCheckFailedException

	c.ErrorAs(err, &ccf)
	c.Nil(old)
	c.Len(table.Data, 2)

	storedKey, err := table.KeySchema.GetKey(table.AttributesDef, map[string]*types.Item{"id": {S: new("150")}})
	c.NoError(err)
	c.Equal("Mewtwo", *table.Data[storedKey]["name"].S)

	// The same condition deletes the item it matches.
	_, err = table.Delete(&types.DeleteItemInput{
		TableName:                 &table.Name,
		Key:                       map[string]*types.Item{"id": {S: new("025")}},
		ConditionExpression:       new("#n = :n"),
		ExpressionAttributeNames:  map[string]*string{"#n": new("name")},
		ExpressionAttributeValues: map[string]*types.Item{":n": {S: new("Pikachu")}},
	})
	c.NoError(err)
	c.Len(table.Data, 1)
}

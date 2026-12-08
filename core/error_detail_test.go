package core

import (
	"strconv"
	"testing"

	"github.com/stretchr/testify/require"
	"github.com/truora/minidyn/types"
)

// A failed condition names the table and the condition after DynamoDB's text (D4, #192).
func TestConditionalCheckFailedDetail(t *testing.T) {
	want := "The conditional request failed | table: " + tableName + "; condition: attribute_not_exists(id)"

	key := map[string]*types.Item{"id": {S: new("025")}}
	condition := "attribute_not_exists(id)"

	ops := map[string]func(table *Table) error{
		"Put": func(table *Table) error {
			_, err := table.Put(&types.PutItemInput{TableName: &table.Name, Item: key, ConditionExpression: &condition})

			return err
		},
		"Update": func(table *Table) error {
			_, err := table.Update(&types.UpdateItemInput{
				TableName:                 &table.Name,
				Key:                       key,
				UpdateExpression:          "SET n = :v",
				ExpressionAttributeValues: map[string]*types.Item{":v": {S: new("x")}},
				ConditionExpression:       &condition,
			})

			return err
		},
		"Delete": func(table *Table) error {
			_, err := table.Delete(&types.DeleteItemInput{TableName: &table.Name, Key: key, ConditionExpression: &condition})

			return err
		},
	}

	for name, op := range ops {
		t.Run(name, func(t *testing.T) {
			table := NewTable(tableName)
			table.AttributesDef = map[string]string{"id": "S"}
			table.KeySchema = keySchema{HashKey: "id"}

			_, err := table.Put(&types.PutItemInput{TableName: &table.Name, Item: key})
			require.NoError(t, err)

			err = op(table)

			var ccf *types.ConditionalCheckFailedException

			require.ErrorAs(t, err, &ccf)
			require.Equal(t, want, ccf.MessageText)
		})
	}
}

// The detail never reaches the per-item reasons of a transaction: they are DynamoDB's own output.
func TestConditionalCheckFailedDetailStaysOutOfTransactionReasons(t *testing.T) {
	ccf := &types.ConditionalCheckFailedException{MessageText: "The conditional request failed | table: t; condition: c"}

	reason, ok := TransactItemReason(TransactItemPut, ccf)
	require.True(t, ok)
	require.Equal(t, "The conditional request failed", reason.Message)
}

func duplicateTable(hash, rng string) *Table {
	table := NewTable("pokemons")
	table.KeySchema = keySchema{HashKey: hash, RangeKey: rng}

	return table
}

// A key or a table name that holds the separator does not move the cut of the strippers: what is
// left after the last " | " is DynamoDB's text.
func TestDetailValuesWithTheSeparatorKeepTheTextIntact(t *testing.T) {
	const text = "Transaction request cannot include multiple operations on one item"

	table := NewTable("a | b")
	table.KeySchema = keySchema{HashKey: "id"}

	dup := table.DuplicateTransactItemError(map[string]*types.Item{"id": {S: new("tenant | user")}})
	require.Equal(t, text+` | table: a \| b; key: id=tenant \| user`, dup.Message())
	require.Equal(t, text, CancellationReasonMessage(dup))

	missing := TableNotFoundError("x | y")
	require.Equal(t, "Cannot do operations on a non-existent table", CancellationReasonMessage(missing))

	shape := BatchWriteShapeError("x | y", 1)
	require.Equal(t, msgBatchWriteShape, CancellationReasonMessage(shape))
}

func TestErrorDetailBuilders(t *testing.T) {
	tests := []struct {
		name    string
		err     types.Error
		code    string
		message string
	}{
		{
			"TableNotFound", TableNotFoundError("pokemons"),
			"ResourceNotFoundException", "Cannot do operations on a non-existent table | table: pokemons",
		},
		{
			"DuplicateTransactItem", duplicateTable("id", "").DuplicateTransactItemError(map[string]*types.Item{"id": {S: new("025")}}),
			"ValidationException", "Transaction request cannot include multiple operations on one item | table: pokemons; key: id=025",
		},
		{
			"DuplicateTransactItemWithARangeKey",
			duplicateTable("id", "at").DuplicateTransactItemError(map[string]*types.Item{"id": {B: []byte("k")}, "at": {N: new("7")}}),
			"ValidationException", "Transaction request cannot include multiple operations on one item | table: pokemons; key: id=aw==, at=7",
		},
		{
			"BatchWriteShape", BatchWriteShapeError("pokemons", 3),
			"ValidationException",
			"Supplied AttributeValue has more than one datatypes set, must contain exactly one of the supported datatypes | table: pokemons; request: 3",
		},
		{
			"TooManyItems", TooManyItemsError("BatchWriteItem", 26, 25),
			"ValidationException", "Too many items requested for the BatchWriteItem call | count: 26; limit: 25",
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			require.Equal(t, tt.code, tt.err.Code())
			require.Equal(t, tt.message, tt.err.Message())
		})
	}

	require.Equal(t, "Cannot create preexisting table | table: pokemons", TableInUseMessage("pokemons"))
}

// The count of a BatchGetItem over the limit is the one of the whole request, not where it stopped.
func TestValidateBatchGetKeysTooManyDetail(t *testing.T) {
	keys := func(n int) []map[string]*types.Item {
		out := make([]map[string]*types.Item, n)
		for i := range out {
			out[i] = map[string]*types.Item{"id": {S: new("k" + strconv.Itoa(i))}}
		}

		return out
	}

	err := ValidateBatchGetKeys(map[string][]map[string]*types.Item{"a": keys(60), "b": keys(50)})

	var typed types.Error

	require.ErrorAs(t, err, &typed)
	require.Equal(t, "Too many items requested for the BatchGetItem call | count: 110; limit: 100", typed.Message())
}

// A batch write of a table that is not there names it.
func TestValidateBatchWriteMissingTableDetail(t *testing.T) {
	lookup := func(string) (*Table, bool) { return nil, false }

	err := ValidateBatchWrite(lookup, map[string][]WriteRequest{"ghosts": {{Put: map[string]*types.Item{"id": {S: new("1")}}}}})

	var typed types.Error

	require.ErrorAs(t, err, &typed)
	require.Equal(t, "Cannot do operations on a non-existent table | table: ghosts", typed.Message())
}

package core

import (
	"testing"

	"github.com/stretchr/testify/require"
	"github.com/truora/minidyn/types"
)

const (
	staticInvalidFunction = "Invalid function name; function: foo"
	staticSizeUse         = "The function is not allowed to be used this way in an expression; function: size"
	staticReserved        = "Attribute name is a reserved keyword; reserved keyword: "
)

// A function that is not one, a function used where it is not allowed and a reserved word at any
// step of a path are rejected before an item is read (#338): on an empty table, where no
// expression is ever evaluated, as on a full one, and in the order of the text.
func TestSearchDataRejectsStaticExpressionErrorsOnAnEmptyTable(t *testing.T) {
	vals := map[string]*types.Item{":v": {S: new("x")}, ":id": {S: new("p")}}

	tests := []struct {
		name string
		in   QueryInput
		want string
	}{
		{"ScanFilterFunction", QueryInput{Scan: true, FilterExpression: "foo(a)"}, "Invalid FilterExpression: " + staticInvalidFunction},
		{"ScanFilterSizeAsCondition", QueryInput{Scan: true, FilterExpression: "a = :v AND size(b)", ExpressionAttributeValues: vals}, "Invalid FilterExpression: " + staticSizeUse},
		{"ScanFilterNestedReserved", QueryInput{Scan: true, FilterExpression: "a.name = :v", ExpressionAttributeValues: vals}, "Invalid FilterExpression: " + staticReserved + "name"},
		{"ScanFilterUpdateFunction", QueryInput{Scan: true, FilterExpression: "if_not_exists(a, :v)", ExpressionAttributeValues: vals}, "Invalid FilterExpression: The function is not allowed in a condition expression; function: if_not_exists"},
		{"ScanFilterBeforeUndefinedValue", QueryInput{Scan: true, FilterExpression: "foo(a) AND b = :zz"}, "Invalid FilterExpression: " + staticInvalidFunction},
		{"ScanFilterRangeAfterFunction", QueryInput{Scan: true, FilterExpression: "foo(a) AND a[2147483648] = :v", ExpressionAttributeValues: vals}, "Invalid FilterExpression: " + staticInvalidFunction},
		{"ScanProjectionNestedReserved", QueryInput{Scan: true, ProjectionExpression: "a, b.status"}, "Invalid ProjectionExpression: " + staticReserved + "status"},
		{"QueryFilterFunction", QueryInput{KeyConditionExpression: "id = :id", FilterExpression: "contains(a, :v) = :v", ExpressionAttributeValues: vals}, "Invalid FilterExpression: The function is not allowed to be used this way in an expression; function: contains"},
		{"QueryProjectionNestedReserved", QueryInput{KeyConditionExpression: "id = :id", ProjectionExpression: "a[0].table", ExpressionAttributeValues: map[string]*types.Item{":id": vals[":id"]}}, "Invalid ProjectionExpression: " + staticReserved + "table"},
		{"QueryKeyConditionFunction", QueryInput{KeyConditionExpression: "id = :id AND foo(name)", ExpressionAttributeValues: map[string]*types.Item{":id": vals[":id"]}}, "Invalid KeyConditionExpression: " + staticInvalidFunction},
		{"QueryKeyConditionSizeAsCondition", QueryInput{KeyConditionExpression: "id = :id AND NOT size(#n)", Aliases: map[string]string{"#n": "name"}, ExpressionAttributeValues: map[string]*types.Item{":id": vals[":id"]}}, "Invalid KeyConditionExpression: " + staticSizeUse},
		{"QueryKeyConditionReservedBeforeSchema", QueryInput{KeyConditionExpression: "id = :id AND name = :v", ExpressionAttributeValues: vals}, "Invalid KeyConditionExpression: " + staticReserved + "name"},
		{"QueryKeyConditionNestedReservedBeforeNested", QueryInput{KeyConditionExpression: "id = :id AND a.name = :v", ExpressionAttributeValues: vals}, "Invalid KeyConditionExpression: " + staticReserved + "name"},
		{"QueryFilterBeforeKeyCondition", QueryInput{KeyConditionExpression: "id = :id AND foo(name)", FilterExpression: "size(a)", ExpressionAttributeValues: vals}, "Invalid FilterExpression: " + staticSizeUse},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			table, err := createPokemonTable()
			require.NoError(t, err)

			tt.in.ScanIndexForward = true
			tt.in.Aliases = mergeAliases(tt.in.Aliases, nil)

			_, err = table.SearchData(onlyUsedPlaceholders(tt.in))
			require.ErrorContains(t, err, tt.want)
			require.ErrorContains(t, err, "ValidationException")
		})
	}
}

func mergeAliases(a, b map[string]string) map[string]string {
	out := map[string]string{}

	for k, v := range a {
		out[k] = v
	}

	for k, v := range b {
		out[k] = v
	}

	return out
}

// A write rejects them in its update and condition expressions whether or not an item is stored
// and whatever the condition would do with it (#338).
func TestWritesRejectStaticExpressionErrorsWithoutAnItem(t *testing.T) {
	key := nkwItem
	vals := func() map[string]*types.Item { return nkwValues(":v") }

	cond := func(s string) *string { return &s }

	for _, withItem := range []bool{false, true} {
		t.Run(itemState(withItem), func(t *testing.T) {
			setup := func(t *testing.T) *Table {
				t.Helper()

				table, err := createPokemonTable()
				require.NoError(t, err)

				if withItem {
					_, err = table.Put(&types.PutItemInput{TableName: &table.Name, Item: key()})
					require.NoError(t, err)
				}

				return table
			}

			for text, want := range map[string]string{
				"attribute_not_exists(a) OR size(b)":     "ConditionExpression: " + staticSizeUse,
				"a = :v AND foo(b)":                      "ConditionExpression: " + staticInvalidFunction,
				"attribute_not_exists(a.b.name)":         "ConditionExpression: " + staticReserved + "name",
				"contains(a, :v) = :v":                   "ConditionExpression: The function is not allowed to be used this way in an expression; function: contains",
				"attribute_not_exists(a) OR NOT size(b)": "ConditionExpression: " + staticSizeUse,
			} {
				table := setup(t)

				_, err := table.Put(&types.PutItemInput{TableName: &table.Name, Item: key(), ConditionExpression: cond(text), ExpressionAttributeValues: vals()})
				requireWriteValidationError(t, err, "Invalid "+want)

				_, err = table.Delete(&types.DeleteItemInput{TableName: &table.Name, Key: key(), ConditionExpression: cond(text), ExpressionAttributeValues: vals()})
				requireWriteValidationError(t, err, "Invalid "+want)

				_, err = table.Update(&types.UpdateItemInput{
					TableName: &table.Name, Key: key(), UpdateExpression: "SET zz = :v", ConditionExpression: cond(text), ExpressionAttributeValues: vals(),
				})
				requireWriteValidationError(t, err, "Invalid "+want)

				_, err = table.MatchConditionCheck(text, nil, vals(), key())
				require.Error(t, err)
				require.Contains(t, err.Error(), want)
			}

			table := setup(t)

			for text, want := range map[string]string{
				"SET zz = foo(:v)":                             staticInvalidFunction,
				"SET zz = list_append(a, :v) + :v":             "The function is not allowed to be used this way in an expression; function: list_append",
				"SET zz = size(a)":                             "The function is not allowed in an update expression; function: size",
				"REMOVE a.status":                              staticReserved + "status",
				"SET zz = :v, a.name = :v":                     staticReserved + "name",
				"SET zz = if_not_exists(zy, :v) ADD a.type :v": staticReserved + "type",
			} {
				_, err := table.Update(&types.UpdateItemInput{
					TableName: &table.Name, Key: key(), UpdateExpression: text, ExpressionAttributeValues: vals(),
				})
				requireWriteValidationError(t, err, "Invalid UpdateExpression: "+want)
			}

			// the update comes before the condition, each in full
			_, err := table.Update(&types.UpdateItemInput{
				TableName: &table.Name, Key: key(), UpdateExpression: "SET zz = foo(:v)", ConditionExpression: cond("a = = :v"), ExpressionAttributeValues: vals(),
			})
			requireWriteValidationError(t, err, "Invalid UpdateExpression: "+staticInvalidFunction)
		})
	}
}

// A GetItem and a BatchGetItem check the projection before the item, with the reserved words at
// every step of a path (#338).
func TestReadsRejectReservedWordsInProjectionPaths(t *testing.T) {
	table, err := createPokemonTable()
	require.NoError(t, err)

	_, err = table.GetItem(nkwItem(), "a, b[1].timestamp", nil)
	require.EqualError(t, err, "ValidationException: Invalid ProjectionExpression: "+staticReserved+"timestamp")

	_, err = table.BatchGetItem([]map[string]*types.Item{nkwItem()}, "a.NAME", nil)
	require.EqualError(t, err, "ValidationException: Invalid ProjectionExpression: "+staticReserved+"NAME")
}

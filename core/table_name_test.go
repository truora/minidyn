package core

import (
	"strings"
	"testing"

	"github.com/stretchr/testify/require"
	"github.com/truora/minidyn/types"
)

// The cases of this file pin the validation of table names (#342, #356) in the text and the
// order of DynamoDB Local: 3 to 255 characters among a-z, A-Z, 0-9, '_', '-' and '.', checked
// in CreateTable, ListTables and every operation that takes a table.

const arnOfTable = "arn:aws:dynamodb:us-east-1:123456789012:table/orders"

func TestValidateTableName(t *testing.T) {
	for _, name := range []string{"abc", "A_b-c.9", "...", strings.Repeat("a", 255)} {
		require.NoError(t, ValidateTableName(name), name)
	}

	for _, name := range []string{"", "a", "ab", "a b", "a/b", "a:b", "a#b", "nén", "ab\n", strings.Repeat("a", 256), arnOfTable} {
		requireValidation(t, ValidateTableName(name), "ValidationException", msgInvalidIndexName)
	}
}

// A table ARN names a table in every operation but CreateTable and ListTables: DynamoDB Local
// reads it as the table it names, so the format check leaves it to the lookup (#348).
func TestValidateTableReference(t *testing.T) {
	for _, name := range []string{"abc", "A_b-c.9", strings.Repeat("a", 255), arnOfTable, "arn:aws:dynamodb:us-east-1:123456789012:table/a"} {
		require.NoError(t, ValidateTableReference(name), name)
	}

	for _, name := range []string{"", "a", "ab", "a b", "a/b", "a:b", "nén", strings.Repeat("a", 256), "ARN:x"} {
		requireValidation(t, ValidateTableReference(name), "ValidationException", msgInvalidIndexName)
	}
}

func TestListTableNamesValidatesTheStartName(t *testing.T) {
	tables := map[string]*Table{"abc": nil}
	limit := func(n int32) *int32 { return &n }

	for _, name := range []string{"", "a", "a b", arnOfTable} {
		_, _, err := ListTableNames(tables, new(name), nil)
		requireValidation(t, err, "ValidationException", msgInvalidIndexName)
	}

	// no start name is not an empty one
	names, _, err := ListTableNames(tables, nil, nil)
	require.NoError(t, err)
	require.Equal(t, []string{"abc"}, names)

	// Limit comes first
	_, _, err = ListTableNames(tables, new("a"), limit(0))
	requireValidation(t, err, "ValidationException", "Limit must be greater than or equal to 1")
}

func TestValidateBatchWriteValidatesTableNames(t *testing.T) {
	pokemons, err := createPokemonTable()
	require.NoError(t, err)

	lookup := func(name string) (*Table, bool) { return pokemons, name == "pokemons" }
	valid := WriteRequest{Put: map[string]*types.Item{"id": {S: new("1")}, "name": {S: new("a")}}}
	emptyItem := WriteRequest{Put: map[string]*types.Item{}}
	badNumber := WriteRequest{Put: map[string]*types.Item{"id": {N: new("abc")}}}

	tests := []struct {
		name string
		reqs map[string][]WriteRequest
		want string
	}{
		{"BadName", map[string][]WriteRequest{"x": {valid}}, msgInvalidIndexName},
		{"BadNameBeforeMissingTable", map[string][]WriteRequest{"zzz": {valid}, "x": {valid}}, msgInvalidIndexName},
		{"BadNameBeforeInvalidRequestOfATable", map[string][]WriteRequest{"pokemons": {emptyItem}, "x": {valid}}, msgInvalidIndexName},
		{"BadNameBeforeItsRequests", map[string][]WriteRequest{"x": {emptyItem}}, msgInvalidIndexName},
		{"EmptyListFirst", map[string][]WriteRequest{"x": {valid}, "zzz": {}}, "The batch write request list for a table cannot be null or empty: zzz"},
		{"NumbersFirst", map[string][]WriteRequest{"x": {badNumber}}, "A value provided cannot be converted into a number"},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			var typed types.Error

			require.ErrorAs(t, ValidateBatchWrite(lookup, tt.reqs), &typed)
			require.Equal(t, "ValidationException", typed.Code())
			require.Contains(t, typed.Message(), tt.want)
		})
	}

	// a table ARN is looked up like any name
	var typed types.Error

	require.ErrorAs(t, ValidateBatchWrite(lookup, map[string][]WriteRequest{arnOfTable: {valid}}), &typed)
	require.Equal(t, "ResourceNotFoundException", typed.Code())
}

func TestValidateBatchGetKeysValidatesTableNames(t *testing.T) {
	key := func(id string) map[string]*types.Item { return map[string]*types.Item{"id": {S: new(id)}} }
	keys := func(k ...map[string]*types.Item) []map[string]*types.Item { return k }

	tests := []struct {
		name string
		reqs map[string][]map[string]*types.Item
		want string
	}{
		{"BadName", map[string][]map[string]*types.Item{"x": keys(key("a"))}, msgInvalidIndexName},
		{"BadNameAmongTables", map[string][]map[string]*types.Item{"zzz": keys(key("a")), "x": keys(key("a"))}, msgInvalidIndexName},
		{"EmptyKeysFirst", map[string][]map[string]*types.Item{"x": keys(key("a")), "zzz": {}}, "The list of keys in RequestItems for BatchGetItem is required: zzz has empty list"},
		{"DuplicateKeysFirst", map[string][]map[string]*types.Item{"x": keys(key("a"), key("a"))}, msgBatchDuplicateKeys},
		{"NumbersFirst", map[string][]map[string]*types.Item{"x": keys(map[string]*types.Item{"id": {N: new("abc")}})}, "A value provided cannot be converted into a number"},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			var typed types.Error

			require.ErrorAs(t, ValidateBatchGetKeys(tt.reqs), &typed)
			require.Equal(t, "ValidationException", typed.Code())
			require.Contains(t, typed.Message(), tt.want)
		})
	}

	require.NoError(t, ValidateBatchGetKeys(map[string][]map[string]*types.Item{arnOfTable: keys(key("a"))}))
}

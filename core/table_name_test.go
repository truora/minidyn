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

// A table ARN names a table in every operation but CreateTable and ListTables (#348). minidyn
// accepts any region and any non-empty account in "arn:aws:dynamodb:<region>:<account>:table/<name>",
// as it has neither to compare them with, and checks the name inside as any other (#470).
func TestValidateTableReference(t *testing.T) {
	for _, name := range []string{
		"abc", "A_b-c.9", strings.Repeat("a", 255), arnOfTable,
		"arn:aws:dynamodb:us-east-1:123456789012:table/a.b-c_9",
		"arn:aws:dynamodb:us-east-1:000000000000:table/abc", "arn:aws:dynamodb:a b:c/d:table/abc",
		"arn:aws:dynamodb:us-east-1:123456789012:table/" + strings.Repeat("a", 255),
	} {
		require.NoError(t, ValidateTableReference(name), name)
	}

	for _, name := range []string{"", "a", "ab", "a b", "a/b", "a:b", "nén", strings.Repeat("a", 256), "ARN:x", " arn:aws:dynamodb:us-east-1:123456789012:table/abc"} {
		requireValidation(t, ValidateTableReference(name), "ValidationException", msgInvalidIndexName)
	}

	// the name inside an ARN is checked like a name
	for _, name := range []string{
		"arn:aws:dynamodb:us-east-1:123456789012:table/", "arn:aws:dynamodb:us-east-1:123456789012:table/ab",
		"arn:aws:dynamodb:us-east-1:123456789012:table/a b", "arn:aws:dynamodb:us-east-1:123456789012:table/abc ",
		"arn:aws:dynamodb:us-east-1:123456789012:table/abc/backup/x", "arn:aws:dynamodb:us-east-1:123456789012:table/nén",
		"arn:aws:dynamodb:us-east-1:123456789012:table//abc",
		"arn:aws:dynamodb:us-east-1:123456789012:table/" + strings.Repeat("a", 256),
	} {
		requireValidation(t, ValidateTableReference(name), "ValidationException", msgInvalidIndexName)
	}

	// anything else that starts with "arn:" is not an ARN of a table
	for _, name := range []string{
		"arn:", "arn:foo", "arn:aws-iso:dynamodb:us-east-1:123456789012:table/abc",
		"arn:aws-cn:dynamodb::123456789012:table/abc", "arn:aws-cn:dynamodb:us-east-1::table/abc",
		"arn:aws:s3:us-east-1:123456789012:table/abc", "arn:aws:DynamoDB:us-east-1:123456789012:table/abc",
		"arn:aws:dynamodb:us-east-1:123456789012:index/abc", "arn:aws:dynamodb:us-east-1:123456789012:TABLE/abc",
		"arn:aws:dynamodb:us-east-1:123456789012:abc", "arn:aws:dynamodb:us-east-1:123456789012",
		"arn:aws:dynamodb:us-east-1:123456789012:table", "arn:aws:dynamodb:us-east-1:123456789012:table/abc:def",
		"arn:aws:dynamodb:a:b:c:table/abc", "arn:aws:dynamodb:us-east-1:123456789012:a/b/abc",
	} {
		requireValidation(t, ValidateTableReference(name), "ValidationException", msgInvalidTableARN)
	}
}

func TestTableNameOf(t *testing.T) {
	for name, want := range map[string]string{
		"orders":   "orders",
		"":         "",
		"a b":      "a b",
		arnOfTable: "orders",
		// refused references are left as written, for the check to report
		"arn:aws:dynamodb::1:table/abc":              "arn:aws:dynamodb::1:table/abc",
		"arn:aws:dynamodb:::table/abc":               "arn:aws:dynamodb:::table/abc",
		"arn:aws:dynamodb:r::table/abc":              "arn:aws:dynamodb:r::table/abc",
		"arn:aws-cn:dynamodb:r:1:table/abc":          "arn:aws-cn:dynamodb:r:1:table/abc",
		"arn:aws:dynamodb:r:1:table/abc/index/by-g":  "arn:aws:dynamodb:r:1:table/abc/index/by-g",
		"arn:aws:dynamodb:r:1:table/abc/stream/2026": "arn:aws:dynamodb:r:1:table/abc/stream/2026",
		"arn:aws:dynamodb:r:1:table/ab":              "ab", // the name is checked where the table is, not here
		"arn:aws:dynamodb:r:1:table/a b":             "a b",
		"arn:aws:dynamodb:r:1:table/":                "",
		"arn:foo":                                    "arn:foo", // not an ARN of a table: left for the check to report
		"arn:aws:dynamodb:r:1:index/abc":             "arn:aws:dynamodb:r:1:index/abc",
		"arn:aws:dynamodb:r:1:table/a:bc":            "arn:aws:dynamodb:r:1:table/a:bc",
		"ARN:aws:dynamodb:r:1:table/abc":             "ARN:aws:dynamodb:r:1:table/abc",
	} {
		require.Equal(t, want, TableNameOf(name), name)
	}
}

// What real DynamoDB refuses in a table ARN without knowing the caller's region or account (#470,
// records R2TableARNRegionAccount and TxnTableARN).
func TestValidateTableReferenceRefusesARNsAsRealDynamoDB(t *testing.T) {
	const (
		format = "Valid ARN format is 'arn:<awsPartition>:<vendor>:<region>:<subscriber>:resourceType/resourceName', " +
			"where Resource name must have length less than or equal to 255, Resource name must have length greater than or equal to 3, " +
			"Resource name must satisfy regular expression pattern: [a-zA-Z0-9_.-]+"
		partition  = "Invalid AWS partition"
		subscriber = "Invalid subscriber ID"
	)

	for ref, constraint := range map[string]string{
		"arn:aws-cn:dynamodb:cn-north-1:111122223333:table/orders":                            partition,
		"arn:aws-us-gov:dynamodb:us-east-2:111122223333:table/orders":                         partition,
		"arn:aws:dynamodb:us-east-2::table/orders":                                            subscriber,
		"arn:aws:dynamodb::111122223333:table/orders":                                         format,
		"arn:aws:dynamodb:::table/orders":                                                     format,
		"arn:aws:dynamodb:us-east-2:111122223333:table/orders/index/ix1":                      format,
		"arn:aws:dynamodb:us-east-2:111122223333:table/orders/stream/2026-12-10T18:06:57.222": format,
	} {
		full := func(path string) string {
			return "1 validation error detected: Value '" + ref + "' at '" + path + "' failed to satisfy constraint: " + constraint
		}

		requireValidation(t, ValidateTableReference(ref), "ValidationException", full("tableName"))
		requireValidation(t, ValidateTransactTableARN(ref, 1, "put"), "ValidationException", full("transactItems.2.member.put.tableName"))
	}

	// anything else is not for ValidateTransactTableARN to report
	for _, ref := range []string{"orders", "a", "arn:foo", arnOfTable, "arn:aws:dynamodb:r:1:table/ab", "arn:aws:s3:r:1:table/abc"} {
		require.NoError(t, ValidateTransactTableARN(ref, 0, "get"), ref)
	}
}

// ResolveTableReference is the check of an operation and the name it goes on with.
func TestResolveTableReference(t *testing.T) {
	name, err := ResolveTableReference(arnOfTable)
	require.NoError(t, err)
	require.Equal(t, "orders", name)

	name, err = ResolveTableReference("orders")
	require.NoError(t, err)
	require.Equal(t, "orders", name)

	// an error comes with no name, whichever the check that failed
	for ref, message := range map[string]string{
		"arn:aws:dynamodb:us-east-1:123456789012:table/ab": msgInvalidIndexName,
		"arn:foo": msgInvalidTableARN,
		"ab":      msgInvalidIndexName,
	} {
		name, err = ResolveTableReference(ref)
		requireValidation(t, err, "ValidationException", message)
		require.Empty(t, name, ref)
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
	requireValidation(t, err, "ValidationException", "Limit must be greater than or equal to 1 | limit: 0")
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
		{"NumbersFirst", map[string][]WriteRequest{"x": {badNumber}}, "The parameter cannot be converted to a numeric value: abc"},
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
		{"NumbersFirst", map[string][]map[string]*types.Item{"x": keys(map[string]*types.Item{"id": {N: new("abc")}})}, "The parameter cannot be converted to a numeric value: abc"},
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

// An entry of a BatchWriteItem without requests is rejected by the reference it was written with,
// the first in byte order.
func TestValidateBatchWriteLists(t *testing.T) {
	require.NoError(t, ValidateBatchWriteLists(map[string]int{"orders": 1, arnOfTable: 2}))

	err := ValidateBatchWriteLists(map[string]int{"orders": 0, arnOfTable: 0})
	requireValidation(t, err, "ValidationException", "The batch write request list for a table cannot be null or empty: "+arnOfTable)
}

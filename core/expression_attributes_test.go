package core

import (
	"errors"
	"strings"
	"testing"

	"github.com/stretchr/testify/require"
	"github.com/truora/minidyn/types"
)

func requireAttrValidation(t *testing.T, err error, message string) {
	t.Helper()

	require.Error(t, err)

	coreErr, ok := errors.AsType[types.Error](err)
	require.True(t, ok)
	require.Equal(t, "ValidationException", coreErr.Code())
	require.Equal(t, message, coreErr.Message())
}

// DynamoDB Local quotes the offending key: Syntax error; key: "#invalid-name".
func TestValidateExpressionKeysQuotesKey(t *testing.T) {
	require.NoError(t, validateExpressionKeys(0, map[string]string{"#ok": "x"}, nil, "a"))

	requireAttrValidation(t, validateExpressionKeys(0, map[string]string{"#ok": "x", "#invalid-name": "x"}, nil, "a"),
		"ExpressionAttributeNames contains invalid key: Syntax error; key: \"#invalid-name\"")

	requireAttrValidation(t, validateExpressionKeys(0, nil, []string{":invalid-value"}, "a"),
		"ExpressionAttributeValues contains invalid key: Syntax error; key: \":invalid-value\"")
}

// The empty key has DynamoDB Local's text, with the key in the detail, and comes first: it is the
// lowest. A key over 255 bytes says its size in the names' text only (#362, #140).
func TestValidateExpressionKeysEmptyAndTooLong(t *testing.T) {
	requireAttrValidation(t, validateExpressionKeys(0, map[string]string{"#a-b": "x", "": "x"}, nil, "a"),
		"ExpressionAttributeNames contains invalid key: The expression attribute map contains an empty key; | key: \"\"")

	requireAttrValidation(t, validateExpressionKeys(0, nil, []string{""}, "a"),
		"ExpressionAttributeValues contains invalid key: The expression attribute map contains an empty key; | key: \"\"")

	longName := "#" + strings.Repeat("a", 255)
	requireAttrValidation(t, validateExpressionKeys(0, map[string]string{longName: "x"}, nil, "a"),
		"ExpressionAttributeNames contains invalid key: The expression attribute map contains a key that is too long; size of key: 256 | size: 256; limit: 255")

	longValue := ":" + strings.Repeat("a", 255)
	requireAttrValidation(t, validateExpressionKeys(0, nil, []string{longValue}, "a"),
		"ExpressionAttributeValues contains invalid key: The expression attribute map contains a key that is too long; | size: 256; limit: 255")

	require.NoError(t, validateExpressionKeys(0, map[string]string{"#" + strings.Repeat("a", 254): "x"}, nil, "a"))
}

func TestValidateExpressionKeysOrder(t *testing.T) {
	names := map[string]string{"#b": "b", "#a": "a"}

	// No expression: names first, then values, with the keys sorted in the detail.
	requireAttrValidation(t, validateExpressionKeys(0, names, []string{":v"}),
		"ExpressionAttributeNames can only be specified when using expressions | keys: {#a, #b}")
	requireAttrValidation(t, validateExpressionKeys(0, nil, []string{":w", ""}),
		"ExpressionAttributeValues can only be specified when using expressions | keys: {\"\", :w}")

	// A blank text is an expression, so the keys are checked instead.
	requireAttrValidation(t, validateExpressionKeys(0, map[string]string{"bad": "x"}, nil, " "),
		"ExpressionAttributeNames contains invalid key: Syntax error; key: \"bad\"")

	// Names' keys before values' keys.
	requireAttrValidation(t, validateExpressionKeys(0, map[string]string{"bad": "x"}, []string{"bad"}, "a = :v"),
		"ExpressionAttributeNames contains invalid key: Syntax error; key: \"bad\"")

	require.NoError(t, validateExpressionKeys(0, nil, nil))
	require.NoError(t, validateExpressionKeys(0, names, []string{":v"}, "#a = :v"))
}

// An expression sent as "" is an expression, as a text of whitespace is: the names and values are
// not rejected for having none, their keys are checked (#336).
func TestValidateExpressionKeysSentEmpty(t *testing.T) {
	names := map[string]string{"#a": "a"}

	requireAttrValidation(t, validateExpressionKeys(0, names, nil, ""),
		"ExpressionAttributeNames can only be specified when using expressions | keys: {#a}")
	require.NoError(t, validateExpressionKeys(types.ConditionExpr, names, nil, ""))
	requireAttrValidation(t, validateExpressionKeys(types.ProjectionExpr, map[string]string{"bad": "x"}, nil, ""),
		"ExpressionAttributeNames contains invalid key: Syntax error; key: \"bad\"")
}

// A read reports the problems of its projection ahead of an unused name: the keys of the names, the
// entries of the names, the size, the syntax, an undeclared name, a reserved word, a list index and
// paths that overlap or conflict (#435, #446).
func TestValidateReadProjectionReportsUnusedNamesLast(t *testing.T) {
	unused := map[string]string{"#u": "u"}

	for _, projection := range []string{
		"a, a", "a.b, a", "a, b, a", "a[0], a.b", "a.b, a[0]", "a, a,", "a b", "name", "a.name", "a, #x", "a[01]", "a[2147483648]",
		" ", strings.Repeat("a", 4097),
	} {
		_, err := ValidateReadProjection(&projection, unused)
		require.Error(t, err, projection)
		require.NotContains(t, err.Error(), MsgUnusedNames, projection)
	}

	// An expression sent as "" is the error of its syntax step, not an unused name.
	_, err := ValidateReadProjection(new(""), unused)
	require.Error(t, err)
	require.NotContains(t, err.Error(), MsgUnusedNames)

	_, err = ValidateReadProjection(new("a"), map[string]string{"#a": ""})
	require.Error(t, err)
	require.NotContains(t, err.Error(), MsgUnusedNames)

	_, err = ValidateReadProjection(new("a"), map[string]string{"u": "u"})
	requireAttrValidation(t, err, "ExpressionAttributeNames contains invalid key: Syntax error; key: \"u\"")
}

// A projection with no problem of its own gets the names it does not use, in order of the lowest
// key, whatever the operator limits (#387); a name it uses, or no names at all, are fine.
func TestValidateReadProjectionUnusedNames(t *testing.T) {
	checked, err := ValidateReadProjection(nil, nil)
	require.NoError(t, err)
	require.Nil(t, checked)

	_, err = ValidateReadProjection(new("#a, b"), map[string]string{"#a": "a"})
	require.NoError(t, err)

	for _, projection := range []string{"b", "a, b", "a.b, a.c", "a[0], a[1]", "a[0].b, a[1].c"} {
		_, err = ValidateReadProjection(&projection, map[string]string{"#a": "a"})
		requireAttrValidation(t, err,
			"Value provided in ExpressionAttributeNames unused in expressions: keys: {#a} | keys: #a")
	}

	_, err = ValidateReadProjection(new("#u, b"), map[string]string{"#z": "z", "#a": "a", "#u": "u"})
	requireAttrValidation(t, err,
		"Value provided in ExpressionAttributeNames unused in expressions: keys: {#a, #z} | keys: #a, #z")

	// Only the sent one: the same names with no expression at all are an error of their own.
	_, err = ValidateReadProjection(nil, map[string]string{"#u": "x"})
	requireAttrValidation(t, err, "ExpressionAttributeNames can only be specified when using expressions | keys: {#u}")
}

// A BatchGetItem checks all its entries in passes (#446): names with no projection first, in any
// entry (ValidateBatchGetNamesNeedProjection); then, in ReadBatchGet, pass 1, each table and its
// keys; pass 2, entry by entry, names sent as {}, the keys of the names, the projection and its
// unused names. A bad key or a missing table of a later entry comes ahead of the projection of an
// earlier one.
func TestReadBatchGetChecksEntriesInPasses(t *testing.T) {
	table := newDeleteTestTable(t)
	good := []map[string]*types.Item{{"id": {S: new("a")}}}
	bad := []map[string]*types.Item{{"id": {N: new("1")}}}
	unused := map[string]string{"#u": "u"}

	// "found" is the table, any other name is missing
	lookup := func(name string) (*Table, error) {
		if name != "found" {
			return nil, TableNotFoundError(name)
		}

		return table, nil
	}

	unusedFirst := BatchGetEntry{Table: "found", Keys: good, Projection: new("a"), Names: unused}
	syntaxFirst := BatchGetEntry{Table: "found", Keys: good, Projection: new("a,")}
	emptyFirst := BatchGetEntry{Table: "found", Keys: good, Projection: new("a"), Names: map[string]string{}}

	for _, first := range []BatchGetEntry{unusedFirst, syntaxFirst, emptyFirst} {
		err := ReadBatchGet([]BatchGetEntry{first, {Table: "found", Keys: bad, Projection: new("a")}}, lookup)
		require.Error(t, err)
		require.Contains(t, err.Error(), "Type mismatch for key")

		err = ReadBatchGet([]BatchGetEntry{first, {Table: "zzz", Keys: good}}, lookup)
		require.Error(t, err)
		require.Contains(t, err.Error(), "non-existent table")
	}

	// names with no projection are checked before the batch, in any entry, and ReadBatchGet leaves
	// them to its caller
	noProjection := []BatchGetEntry{{Table: "found", Keys: bad}, {Table: "found", Keys: good, Names: unused}}
	requireAttrValidation(t, ValidateBatchGetNamesNeedProjection(noProjection),
		"ExpressionAttributeNames can only be specified when using expressions | keys: {#u}")
	require.NoError(t, ValidateBatchGetNamesNeedProjection([]BatchGetEntry{unusedFirst, syntaxFirst, emptyFirst}))

	// names sent as {} are in the second pass, entry by entry: after the unused name of an earlier
	// entry, ahead of the projection of their own
	err := ReadBatchGet([]BatchGetEntry{unusedFirst, {Table: "found", Keys: good, Projection: new("a"), Names: map[string]string{}}}, lookup)
	requireAttrValidation(t, err, "Value provided in ExpressionAttributeNames unused in expressions: keys: {#u} | keys: #u")

	err = ReadBatchGet([]BatchGetEntry{{Table: "found", Keys: good, Projection: new("a,"), Names: map[string]string{}}}, lookup)
	requireAttrValidation(t, err, "ExpressionAttributeNames must not be empty")

	err = ReadBatchGet([]BatchGetEntry{unusedFirst, {Table: "found", Keys: good, Projection: new("a,")}}, lookup)
	requireAttrValidation(t, err, "Value provided in ExpressionAttributeNames unused in expressions: keys: {#u} | keys: #u")

	entries := []BatchGetEntry{{Table: "found", Keys: good}, {Table: "found", Keys: good, Projection: new("id")}}
	require.NoError(t, ReadBatchGet(entries, lookup))
	require.Empty(t, entries[0].Read[0].Projected)
	require.Empty(t, entries[1].Read[0].Projected)
}

// batchGetOne is a BatchGetItem of one entry on table, for the tests of a table's reads.
func batchGetOne(table *Table, keys []map[string]*types.Item, projection *string, aliases map[string]string) ([]ReadItem, error) {
	entries := []BatchGetEntry{{Table: table.Name, Keys: keys, Projection: projection, Names: aliases}}

	if err := ValidateBatchGetNamesNeedProjection(entries); err != nil {
		return nil, err
	}

	if err := ReadBatchGet(entries, func(string) (*Table, error) { return table, nil }); err != nil {
		return nil, err
	}

	return entries[0].Read, nil
}

// A BatchGetItem reports the problems of every key of its table ahead of the keys of the names, the
// projection and the names it does not use (#446), and GetItem the other way round.
func TestBatchGetItemReportsKeysBeforeUnusedNames(t *testing.T) {
	table := newDeleteTestTable(t)
	good := map[string]*types.Item{"id": {S: new("a")}}
	bad := map[string]*types.Item{"id": {N: new("1")}}
	unused := map[string]string{"#u": "u"}

	_, err := batchGetOne(table, []map[string]*types.Item{good, bad}, new("a"), unused)
	require.Error(t, err)
	require.NotContains(t, err.Error(), MsgUnusedNames)

	_, err = batchGetOne(table, []map[string]*types.Item{good}, new("a"), map[string]string{"u": "u"})
	requireAttrValidation(t, err, "ExpressionAttributeNames contains invalid key: Syntax error; key: \"u\"")

	_, err = batchGetOne(table, []map[string]*types.Item{good}, new("a, a"), unused)
	require.Error(t, err)
	require.NotContains(t, err.Error(), MsgUnusedNames)

	_, err = batchGetOne(table, []map[string]*types.Item{good}, new("a"), unused)
	requireAttrValidation(t, err, "Value provided in ExpressionAttributeNames unused in expressions: keys: {#u} | keys: #u")

	_, err = table.GetItem(bad, new("a"), unused)
	requireAttrValidation(t, err, "Value provided in ExpressionAttributeNames unused in expressions: keys: {#u} | keys: #u")
}

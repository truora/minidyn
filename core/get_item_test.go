package core

import (
	"strconv"
	"strings"
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/truora/minidyn/types"
)

func TestTableGetItem(t *testing.T) {
	table, err := createPokemonTable()
	require.NoError(t, err)

	item := createPokemon(pokemon{ID: "001", Type: "grass", Name: "Bulbasaur"})
	_, err = table.Put(&types.PutItemInput{Item: item, TableName: &table.Name})
	require.NoError(t, err)

	key := primaryKeyFromPokemonItem(item)

	t.Run("returns the stored item and the projection", func(t *testing.T) {
		got, err := table.GetItem(key, nil, nil)
		require.NoError(t, err)
		require.Equal(t, item, got.Stored)
		require.Equal(t, item, got.Projected)

		got, err = table.GetItem(key, new("#n, id"), map[string]string{"#n": "name"})
		require.NoError(t, err)
		require.Equal(t, item, got.Stored)
		require.Equal(t, map[string]*types.Item{"id": item["id"], "name": item["name"]}, got.Projected)
	})

	t.Run("a missing item is empty", func(t *testing.T) {
		missing := map[string]*types.Item{"id": {S: new("404")}, "name": {S: new("x")}}

		got, err := table.GetItem(missing, new("id"), nil)
		require.NoError(t, err)
		require.Empty(t, got.Stored)
		require.Empty(t, got.Projected)
	})

	const (
		syntaxMsg     = "Invalid ProjectionExpression: "
		undeclaredMsg = "Invalid ProjectionExpression: An expression attribute name used in the document path is not defined; attribute name: #x"
	)

	// D3: DynamoDB reports the projection before the key, whatever is wrong with the key.
	keys := map[string]map[string]*types.Item{
		"empty key value":   {"id": {S: new("a")}, "name": emptyS()},
		"missing range key": {"id": {S: new("a")}},
		"key type mismatch": {"id": {S: new("a")}, "name": nItem("1")},
		"extra attribute":   {"id": {S: new("a")}, "name": {S: new("b")}, "x": {S: new("y")}},
	}

	for name, badKey := range keys {
		t.Run("projection before the key: "+name, func(t *testing.T) {
			_, err := table.GetItem(badKey, new("#x"), nil)
			requireValidationError(t, err, undeclaredMsg)

			_, err = table.GetItem(badKey, new("id,,"), nil)
			require.ErrorContains(t, err, "ValidationException: "+syntaxMsg)

			_, err = table.GetItem(badKey, new("id"), nil)
			require.Error(t, err)
			require.NotContains(t, err.Error(), syntaxMsg)
		})
	}

	t.Run("key errors", func(t *testing.T) {
		_, err := table.GetItem(keys["empty key value"], nil, nil)
		requireValidationError(t, err, emptyStringKeyMsg+" Key: name")

		_, err = table.GetItem(keys["missing range key"], nil, nil)
		require.ErrorContains(t, err, "ValidationException: "+wrongKeyCountMsg)
	})
}

func requireValidationError(t *testing.T, err error, msg string) {
	t.Helper()

	var tErr types.Error

	require.ErrorAs(t, err, &tErr)
	require.Equal(t, "ValidationException", tErr.Code())
	require.Equal(t, msg, tErr.Message())
}

// DynamoDB validates every key of a table in a BatchGetItem before the ProjectionExpression, the
// opposite of GetItem, and checks the projection once per table.
func TestTableBatchGetItem(t *testing.T) {
	table, err := createPokemonTable()
	require.NoError(t, err)

	item := createPokemon(pokemon{ID: "001", Type: "grass", Name: "Bulbasaur"})
	_, err = table.Put(&types.PutItemInput{Item: item, TableName: &table.Name})
	require.NoError(t, err)

	okKey := primaryKeyFromPokemonItem(item)
	missing := map[string]*types.Item{"id": {S: new("404")}, "name": {S: new("x")}}

	const (
		syntaxMsg     = "Invalid ProjectionExpression: "
		undeclaredMsg = "Invalid ProjectionExpression: An expression attribute name used in the document path is not defined; attribute name: #x"
	)

	t.Run("one entry per key, in order", func(t *testing.T) {
		got, err := batchGetOne(table, []map[string]*types.Item{missing, okKey}, new("#n"), map[string]string{"#n": "name"})
		require.NoError(t, err)
		require.Len(t, got, 2)
		require.Empty(t, got[0].Stored)
		require.Empty(t, got[0].Projected)
		require.Equal(t, item, got[1].Stored)
		require.Equal(t, map[string]*types.Item{"name": item["name"]}, got[1].Projected)
	})

	t.Run("no projection", func(t *testing.T) {
		got, err := batchGetOne(table, []map[string]*types.Item{okKey}, nil, nil)
		require.NoError(t, err)
		require.Equal(t, item, got[0].Projected)
	})

	badKeys := map[string]struct {
		key map[string]*types.Item
		msg string
	}{
		"empty key value":   {map[string]*types.Item{"id": {S: new("a")}, "name": emptyS()}, emptyStringKeyMsg + " Key: name"},
		"missing range key": {map[string]*types.Item{"id": {S: new("a")}}, wrongKeyCountMsg},
	}

	for name, tt := range badKeys {
		t.Run("key before projection: "+name, func(t *testing.T) {
			for _, expr := range []string{"#x", "id,,"} {
				_, err := batchGetOne(table, []map[string]*types.Item{tt.key}, &expr, nil)
				require.ErrorContains(t, err, "ValidationException: "+tt.msg)
			}
		})

		t.Run("second key bad: "+name, func(t *testing.T) {
			for _, expr := range []string{"#x", "id,,"} {
				_, err := batchGetOne(table, []map[string]*types.Item{okKey, tt.key}, &expr, nil)
				require.ErrorContains(t, err, "ValidationException: "+tt.msg)
			}
		})
	}

	t.Run("valid keys still check the projection", func(t *testing.T) {
		keys := []map[string]*types.Item{okKey, missing}

		_, err := batchGetOne(table, keys, new("#x"), nil)
		requireValidationError(t, err, undeclaredMsg)

		_, err = batchGetOne(table, keys, new("id,,"), nil)
		require.ErrorContains(t, err, "ValidationException: "+syntaxMsg)
	})
}

func listIndexTable(t *testing.T) (*Table, map[string]*types.Item) {
	t.Helper()

	table, err := createPokemonTable()
	require.NoError(t, err)

	item := createPokemon(pokemon{ID: "001", Type: "grass", Name: "Bulbasaur"})
	item["l"] = &types.Item{L: []*types.Item{{S: new("a")}, {S: new("b")}, {S: new("c")}}}

	_, err = table.Put(&types.PutItemInput{Item: item, TableName: &table.Name})
	require.NoError(t, err)

	return table, primaryKeyFromPokemonItem(item)
}

// A projection of a list element returns a list with only the selected elements; before #262 it
// held a nil element for the ones skipped, which the front ends could not encode.
func TestTableGetItemListElementProjection(t *testing.T) {
	table, key := listIndexTable(t)

	str := func(v string) *types.Item { return &types.Item{S: &v} }

	tests := map[string]struct {
		projection string
		want       map[string]*types.Item
	}{
		"element":       {"l[1]", map[string]*types.Item{"l": {L: []*types.Item{str("b")}}}},
		"in list order": {"l[2], l[0]", map[string]*types.Item{"l": {L: []*types.Item{str("a"), str("c")}}}},
		"past the end":  {"l[5]", map[string]*types.Item{}},
		"missing list":  {"nope[1]", map[string]*types.Item{}},
	}

	for name, tt := range tests {
		t.Run(name, func(t *testing.T) {
			got, err := table.GetItem(key, &tt.projection, nil)
			require.NoError(t, err)
			require.Equal(t, tt.want, got.Projected)

			batch, err := batchGetOne(table, []map[string]*types.Item{key}, &tt.projection, nil)
			require.NoError(t, err)
			require.Len(t, batch, 1)
			require.Equal(t, tt.want, batch[0].Projected)
		})
	}
}

// DynamoDB checks the keys of a BatchGetItem before it looks at any key or projection, and
// compares them as the request spells them (#246): a duplicate is reported even when the key is
// invalid, equal numbers spelled differently are not duplicates, and neither are the same keys of
// two tables.
func TestValidateBatchGetKeys(t *testing.T) {
	s := func(v string) *types.Item { return &types.Item{S: &v} }
	n := func(v string) *types.Item { return &types.Item{N: &v} }
	key := func(id, name string, extra ...string) map[string]*types.Item {
		m := map[string]*types.Item{"id": s(id), "name": s(name)}
		for i := 0; i+1 < len(extra); i += 2 {
			m[extra[i]] = s(extra[i+1])
		}

		return m
	}
	nkey := func(v string) map[string]*types.Item { return map[string]*types.Item{"id": n(v)} }
	ekey := func() map[string]*types.Item { return map[string]*types.Item{"id": {SS: []*string{}}} }
	keys := func(k ...map[string]*types.Item) []map[string]*types.Item { return k }
	many := func(count int) []map[string]*types.Item {
		out := make([]map[string]*types.Item, count)
		for i := range out {
			out[i] = key("a", strconv.Itoa(i))
		}

		return out
	}

	const (
		dupMsg   = "Provided list of item keys contains duplicates"
		limitMsg = "Too many items requested for the BatchGetItem call"

		numMsg       = "The parameter cannot be converted to a numeric value: abc"
		precisionMsg = "DynamoDB only supports precision up to 38 digits"
		overflowMsg  = "Number overflow. Attempting to store a number with magnitude larger than supported range"
		emptySetMsg  = "One or more parameter values were invalid: An string set  may not be empty"
		emptyMsg     = "Empty attribute name"
	)

	// an empty attribute name, beside the key or inside one of its values (#344)
	emptyKey := func() map[string]*types.Item { return key("a", "b", "", "x") }
	nestedEmpty := func() map[string]*types.Item {
		m := key("a", "b")
		m["z"] = &types.Item{M: map[string]*types.Item{"": s("x")}}

		return m
	}

	type reqs = map[string][]map[string]*types.Item

	tests := []struct {
		name    string
		reqs    reqs
		message string
	}{
		{"valid", reqs{"tbl": keys(key("1", "a"), key("1", "b")), "other": keys(key("1", "a"))}, ""},
		{"duplicate", reqs{"tbl": keys(key("1", "a"), key("1", "a"))}, dupMsg},
		{"not adjacent", reqs{"tbl": keys(key("1", "a"), key("2", "a"), key("1", "a"))}, dupMsg},
		{"duplicate with extra attributes", reqs{"tbl": keys(key("1", "a", "x", "1"), key("1", "a", "x", "1"))}, dupMsg},
		{"different extra attributes are not duplicates", reqs{"tbl": keys(key("1", "a", "x", "1"), key("1", "a", "x", "2"))}, ""},
		{"duplicate of an empty key", reqs{"tbl": keys(key("", "a"), key("", "a"))}, dupMsg},
		{"duplicate of a key with a missing attribute", reqs{
			"tbl": keys(map[string]*types.Item{"id": s("1")}, map[string]*types.Item{"id": s("1")}),
		}, dupMsg},
		{"duplicate of a key of the wrong type", reqs{
			"tbl": keys(map[string]*types.Item{"id": n("1")}, map[string]*types.Item{"id": n("1")}),
		}, dupMsg},
		// the request is compared as it is spelled
		{"equal numbers spelled differently", reqs{
			"tbl": keys(map[string]*types.Item{"id": n("1")}, map[string]*types.Item{"id": n("1.0")}),
		}, ""},
		// each key's numbers are read before the key is compared with the earlier ones
		{"unparsable number twice", reqs{"tbl": keys(nkey("abc"), nkey("abc"))}, numMsg},
		{"unparsable number after a duplicate", reqs{"tbl": keys(nkey("1"), nkey("1"), nkey("abc"))}, dupMsg},
		{"unparsable number before a duplicate", reqs{"tbl": keys(nkey("abc"), nkey("1"), nkey("1"))}, numMsg},
		{"number over 38 digits twice", reqs{"tbl": keys(nkey(strings.Repeat("1", 39)), nkey(strings.Repeat("1", 39)))}, precisionMsg},
		{"number out of range twice", reqs{"tbl": keys(nkey("1e126"), nkey("1e126"))}, overflowMsg},
		// an empty set is read with the numbers of its key, ahead of the duplicate it makes, and
		// ahead of the tables and the limit, as on Local (#294)
		{"empty set twice", reqs{"tbl": keys(ekey(), ekey())}, emptySetMsg},
		{"empty set before a duplicate", reqs{"tbl": keys(ekey(), nkey("1"), nkey("1"))}, emptySetMsg},
		{"empty set after a duplicate", reqs{"tbl": keys(nkey("1"), nkey("1"), ekey())}, dupMsg},
		{"empty set before an unparsable number", reqs{"tbl": keys(ekey(), nkey("abc"))}, emptySetMsg},
		{"empty set after an unparsable number", reqs{"tbl": keys(nkey("abc"), ekey())}, numMsg},
		{"empty set as the 101st key", reqs{"tbl": append(many(100), ekey())}, emptySetMsg},
		{"empty set in a key of a later table", reqs{"tbl": many(100), "uuu": keys(ekey())}, emptySetMsg},
		{"empty number set", reqs{"tbl": keys(map[string]*types.Item{"id": {NS: []*string{}}})}, "An number set  may not be empty"},
		{"empty binary set", reqs{"tbl": keys(map[string]*types.Item{"id": {BS: [][]byte{}}})}, "Binary sets should not be empty"},
		{"empty set nested in a key", reqs{"tbl": keys(map[string]*types.Item{"id": {L: []*types.Item{{SS: []*string{}}}}})}, emptySetMsg},
		// an empty attribute name is read with the key, ahead of the numbers, the tables and the
		// limit, and after a duplicate that comes before it (#344)
		{"empty name", reqs{"tbl": keys(emptyKey())}, emptyMsg},
		{"empty name inside a value", reqs{"tbl": keys(nestedEmpty())}, emptyMsg},
		{"empty name twice", reqs{"tbl": keys(emptyKey(), emptyKey())}, emptyMsg},
		{"empty name in an unknown table", reqs{"nope": keys(emptyKey())}, emptyMsg},
		{"empty name before a bad number in the key", reqs{
			"tbl": keys(map[string]*types.Item{"id": s("a"), "": s("x"), "n": n("abc")}),
		}, emptyMsg},
		{"101 keys with no empty name", reqs{"tbl": many(101)}, limitMsg},
		{"101 keys, the first with an empty name", reqs{"tbl": append(keys(emptyKey()), many(100)...)}, emptyMsg},
		{"101 keys, the last with an empty name", reqs{"tbl": append(many(100), emptyKey())}, emptyMsg},
		{"101 keys in an unknown table, one with an empty name", reqs{"nope": append(many(100), emptyKey())}, emptyMsg},
		{"empty name after a duplicate", reqs{"tbl": keys(key("1", "a"), key("1", "a"), emptyKey())}, dupMsg},
		{"empty name before a duplicate", reqs{"tbl": keys(emptyKey(), key("1", "a"), key("1", "a"))}, emptyMsg},
		{"duplicate in the second table", reqs{"tbl": keys(key("1", "a")), "uuu": keys(key("2", "a"), key("2", "a"))}, dupMsg},
		{"duplicate in an unknown table", reqs{"zzz": keys(key("1", "a"), key("1", "a"))}, dupMsg},
		{"no tables", reqs{}, "BatchGetItem must have some requests set"},
		{"no keys", reqs{"tbl": nil}, "The list of keys in RequestItems for BatchGetItem is required: tbl has empty list"},
		{
			"no keys in the second table",
			reqs{"tbl": keys(key("1", "a")), "uuu": {}},
			"The list of keys in RequestItems for BatchGetItem is required: uuu has empty list",
		},
		{"100 keys", reqs{"tbl": many(100)}, ""},
		{"101 keys", reqs{"tbl": many(101)}, limitMsg},
		{"101 keys over two tables", reqs{"tbl": many(60), "uuu": many(41)}, limitMsg},
		// within a table each key is compared before it is counted
		{"duplicate as the 101st key", reqs{"tbl": append(many(100), key("a", "1"))}, dupMsg},
		// tables go by name: t has 100 keys, so the first key of u is the 101st
		{"duplicate in the table after the limit", reqs{"tbl": many(100), "uuu": keys(key("1", "a"), key("1", "a"))}, limitMsg},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			err := ValidateBatchGetKeys(tt.reqs)
			if tt.message == "" {
				require.NoError(t, err)

				return
			}

			var typed types.Error

			require.ErrorAs(t, err, &typed)
			require.Equal(t, "ValidationException", typed.Code())
			require.Contains(t, typed.Message(), tt.message)
		})
	}
}

func benchBatchGetKeys(count int) map[string][]map[string]*types.Item {
	keys := make([]map[string]*types.Item, count)

	for i := range keys {
		a, b := "a", strconv.Itoa(i)
		keys[i] = map[string]*types.Item{"id": {S: &a}, "name": {S: &b}}
	}

	return map[string][]map[string]*types.Item{"tbl": keys}
}

// BenchmarkValidateBatchGetKeys100 pins the cost of the duplicate scan of a full BatchGetItem:
// it has to be linear in the keys, not a comparison of each key with all the keys before it.
func BenchmarkValidateBatchGetKeys100(b *testing.B) {
	requests := benchBatchGetKeys(100)

	b.ReportAllocs()

	for b.Loop() {
		if err := ValidateBatchGetKeys(requests); err != nil {
			b.Fatal(err)
		}
	}
}

// The position of a duplicate is in the detail, never the key's value.
func TestValidateBatchGetKeysDuplicateDetail(t *testing.T) {
	s := func(v string) *types.Item { return &types.Item{S: &v} }
	k := func(v string) map[string]*types.Item { return map[string]*types.Item{"id": s(v)} }

	err := ValidateBatchGetKeys(map[string][]map[string]*types.Item{"t": {k("secret"), k("b"), k("secret")}})

	var typed types.Error

	require.ErrorAs(t, err, &typed)
	require.True(t, strings.HasSuffix(typed.Message(), " | table: t; index: 2"), typed.Message())
	require.NotContains(t, typed.Message(), "secret")
}

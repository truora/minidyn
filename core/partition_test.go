package core

import (
	"strings"
	"testing"

	"github.com/aws/aws-sdk-go-v2/aws"
	"github.com/stretchr/testify/require"
	"github.com/truora/minidyn/types"
)

func TestKeyPrefix(t *testing.T) {
	table := NewTable("partition")
	table.AttributesDef = map[string]string{"pk": "S", "sk": "S", "n": "N"}

	composite := newKeySchema("pk", "sk")
	hashOnly := newKeySchema("pk", "")
	numeric := newKeySchema("n", "")

	values := map[string]*types.Item{
		":p": {S: aws.String("alice")},
		":n": {N: aws.String("7")},
	}

	tests := []struct {
		name   string
		input  QueryInput
		schema keySchema
		want   string
		ok     bool
	}{
		{"composite key", QueryInput{KeyConditionExpression: "pk = :p AND sk > :p", ExpressionAttributeValues: values}, composite, encS("alice"), true},
		{"hash-only key", QueryInput{KeyConditionExpression: "pk = :p", ExpressionAttributeValues: values}, hashOnly, encS("alice"), true},
		// Numbers encode by value, so every spelling of a number has the same prefix.
		{"numeric hash key", QueryInput{KeyConditionExpression: "n = :n", ExpressionAttributeValues: values}, numeric, "\xc0\x80\x01\x08\x00", true},
		{"numeric hash key other spelling", QueryInput{KeyConditionExpression: "n = :n", ExpressionAttributeValues: map[string]*types.Item{":n": {N: aws.String("7.00")}}}, numeric, "\xc0\x80\x01\x08\x00", true},
		{"scan", QueryInput{Scan: true, KeyConditionExpression: "pk = :p", ExpressionAttributeValues: values}, composite, "", false},
		{"no key condition", QueryInput{ExpressionAttributeValues: values}, composite, "", false},
		{"zero-value key schema", QueryInput{KeyConditionExpression: "pk = :p", ExpressionAttributeValues: values}, keySchema{}, "", false},
		{"no hash equality", QueryInput{KeyConditionExpression: "sk = :p", ExpressionAttributeValues: values}, composite, "", false},
		{"missing value", QueryInput{KeyConditionExpression: "pk = :missing", ExpressionAttributeValues: values}, composite, "", false},
		{"nil value", QueryInput{KeyConditionExpression: "pk = :p", ExpressionAttributeValues: map[string]*types.Item{":p": nil}}, composite, "", false},
		{"type mismatch", QueryInput{KeyConditionExpression: "pk = :n", ExpressionAttributeValues: values}, composite, "", false},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			got, ok := table.keyPrefix(tt.input, tt.schema)
			require.Equal(t, tt.ok, ok)
			require.Equal(t, tt.want, got)
		})
	}
}

// The prefix of a key with several attributes holds every hash attribute and the range attributes
// that have an equality, up to the first one that has not (#239).
func TestKeyPrefixMultiAttribute(t *testing.T) {
	table := NewTable("partition")
	table.AttributesDef = map[string]string{"a": "S", "b": "S", "c": "N", "d": "S"}

	schema := keySchema{Hash: []string{"a", "b"}, Range: []string{"c", "d"}, Secondary: true}
	values := map[string]*types.Item{
		":a": {S: aws.String("x")}, ":b": {S: aws.String("y")}, ":c": {N: aws.String("1")}, ":d": {S: aws.String("z")},
	}

	tests := []struct {
		name string
		expr string
		want string
		ok   bool
	}{
		{"hash only", "a = :a AND b = :b", encS("x") + encS("y"), true},
		{"hash and first range", "c = :c AND b = :b AND a = :a", encS("x") + encS("y") + "\xc0\x80\x01\x02\x00", true},
		{"every attribute", "a = :a AND b = :b AND c = :c AND d = :d", encS("x") + encS("y") + "\xc0\x80\x01\x02\x00" + encS("z"), true},
		{"trailing inequality is left out", "a = :a AND b = :b AND c = :c AND d > :d", encS("x") + encS("y") + "\xc0\x80\x01\x02\x00", true},
		{"range gap ends the prefix", "a = :a AND b = :b AND d = :d", encS("x") + encS("y"), true},
		{"missing second hash", "a = :a", "", false},
		{"hash inequality", "a = :a AND b > :b", "", false},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			got, ok := table.keyPrefix(QueryInput{KeyConditionExpression: tt.expr, ExpressionAttributeValues: values}, schema)
			require.Equal(t, tt.ok, ok)
			require.Equal(t, tt.want, got)
		})
	}
}

// The key of an item is the encoding of each attribute in schema order, so a leading part of the
// attributes is a prefix of it and the order of two keys is the order of the tuples.
func TestMultiAttributeKeyEncoding(t *testing.T) {
	attrs := map[string]string{"a": "S", "b": "N", "c": "B"}
	schema := keySchema{Hash: []string{"a", "b"}, Range: []string{"c"}, Secondary: true}

	item := func(a string, b string, c string) map[string]*types.Item {
		return map[string]*types.Item{"a": {S: aws.String(a)}, "b": {N: aws.String(b)}, "c": {B: []byte(c)}}
	}

	key := func(a, b, c string) string {
		k, err := schema.GetKey(attrs, item(a, b, c))
		require.NoError(t, err)

		return k
	}

	require.True(t, strings.HasPrefix(key("x", "7", "q"), encS("x")+"\xc0\x80\x01\x08\x00"))
	require.Equal(t, key("x", "7", "q"), key("x", "7.0", "q"))

	// "a" sorts before "a\x00" and "ab", whatever follows them
	require.Less(t, key("a", "9", "z"), key("ab", "1", "a"))
	require.Less(t, key("a", "1", "z"), key("a", "2", "a"))
	require.Less(t, key("a", "-5", "z"), key("a", "1", "a"))
	require.Less(t, key("a", "1", "a"), key("a", "1", "b"))

	// an attribute that is missing leaves the item out of a global index
	partial := item("x", "7", "q")
	delete(partial, "b")

	got, err := schema.GetKey(attrs, partial)
	require.NoError(t, err)
	require.Empty(t, got)
}

// The attributes of a part of an index key together have the limit of the part, after each
// attribute has been checked alone (#239).
func TestIndexKeyAggregateSize(t *testing.T) {
	table := NewTable("aggregate")
	table.AttributesDef = map[string]string{"pk": "S", "a": "S", "b": "S", "c": "S", "d": "S"}
	table.KeySchema = newKeySchema("pk", "")
	table.Indexes["g"] = newIndex(table, indexTypeGlobal, keySchema{Hash: []string{"a", "b"}, Range: []string{"c", "d"}})

	str := func(n int) *types.Item { return &types.Item{S: aws.String(strings.Repeat("v", n))} }
	item := func(a, b, c, d int) map[string]*types.Item {
		return map[string]*types.Item{"pk": str(1), "a": str(a), "b": str(b), "c": str(c), "d": str(d)}
	}

	require.Empty(t, table.firstIndexKeyViolation(item(1024, 1024, 512, 512), false, true).index)

	v := table.firstIndexKeyViolation(item(1100, 1100, 1, 1), false, true)
	require.True(t, v.aggregate && v.hash)

	err := table.indexKeyViolationError(v)
	require.EqualError(t, err,
		"Aggregate size for HASH key attributes a, b of index g has exceeded limit 2048 bytes, with actual size 2200 bytes"+
			" | index: g; attributes: a, b; size: 2200; limit: 2048")
	require.ErrorIs(t, err, ErrIndexKeySize)

	v = table.firstIndexKeyViolation(item(1, 1, 520, 520), false, true)
	require.True(t, v.aggregate && !v.hash)
	require.ErrorContains(t, table.indexKeyViolationError(v), "RANGE key attributes c, d of index g has exceeded limit 1024 bytes, with actual size 1040 bytes")

	// a single attribute over its own limit is reported as before
	v = table.firstIndexKeyViolation(item(2049, 1, 1, 1), false, true)
	require.False(t, v.aggregate)

	// an update does not check the attributes together, and Local indexes an item over the limit
	require.Empty(t, table.firstIndexKeyViolation(item(1100, 1100, 1, 1), true, false).index)
	require.False(t, table.Indexes["g"].keySchema.hasEmptyOrOversizedKey(table.AttributesDef, item(1100, 1100, 1, 1)))
	require.True(t, table.Indexes["g"].keySchema.hasEmptyOrOversizedKey(table.AttributesDef, item(2049, 1, 1, 1)))

	// an item that lacks an attribute is told without it
	table.Indexes["g"] = newIndex(table, indexTypeGlobal, keySchema{Hash: []string{"a", "b", "c"}})
	v = table.firstIndexKeyViolation(map[string]*types.Item{"pk": str(1), "a": str(1024), "c": str(1025), "d": str(1)}, false, true)
	require.Equal(t, "a, c", v.attr)
	require.Equal(t, 2049, v.size)

	// a number counts as DynamoDB sizes it, and a binary by its bytes
	table.AttributesDef["n"] = "N"
	table.Indexes["g"] = newIndex(table, indexTypeGlobal, keySchema{Hash: []string{"n", "a"}})
	numbers := map[string]*types.Item{"pk": str(1), "n": {N: aws.String("123")}, "a": str(2046)}
	require.Equal(t, 2049, aggregateKeySize(table.Indexes["g"].keySchema.parts()[0], numbers))
}

func TestKeysWithPrefix(t *testing.T) {
	keys := []string{
		encS("a") + encS("1"), encS("a") + encS("2"), encS("a.b") + encS("1"), encS("ab") + encS("1"), encS("b") + encS("1"),
	}

	require.Equal(t, keys[0:2], keysWithPrefix(keys, encS("a")))
	require.Equal(t, keys[4:], keysWithPrefix(keys, encS("b")))
	require.Empty(t, keysWithPrefix(keys, encS("c")))
	require.Empty(t, keysWithPrefix(nil, encS("a")))
}

// seekTestTable returns a table with keys (pk, sk) or just pk, holding the given items.
func seekTestTable(t *testing.T, withRange bool, items ...map[string]*types.Item) *Table {
	t.Helper()

	table := NewTable("seek")
	table.AttributesDef = map[string]string{"pk": "S", "sk": "S"}
	table.KeySchema = newKeySchema("pk", "")

	if withRange {
		table.KeySchema.Range = []string{"sk"}
	}

	for _, it := range items {
		_, err := table.Put(&types.PutItemInput{TableName: aws.String("seek"), Item: it})
		require.NoError(t, err)
	}

	return table
}

func seekItem(pk, sk string) map[string]*types.Item {
	it := map[string]*types.Item{"pk": {S: aws.String(pk)}, "f": {S: aws.String("yes")}}
	if sk != "" {
		it["sk"] = &types.Item{S: aws.String(sk)}
	}

	return it
}

func TestSearchData_otherPartitionsSharingThePrefix(t *testing.T) {
	// "alicex" and "alicez" share the "alice" prefix the seek narrows to; they must neither
	// count toward Limit nor become the LastEvaluatedKey.
	table := seekTestTable(t, false, seekItem("alice", ""), seekItem("alicex", ""), seekItem("alicez", ""), seekItem("bob", ""))

	items, last, err := searchData(table, QueryInput{
		KeyConditionExpression:    "pk = :p",
		FilterExpression:          "f = :f",
		ExpressionAttributeValues: map[string]*types.Item{":p": {S: aws.String("alice")}, ":f": {S: aws.String("yes")}},
		Limit:                     2,
		ScanIndexForward:          true,
	})
	require.NoError(t, err)
	require.Len(t, items, 1)
	require.Empty(t, last)

	composite := seekTestTable(t, true, seekItem("a", "1"), seekItem("a", "2"), seekItem("a.b", "1"), seekItem("a.b", "2"))

	items, last, err = searchData(composite, QueryInput{
		KeyConditionExpression:    "pk = :p",
		FilterExpression:          "f = :f",
		ExpressionAttributeValues: map[string]*types.Item{":p": {S: aws.String("a")}, ":f": {S: aws.String("yes")}},
		Limit:                     3,
		ScanIndexForward:          true,
	})
	require.NoError(t, err)
	require.Len(t, items, 2)
	require.Empty(t, last)
}

func TestSearchData_invalidKeyConditionOnEmptyPartition(t *testing.T) {
	// Before the seek, the first item of the table surfaced evaluation errors; an empty
	// partition must not turn an invalid key condition into an empty success.
	table := seekTestTable(t, true, seekItem("a", "1"))

	_, _, err := searchData(table, QueryInput{
		KeyConditionExpression:    "pk = :p AND sk > :n",
		ExpressionAttributeValues: map[string]*types.Item{":p": {S: aws.String("zzz")}, ":n": {N: aws.String("1")}},
		ScanIndexForward:          true,
	})
	require.Error(t, err)
}

func TestSearchData_exclusiveStartKeyFromAnotherPartition(t *testing.T) {
	// DynamoDB rejects this start key (#171), see start_key_validation_test.go for the rest.
	table := seekTestTable(t, true, seekItem("a", "1"), seekItem("b", "1"))

	_, _, err := searchData(table, QueryInput{
		KeyConditionExpression:    "pk = :p",
		ExpressionAttributeValues: map[string]*types.Item{":p": {S: aws.String("b")}},
		ExclusiveStartKey:         map[string]*types.Item{"pk": {S: aws.String("a")}, "sk": {S: aws.String("1")}},
		ScanIndexForward:          true,
	})
	require.ErrorContains(t, err, "The provided starting key does not match the range key predicate")
}

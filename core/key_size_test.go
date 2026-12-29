package core

import (
	"strings"
	"testing"

	"github.com/stretchr/testify/require"
	"github.com/truora/minidyn/types"
)

// A partition key value is at most 2048 bytes, a sort key value at most 1024, and the same limits
// apply to the key attributes of an index (#274). S is measured in UTF-8 bytes and B in raw bytes;
// an N cannot reach either limit (38 digits). The texts are DynamoDB Local's.
const (
	primaryKeySizeMsg        = "Hash primary key values must be under 2048 bytes, and range primary key values must be under 1024 bytes"
	indexKeySizeMsg          = "One or more parameter values were invalid: Size limit exceeded"
	rangeKeyConditionSizeMsg = "One or more parameter values were invalid: Aggregated size of all range keys has exceeded the size limit of 1024 bytes"
)

func sizedS(n int) *types.Item { return &types.Item{S: new(strings.Repeat("a", n))} }

func sizedB(n int) *types.Item { return &types.Item{B: make([]byte, n)} }

// sizedRunes is an S of n runes of rune, each of width bytes in UTF-8.
func sizedRunes(rune string, n int) *types.Item { return &types.Item{S: new(strings.Repeat(rune, n))} }

func ksItem(extra map[string]*types.Item) map[string]*types.Item { return ikItem(extra) }

func TestPutKeySizeLimits(t *testing.T) {
	cases := []struct {
		name string
		item map[string]*types.Item
		want string // "" when the put is accepted
	}{
		{"hash at the limit", map[string]*types.Item{"id": sizedS(2048)}, ""},
		{"hash over the limit", map[string]*types.Item{"id": sizedS(2049)}, primaryKeySizeMsg},
		{"range at the limit", map[string]*types.Item{"name": sizedS(1024)}, ""},
		{"range over the limit", map[string]*types.Item{"name": sizedS(1025)}, primaryKeySizeMsg},
		{"both over", map[string]*types.Item{"id": sizedS(2049), "name": sizedS(1025)}, primaryKeySizeMsg},
		{"hash of 2-byte runes at the limit", map[string]*types.Item{"id": sizedRunes("é", 1024)}, ""},
		{"hash of 2-byte runes over the limit", map[string]*types.Item{"id": sizedRunes("é", 1025)}, primaryKeySizeMsg},
		{"hash of 3-byte runes over the limit", map[string]*types.Item{"id": sizedRunes("€", 683)}, primaryKeySizeMsg},
		{"hash of 4-byte runes at the limit", map[string]*types.Item{"id": sizedRunes("😀", 512)}, ""},
		{"hash of 4-byte runes over the limit", map[string]*types.Item{"id": sizedRunes("😀", 513)}, primaryKeySizeMsg},
		{"range of 2-byte runes over the limit", map[string]*types.Item{"name": sizedRunes("é", 513)}, primaryKeySizeMsg},
		{"global hash at the limit", map[string]*types.Item{"type": sizedS(2048)}, ""},
		{"global hash over the limit", map[string]*types.Item{"type": sizedS(2049)}, indexKeySizeMsg},
		{"global range at the limit", map[string]*types.Item{"type": {S: new("t")}, "rank": sizedS(1024)}, ""},
		{"global range over the limit", map[string]*types.Item{"type": {S: new("t")}, "rank": sizedS(1025)}, indexKeySizeMsg},
		{"global range over without its hash", map[string]*types.Item{"rank": sizedS(1025)}, indexKeySizeMsg},
		{"local range at the limit", map[string]*types.Item{"l": sizedS(1024)}, ""},
		{"local range over the limit", map[string]*types.Item{"l": sizedS(1025)}, indexKeySizeMsg},
		{"a non key attribute is not limited", map[string]*types.Item{"other": sizedS(5000)}, ""},
	}

	for _, tt := range cases {
		t.Run(tt.name, func(t *testing.T) {
			table := ikTable(t)

			_, err := table.Put(&types.PutItemInput{Item: ksItem(tt.item)})
			if tt.want == "" {
				require.NoError(t, err)

				return
			}

			require.ErrorContains(t, err, tt.want)
			require.Empty(t, table.Data, "a rejected item is not stored")

			var tErr types.Error

			require.ErrorAs(t, err, &tErr)
			require.Equal(t, "ValidationException", tErr.Code())
		})
	}
}

func TestPutKeySizeLimitsBinary(t *testing.T) {
	table := NewTable("binary")
	table.AttributesDef = map[string]string{"pk": "B", "sk": "B", "g": "B", "gs": "B"}
	table.KeySchema = newKeySchema("pk", "sk")

	all := "ALL"
	require.NoError(t, table.AddGlobalIndexes([]*types.GlobalSecondaryIndex{{
		IndexName:             new("by-g"),
		ProvisionedThroughput: &types.ProvisionedThroughput{ReadCapacityUnits: 1, WriteCapacityUnits: 1},
		KeySchema:             []*types.KeySchemaElement{{AttributeName: "g", KeyType: "HASH"}, {AttributeName: "gs", KeyType: "RANGE"}},
		Projection:            &types.Projection{ProjectionType: &all},
	}}))

	item := func(extra map[string]*types.Item) map[string]*types.Item {
		out := map[string]*types.Item{"pk": sizedB(1), "sk": sizedB(1)}
		for k, v := range extra {
			out[k] = v
		}

		return out
	}

	cases := []struct {
		name  string
		extra map[string]*types.Item
		want  string
	}{
		{"hash at the limit", map[string]*types.Item{"pk": sizedB(2048)}, ""},
		{"hash over the limit", map[string]*types.Item{"pk": sizedB(2049)}, primaryKeySizeMsg},
		{"range at the limit", map[string]*types.Item{"sk": sizedB(1024)}, ""},
		{"range over the limit", map[string]*types.Item{"sk": sizedB(1025)}, primaryKeySizeMsg},
		{"global hash over the limit", map[string]*types.Item{"g": sizedB(2049)}, indexKeySizeMsg},
		{"global range at the limit", map[string]*types.Item{"g": sizedB(1), "gs": sizedB(1024)}, ""},
		{"global range over the limit", map[string]*types.Item{"g": sizedB(1), "gs": sizedB(1025)}, indexKeySizeMsg},
	}

	for _, tt := range cases {
		t.Run(tt.name, func(t *testing.T) {
			_, err := table.Put(&types.PutItemInput{Item: item(tt.extra)})
			if tt.want == "" {
				require.NoError(t, err)

				return
			}

			require.ErrorContains(t, err, tt.want)
		})
	}
}

// The size is checked per key attribute, in the order of the other key checks: the table's hash
// key, then its range key, each as missing, of the wrong type, empty and then oversized, and only
// then the indexes, local before global. A missing key attribute stops the walk (#274, probed
// against DynamoDB Local).
func TestPutKeySizeOrder(t *testing.T) {
	missing := "One of the required keys was not given a value"
	mismatch := "Type mismatch for key"
	emptyID := emptyStringKeyMsg + " Key: id"
	emptyName := emptyStringKeyMsg + " Key: name"

	cases := []struct {
		name string
		item map[string]*types.Item
		want string
	}{
		{"hash over, range missing", map[string]*types.Item{"id": sizedS(2049), "name": nil}, primaryKeySizeMsg},
		{"hash missing, range over", map[string]*types.Item{"id": nil, "name": sizedS(1025)}, missing},
		{"hash over, range empty", map[string]*types.Item{"id": sizedS(2049), "name": emptyS()}, primaryKeySizeMsg},
		{"hash empty, range over", map[string]*types.Item{"id": emptyS(), "name": sizedS(1025)}, emptyID},
		{"hash over, range of another type", map[string]*types.Item{"id": sizedS(2049), "name": {N: new("1")}}, primaryKeySizeMsg},
		{"hash of another type, range over", map[string]*types.Item{"id": {N: new("1")}, "name": sizedS(1025)}, mismatch},
		{"hash of another type and over", map[string]*types.Item{"id": sizedB(2049)}, mismatch},
		{"range of another type and over", map[string]*types.Item{"name": sizedB(1025)}, mismatch},
		{"hash of another type, range empty", map[string]*types.Item{"id": {N: new("1")}, "name": emptyS()}, mismatch},
		{"hash missing, range empty", map[string]*types.Item{"id": nil, "name": emptyS()}, missing},
		{"hash empty, range of another type", map[string]*types.Item{"id": emptyS(), "name": {N: new("1")}}, emptyID},
		{"hash missing, range of another type", map[string]*types.Item{"id": nil, "name": {N: new("1")}}, missing},
		{"hash empty binary under an S key", map[string]*types.Item{"id": emptyB(), "name": sizedS(1025)}, mismatch},
		{"range empty, global index over", map[string]*types.Item{"name": emptyS(), "type": sizedS(2049)}, emptyName},
		{"range over, global index empty", map[string]*types.Item{"name": sizedS(1025), "type": emptyS()}, primaryKeySizeMsg},
		{"range over, global index of another type", map[string]*types.Item{"name": sizedS(1025), "type": {N: new("1")}}, primaryKeySizeMsg},
		{"range of another type, global index over", map[string]*types.Item{"name": {N: new("1")}, "type": sizedS(2049)}, mismatch},
		{"range missing, global index over", map[string]*types.Item{"name": nil, "type": sizedS(2049)}, missing},
		{"range missing, global index empty", map[string]*types.Item{"name": nil, "type": emptyS()}, missing},
		{"hash missing, global index of another type", map[string]*types.Item{"id": nil, "type": {N: new("1")}}, missing},
		{"local over, global empty", map[string]*types.Item{"l": sizedS(1025), "type": emptyS()}, indexKeySizeMsg},
		{"local empty, global over", map[string]*types.Item{"l": emptyS(), "type": sizedS(2049)}, "IndexName: zz-local, IndexKey: l"},
		{"local of another type, global over", map[string]*types.Item{"l": {N: new("1")}, "type": sizedS(2049)}, "IndexName: zz-local | index: zz-local; attribute: l"},
		{"local over, global of another type", map[string]*types.Item{"l": sizedS(1025), "type": {N: new("1")}}, indexKeySizeMsg},
		{"global hash over, range of another type", map[string]*types.Item{"type": sizedS(2049), "rank": {N: new("1")}}, indexKeySizeMsg},
		{"global hash of another type, range over", map[string]*types.Item{"type": {N: new("1")}, "rank": sizedS(1025)}, "IndexName: by-type | index: by-type; attribute: type"},
		{"global hash over, range empty", map[string]*types.Item{"type": sizedS(2049), "rank": emptyS()}, indexKeySizeMsg},
		{"global hash empty, range over", map[string]*types.Item{"type": emptyS(), "rank": sizedS(1025)}, "IndexName: by-type, IndexKey: type"},
		{"global range over, hash over (hash first)", map[string]*types.Item{"type": sizedS(2049), "rank": sizedS(1025)}, "IndexName: by-type | index: by-type; attribute: type"},
	}

	for _, tt := range cases {
		t.Run(tt.name, func(t *testing.T) {
			table := ikTable(t)
			item := ksItem(nil)

			for k, v := range tt.item {
				if v == nil {
					delete(item, k)

					continue
				}

				item[k] = v
			}

			_, err := table.Put(&types.PutItemInput{Item: item})
			require.ErrorContains(t, err, tt.want)
			require.Empty(t, table.Data)
		})
	}
}

// The checks of the key come before the placeholders of the condition.
func TestPutKeySizeBeforeCondition(t *testing.T) {
	undeclared := "#a = :v"

	for name, item := range map[string]map[string]*types.Item{
		"primary": {"name": sizedS(1025)},
		"index":   {"type": sizedS(2049)},
	} {
		t.Run(name, func(t *testing.T) {
			_, err := ikTable(t).Put(&types.PutItemInput{Item: ksItem(item), ConditionExpression: &undeclared})
			require.ErrorContains(t, err, map[string]string{"primary": primaryKeySizeMsg, "index": indexKeySizeMsg}[name])
		})
	}

	// and before a condition that fails
	table := ikTable(t)
	_, err := table.Put(&types.PutItemInput{Item: ksItem(nil)})
	require.NoError(t, err)

	failing := "attribute_not_exists(id)"
	_, err = table.Put(&types.PutItemInput{Item: ksItem(map[string]*types.Item{"type": sizedS(2049)}), ConditionExpression: &failing})
	require.ErrorContains(t, err, indexKeySizeMsg)
}

func TestKeySizeErrorDetail(t *testing.T) {
	_, err := ikTable(t).Put(&types.PutItemInput{Item: ksItem(map[string]*types.Item{"name": sizedS(1025)})})
	require.ErrorContains(t, err, primaryKeySizeMsg+" | ")
	require.ErrorContains(t, err, "field: name")
	require.ErrorContains(t, err, "size: 1025")

	_, err = ikTable(t).Put(&types.PutItemInput{Item: ksItem(map[string]*types.Item{"rank": sizedS(1025)})})
	require.ErrorContains(t, err, indexKeySizeMsg+" for Index Key rank Actual Size: 1025 bytes Max Size: 1024 bytes IndexName: by-type | ")
	require.ErrorContains(t, err, "index: by-type")
	require.ErrorContains(t, err, "attribute: rank")
}

func TestKeyMapSizeLimits(t *testing.T) {
	key := func(id, name *types.Item) map[string]*types.Item {
		return map[string]*types.Item{"id": id, "name": name}
	}
	ok := &types.Item{S: new("a")}

	cases := []struct {
		name string
		key  map[string]*types.Item
		want string
	}{
		{"at the limits", key(sizedS(2048), sizedS(1024)), ""},
		{"hash over", key(sizedS(2049), ok), primaryKeySizeMsg},
		{"range over", key(ok, sizedS(1025)), primaryKeySizeMsg},
		{"hash over, range empty", key(sizedS(2049), emptyS()), primaryKeySizeMsg},
		{"hash empty, range over", key(emptyS(), sizedS(1025)), emptyStringKeyMsg + " Key: id"},
		{"hash over, range of another type", key(sizedS(2049), &types.Item{N: new("1")}), primaryKeySizeMsg},
		{"hash of another type, range over", key(&types.Item{N: new("1")}, sizedS(1025)), "Type mismatch for key"},
		{"range binary under an S key", key(ok, sizedB(1025)), "Type mismatch for key"},
		{"hash of another type, range empty", key(&types.Item{N: new("1")}, emptyS()), "Type mismatch for key"},
		{"hash empty binary under an S key", key(emptyB(), ok), "Type mismatch for key"},
		{"hash over, a name that is not the range key", map[string]*types.Item{"id": sizedS(2049), "zz": ok}, primaryKeySizeMsg},
		{"range over, a name that is not the hash key", map[string]*types.Item{"zz": ok, "name": sizedS(1025)}, "One of the required keys was not given a value"},
		{"hash over, an extra attribute", map[string]*types.Item{"id": sizedS(2049), "name": ok, "x": ok}, "The number of conditions on the keys is invalid"},
		{"hash over, no range", map[string]*types.Item{"id": sizedS(2049)}, "The number of conditions on the keys is invalid"},
	}

	for _, tt := range cases {
		t.Run(tt.name, func(t *testing.T) {
			table := ikTable(t)

			checks := map[string]func() error{
				"GetItem": func() error {
					_, err := table.GetItem(tt.key, nil, nil)

					return err
				},
				"Delete": func() error {
					_, err := table.Delete(&types.DeleteItemInput{Key: tt.key})

					return err
				},
				"Update": func() error {
					_, err := table.Update(&types.UpdateItemInput{
						Key: tt.key, UpdateExpression: "SET x = :v",
						ExpressionAttributeValues: map[string]*types.Item{":v": ok},
					})

					return err
				},
				"CheckedKeyOf": func() error {
					_, err := table.CheckedKeyOf(tt.key)

					return err
				},
			}

			for op, run := range checks {
				err := run()
				if tt.want == "" {
					require.NoError(t, err, op)

					continue
				}

				require.ErrorContains(t, err, tt.want, op)
			}
		})
	}
}

func TestKeyMapSizeBeforeExpressions(t *testing.T) {
	table := ikTable(t)
	key := map[string]*types.Item{"id": sizedS(2049), "name": {S: new("a")}}

	_, err := table.Update(&types.UpdateItemInput{Key: key, UpdateExpression: "SET #a = :v"})
	require.ErrorContains(t, err, primaryKeySizeMsg)

	undeclared := "#a = :v"
	_, err = table.Delete(&types.DeleteItemInput{Key: key, ConditionExpression: &undeclared})
	require.ErrorContains(t, err, primaryKeySizeMsg)
}

func TestUpdateKeySizeLimitsOfIndexKeys(t *testing.T) {
	cases := []struct {
		attr string
		size int
		want string
	}{
		{"type", 2048, ""},
		{"type", 2049, indexKeySizeMsg},
		{"rank", 1024, ""},
		{"rank", 1025, indexKeySizeMsg},
		// DynamoDB Local lets an update take a local index range key over the limit, and a
		// later query of the index finds the item. The developer guide gives an index key the
		// same limit as a table key, so minidyn rejects it (D1, e2e/README.md).
		{"l", 1024, ""},
		{"l", 1025, indexKeySizeMsg},
		{"other", 5000, ""},
	}

	for _, tt := range cases {
		t.Run(tt.attr+"_"+tt.want, func(t *testing.T) {
			table := ikTable(t)
			_, err := table.Put(&types.PutItemInput{Item: ksItem(nil)})
			require.NoError(t, err)

			_, err = table.Update(&types.UpdateItemInput{
				Key:                       map[string]*types.Item{"id": {S: new("a")}, "name": {S: new("n")}},
				UpdateExpression:          "SET #a = :v",
				ExpressionAttributeNames:  map[string]string{"#a": tt.attr},
				ExpressionAttributeValues: map[string]*types.Item{":v": sizedS(tt.size)},
			})
			if tt.want == "" {
				require.NoError(t, err)

				return
			}

			require.ErrorContains(t, err, tt.want)
			require.NotContains(t, table.Data[mustKey(t, table)], tt.attr, "a rejected update changes nothing")
		})
	}
}

func mustKey(t *testing.T, table *Table) string {
	t.Helper()

	key, err := table.CheckedKeyOf(map[string]*types.Item{"id": {S: new("a")}, "name": {S: new("n")}})
	require.NoError(t, err)

	return key
}

// An index key attribute is checked on the item that results from the update, after its condition,
// and the empty value of a hash key is reported before an oversized range key.
func TestUpdateIndexKeySizeOrder(t *testing.T) {
	key := map[string]*types.Item{"id": {S: new("a")}, "name": {S: new("n")}}

	update := func(sets ...string) error {
		table := ikTable(t)
		_, err := table.Put(&types.PutItemInput{Item: ksItem(nil)})
		require.NoError(t, err)

		expr, values, names := "SET ", map[string]*types.Item{}, map[string]string{}
		vals := map[string]*types.Item{"big": sizedS(1025), "empty": emptyS(), "num": {N: new("1")}}

		for i, s := range sets {
			attr, val, _ := strings.Cut(s, "=")
			if i > 0 {
				expr += ", "
			}

			expr += "#" + attr + " = :" + val
			names["#"+attr] = attr
			values[":"+val] = vals[val]
		}

		_, err = table.Update(&types.UpdateItemInput{
			Key: key, UpdateExpression: expr, ExpressionAttributeNames: names, ExpressionAttributeValues: values,
		})

		return err
	}

	require.ErrorContains(t, update("rank=big", "type=empty"), "update a secondary index key to a value that is not supported")
	require.ErrorContains(t, update("rank=big", "type=num"), "IndexName: by-type | index: by-type; attribute: type")
	require.ErrorContains(t, update("type=big", "rank=big"), indexKeySizeMsg)
}

func TestUpdateOverCondition(t *testing.T) {
	table := ikTable(t)
	_, err := table.Put(&types.PutItemInput{Item: ksItem(nil)})
	require.NoError(t, err)

	failing := "attribute_exists(zzz)"
	_, err = table.Update(&types.UpdateItemInput{
		Key:                       map[string]*types.Item{"id": {S: new("a")}, "name": {S: new("n")}},
		UpdateExpression:          "SET #a = :v",
		ConditionExpression:       &failing,
		ExpressionAttributeNames:  map[string]string{"#a": "type"},
		ExpressionAttributeValues: map[string]*types.Item{":v": sizedS(2049)},
	})
	require.ErrorContains(t, err, "The conditional request failed")
}

func TestQueryRangeKeyConditionSize(t *testing.T) {
	a := &types.Item{S: new("a")}

	cases := []struct {
		name   string
		index  string
		expr   string
		values map[string]*types.Item
		want   string
	}{
		{"equals at the limit", "", "id = :p AND #name = :s", map[string]*types.Item{":p": a, ":s": sizedS(1024)}, ""},
		{"equals over", "", "id = :p AND #name = :s", map[string]*types.Item{":p": a, ":s": sizedS(1025)}, rangeKeyConditionSizeMsg},
		{"less than over", "", "id = :p AND #name < :s", map[string]*types.Item{":p": a, ":s": sizedS(1025)}, rangeKeyConditionSizeMsg},
		{"at most over", "", "id = :p AND #name <= :s", map[string]*types.Item{":p": a, ":s": sizedS(1025)}, rangeKeyConditionSizeMsg},
		{"at least over", "", "id = :p AND #name >= :s", map[string]*types.Item{":p": a, ":s": sizedS(5000)}, rangeKeyConditionSizeMsg},
		{"reversed operands", "", ":p = id AND :s < #name", map[string]*types.Item{":p": a, ":s": sizedS(1025)}, rangeKeyConditionSizeMsg},
		{"begins_with at the limit", "", "id = :p AND begins_with(#name, :s)", map[string]*types.Item{":p": a, ":s": sizedS(1024)}, ""},
		{"begins_with over", "", "id = :p AND begins_with(#name, :s)", map[string]*types.Item{":p": a, ":s": sizedS(1025)}, rangeKeyConditionSizeMsg},
		{"multibyte at the limit", "", "id = :p AND #name = :s", map[string]*types.Item{":p": a, ":s": sizedRunes("é", 512)}, ""},
		{"multibyte over", "", "id = :p AND #name = :s", map[string]*types.Item{":p": a, ":s": sizedRunes("é", 513)}, rangeKeyConditionSizeMsg},
		{"between each bound at the limit", "", "id = :p AND #name BETWEEN :a AND :b", map[string]*types.Item{":p": a, ":a": sizedS(1000), ":b": sizedS(1024)}, ""},
		{"between high over", "", "id = :p AND #name BETWEEN :a AND :b", map[string]*types.Item{":p": a, ":a": a, ":b": sizedS(1025)}, rangeKeyConditionSizeMsg},
		{"between both over", "", "id = :p AND #name BETWEEN :a AND :b", map[string]*types.Item{":p": a, ":a": sizedS(1025), ":b": sizedS(1026)}, rangeKeyConditionSizeMsg},
		{"between each half of the limit", "", "id = :p AND #name BETWEEN :a AND :b", map[string]*types.Item{":p": a, ":a": sizedS(513), ":b": sizedS(514)}, ""},
		{"partition key is not limited", "", "id = :p", map[string]*types.Item{":p": sizedS(3000)}, ""},
		{"partition key over, range ok", "", "id = :p AND #name = :s", map[string]*types.Item{":p": sizedS(3000), ":s": a}, ""},
		{"partition key over, range over", "", "id = :p AND #name = :s", map[string]*types.Item{":p": sizedS(3000), ":s": sizedS(1025)}, rangeKeyConditionSizeMsg},
		{"global hash is not limited", "by-type", "#type = :p", map[string]*types.Item{":p": sizedS(3000)}, ""},
		{"global range at the limit", "by-type", "#type = :p AND #rank = :s", map[string]*types.Item{":p": a, ":s": sizedS(1024)}, ""},
		{"global range over", "by-type", "#type = :p AND #rank = :s", map[string]*types.Item{":p": a, ":s": sizedS(1025)}, rangeKeyConditionSizeMsg},
		{"global begins_with over", "by-type", "#type = :p AND begins_with(#rank, :s)", map[string]*types.Item{":p": a, ":s": sizedS(1025)}, rangeKeyConditionSizeMsg},
		{"local range at the limit", "zz-local", "id = :p AND l = :s", map[string]*types.Item{":p": a, ":s": sizedS(1024)}, ""},
		{"local range over", "zz-local", "id = :p AND l = :s", map[string]*types.Item{":p": a, ":s": sizedS(1025)}, rangeKeyConditionSizeMsg},
		// the size is read before the type: a binary operand under an S key is over the limit first
		{"binary operand over under an S key", "", "id = :p AND #name = :s", map[string]*types.Item{":p": a, ":s": sizedB(1025)}, rangeKeyConditionSizeMsg},
		{"binary operand over under a global S key", "by-type", "#type = :p AND #rank = :s", map[string]*types.Item{":p": a, ":s": sizedB(1025)}, rangeKeyConditionSizeMsg},
		{"binary operand at the limit under an S key", "", "id = :p AND #name = :s", map[string]*types.Item{":p": a, ":s": sizedB(1024)}, errKeyConditionType},
		// the hash key is checked first, empty and type; the range key's size comes before
		// its own empty value and type
		{"hash empty, range over", "", "id = :p AND #name = :s", map[string]*types.Item{":p": emptyS(), ":s": sizedS(1025)}, emptyStringKeyMsg + " Key: id"},
		{"hash of another type, range over", "", "id = :p AND #name = :s", map[string]*types.Item{":p": {N: new("1")}, ":s": sizedS(1025)}, errKeyConditionType},
		{"global hash of another type, range over", "by-type", "#type = :p AND #rank = :s", map[string]*types.Item{":p": sizedB(1), ":s": sizedS(1025)}, errKeyConditionType},
		{"hash ok, range over, hash over", "", "id = :p AND #name = :s", map[string]*types.Item{":p": sizedS(2049), ":s": sizedS(1025)}, rangeKeyConditionSizeMsg},
		{"between low empty, high over", "", "id = :p AND #name BETWEEN :a AND :b", map[string]*types.Item{":p": a, ":a": emptyS(), ":b": sizedS(1025)}, rangeKeyConditionSizeMsg},
		{"between low over, high empty", "", "id = :p AND #name BETWEEN :a AND :b", map[string]*types.Item{":p": a, ":a": sizedS(1025), ":b": emptyS()}, "The BETWEEN operator requires upper bound to be greater than or equal to lower bound"},
		{"between reversed, over", "", "id = :p AND #name BETWEEN :a AND :b", map[string]*types.Item{":p": a, ":a": sizedS(1025), ":b": {S: new("A")}}, "The BETWEEN operator requires upper bound to be greater than or equal to lower bound"},
		{"between of two types, over", "", "id = :p AND #name BETWEEN :a AND :b", map[string]*types.Item{":p": a, ":a": {N: new("1")}, ":b": sizedS(1025)}, "The BETWEEN operator requires same data type for lower and upper bounds"},
	}

	for _, tt := range cases {
		t.Run(tt.name, func(t *testing.T) {
			table := ikTable(t)

			_, err := table.SearchData(QueryInput{
				Index:                     tt.index,
				KeyConditionExpression:    tt.expr,
				Aliases:                   reservedAliases(tt.expr),
				ExpressionAttributeValues: tt.values,
				ScanIndexForward:          true,
			})

			if tt.want == "" {
				require.NoError(t, err)

				return
			}

			require.ErrorContains(t, err, tt.want)

			var tErr types.Error

			require.ErrorAs(t, err, &tErr)
			require.Equal(t, "ValidationException", tErr.Code())
		})
	}
}

func TestQueryRangeKeyConditionSizeDetail(t *testing.T) {
	a := &types.Item{S: new("a")}
	vals := map[string]*types.Item{":p": a, ":s": sizedS(1025)}

	_, err := ikTable(t).SearchData(QueryInput{KeyConditionExpression: "id = :p AND #name = :s", Aliases: reservedAliases("#name"), ExpressionAttributeValues: vals, ScanIndexForward: true})
	require.ErrorContains(t, err, rangeKeyConditionSizeMsg+" | attribute: name; size: 1025")

	_, err = ikTable(t).SearchData(QueryInput{Index: "by-type", KeyConditionExpression: "#type = :p AND #rank = :s", Aliases: reservedAliases("#type", "#rank"), ExpressionAttributeValues: vals, ScanIndexForward: true})
	require.ErrorContains(t, err, rangeKeyConditionSizeMsg+" | attribute: rank; index: by-type; size: 1025")
}

// DynamoDB Local does not measure an ExclusiveStartKey: one over the limit is read like any other.
func TestStartKeyIsNotMeasured(t *testing.T) {
	a := &types.Item{S: new("a")}

	cases := []struct {
		name  string
		input QueryInput
	}{
		{"table hash", QueryInput{Scan: true, ExclusiveStartKey: map[string]*types.Item{"id": sizedS(2049), "name": a}}},
		{"table range", QueryInput{Scan: true, ExclusiveStartKey: map[string]*types.Item{"id": a, "name": sizedS(1025)}}},
		{"query hash", QueryInput{
			KeyConditionExpression: "id = :p", ExpressionAttributeValues: map[string]*types.Item{":p": sizedS(2049)},
			ExclusiveStartKey: map[string]*types.Item{"id": sizedS(2049), "name": a},
		}},
		{"query range", QueryInput{
			KeyConditionExpression: "id = :p", ExpressionAttributeValues: map[string]*types.Item{":p": a},
			ExclusiveStartKey: map[string]*types.Item{"id": a, "name": sizedS(1025)},
		}},
		{"global index", QueryInput{Index: "by-type", Scan: true, ExclusiveStartKey: map[string]*types.Item{
			"id": a, "name": a, "type": sizedS(2049), "rank": sizedS(1025),
		}}},
		{"local index", QueryInput{Index: "zz-local", Scan: true, ExclusiveStartKey: map[string]*types.Item{
			"id": a, "name": a, "l": sizedS(1025),
		}}},
	}

	for _, tt := range cases {
		t.Run(tt.name, func(t *testing.T) {
			tt.input.ScanIndexForward = true

			_, err := ikTable(t).SearchData(tt.input)
			require.NoError(t, err)
		})
	}
}

func TestBatchWriteKeySizeLimits(t *testing.T) {
	table := ikTable(t)
	lookup := func(name string) (*Table, bool) { return table, name == tableName }

	put := func(extra map[string]*types.Item) WriteRequest { return WriteRequest{Put: ksItem(extra)} }
	del := func(id, name *types.Item) WriteRequest {
		return WriteRequest{Delete: map[string]*types.Item{"id": id, "name": name}}
	}
	ok := &types.Item{S: new("a")}

	cases := []struct {
		name     string
		requests []WriteRequest
		want     string
	}{
		{"put at the limits", []WriteRequest{put(map[string]*types.Item{"id": sizedS(2048), "name": sizedS(1024)})}, ""},
		{"put hash over", []WriteRequest{put(map[string]*types.Item{"id": sizedS(2049)})}, primaryKeySizeMsg},
		{"put range over", []WriteRequest{put(map[string]*types.Item{"name": sizedS(1025)})}, primaryKeySizeMsg},
		{"put global index over", []WriteRequest{put(map[string]*types.Item{"type": sizedS(2049)})}, indexKeySizeMsg},
		{"put local index over", []WriteRequest{put(map[string]*types.Item{"l": sizedS(1025)})}, indexKeySizeMsg},
		{"delete hash over", []WriteRequest{del(sizedS(2049), ok)}, primaryKeySizeMsg},
		{"delete range over", []WriteRequest{del(ok, sizedS(1025))}, primaryKeySizeMsg},
		{"second request over", []WriteRequest{put(nil), put(map[string]*types.Item{"id": sizedS(2049)})}, primaryKeySizeMsg},
		// the requests are checked in order
		{"over before empty", []WriteRequest{put(map[string]*types.Item{"id": sizedS(2049)}), put(map[string]*types.Item{"id": emptyS()})}, primaryKeySizeMsg},
		{"empty before over", []WriteRequest{put(map[string]*types.Item{"id": emptyS()}), put(map[string]*types.Item{"id": sizedS(2049)})}, emptyStringKeyMsg},
		{"over before duplicate", []WriteRequest{put(map[string]*types.Item{"id": sizedS(2049)}), put(nil), del(ok, &types.Item{S: new("n")})}, primaryKeySizeMsg},
		{"duplicate before over", []WriteRequest{put(nil), del(ok, &types.Item{S: new("n")}), put(map[string]*types.Item{"id": sizedS(2049)})}, msgBatchDuplicateKeys},
		{"over twice is over", []WriteRequest{put(map[string]*types.Item{"id": sizedS(2049)}), put(map[string]*types.Item{"id": sizedS(2049)})}, primaryKeySizeMsg},
	}

	for _, tt := range cases {
		t.Run(tt.name, func(t *testing.T) {
			err := ValidateBatchWrite(lookup, map[string][]WriteRequest{tableName: tt.requests})
			if tt.want == "" {
				require.NoError(t, err)

				return
			}

			require.ErrorContains(t, err, tt.want)
		})
	}
}

func TestBatchGetKeySizeLimits(t *testing.T) {
	table := ikTable(t)
	ok := &types.Item{S: new("a")}

	key := func(id, name *types.Item) map[string]*types.Item {
		return map[string]*types.Item{"id": id, "name": name}
	}

	_, err := batchGetOne(table, []map[string]*types.Item{key(sizedS(2048), sizedS(1024))}, nil, nil)
	require.NoError(t, err)

	for _, k := range []map[string]*types.Item{key(sizedS(2049), ok), key(ok, sizedS(1025))} {
		_, err = batchGetOne(table, []map[string]*types.Item{key(ok, ok), k}, nil, nil)
		require.ErrorContains(t, err, primaryKeySizeMsg)
	}
}

// Inside a transaction an oversized primary key is the cancellation reason of its item
// (ValidationError), while an oversized index key is an error of the whole request; a key of
// the wrong type is a cancellation reason too, for every kind of operation.
func TestTransactionKeySizeCancellation(t *testing.T) {
	ok := &types.Item{S: new("a")}
	badKey := map[string]*types.Item{"id": sizedS(2049), "name": ok}
	wrongKey := map[string]*types.Item{"id": {N: new("1")}, "name": ok}

	ops := map[string]func(table *Table, key map[string]*types.Item) error{
		"put": func(table *Table, key map[string]*types.Item) error {
			_, err := table.Put(&types.PutItemInput{Item: key})

			return err
		},
		"delete": func(table *Table, key map[string]*types.Item) error {
			_, err := table.Delete(&types.DeleteItemInput{Key: key})

			return err
		},
		"update": func(table *Table, key map[string]*types.Item) error {
			_, err := table.Update(&types.UpdateItemInput{Key: key, UpdateExpression: "SET x = :v", ExpressionAttributeValues: map[string]*types.Item{":v": ok}})

			return err
		},
		// a ConditionCheck reads its item with GetItem
		"conditionCheck": func(table *Table, key map[string]*types.Item) error {
			_, err := table.GetItem(key, nil, nil)

			return err
		},
	}

	for name, run := range ops {
		for kind, key := range map[string]map[string]*types.Item{"size": badKey, "type": wrongKey} {
			t.Run(name+" "+kind, func(t *testing.T) {
				err := run(ikTable(t), key)
				require.Error(t, err)
				require.Equal(t, CancellationReasonCodeValidationError, CancellationCodeOf(err))
				require.Contains(t, CancellationReasonMessage(err), map[string]string{"size": primaryKeySizeMsg, "type": "Type mismatch for key"}[kind])
			})
		}
	}

	t.Run("index key", func(t *testing.T) {
		_, err := ikTable(t).Put(&types.PutItemInput{Item: ksItem(map[string]*types.Item{"type": sizedS(2049)})})
		require.ErrorContains(t, err, indexKeySizeMsg)
		require.Empty(t, CancellationCodeOf(err))
	})
}

func TestIndexKeySizeInBackfill(t *testing.T) {
	table := newBackfillTable(t,
		&types.Item{S: new("a")},
		sizedS(2048),
		sizedS(2049),
		&types.Item{S: new("")},
		sizedRunes("é", 1025),
	)

	require.NoError(t, createBackfillIndex(table, gsiAllProjection()))

	// the oversized values are key violations: left out of the index, kept in the table
	require.Equal(t, []string{"i0", "i1"}, scanBackfillIndex(t, table))
	require.Equal(t, int64(2), table.Indexes[backfillIndex].count())
	require.Len(t, table.Data, 5)
}

func TestIndexKeySizeInBackfillBinary(t *testing.T) {
	table := newBackfillTable(t)

	putBackfill(t, table, backfillItem("i0", sizedB(2048)))
	putBackfill(t, table, backfillItem("i1", sizedB(2049)))

	_, err := updateIndexes(table, table.Name,
		[]*types.AttributeDefinition{{AttributeName: new("gk"), AttributeType: new("B")}},
		[]*types.GlobalSecondaryIndexUpdate{gsiCreate(new(backfillIndex), gsiHashKey(), gsiAllProjection())})
	require.NoError(t, err)

	require.Equal(t, int64(1), table.Indexes[backfillIndex].count())
	require.Len(t, table.Data, 2)
}

// An item left out of a new index keeps violating it: a write that would put it in the index is
// rejected, as for the other violations; deleting it, or replacing its key, is fine.
func TestWritesToAnItemTheBackfillLeftOut(t *testing.T) {
	table := newBackfillTable(t, &types.Item{S: new("a")}, sizedS(2049))
	require.NoError(t, createBackfillIndex(table, gsiAllProjection()))

	key := map[string]*types.Item{"pk": {S: new("i1")}}

	_, err := table.Update(&types.UpdateItemInput{
		Key: key, UpdateExpression: "SET extra = :v",
		ExpressionAttributeValues: map[string]*types.Item{":v": {S: new("y")}},
	})
	require.ErrorContains(t, err, "The update expression attempted to update the secondary index key beyond allowed size limits")

	_, err = table.Put(&types.PutItemInput{Item: backfillItem("i1", sizedS(2049))})
	require.ErrorContains(t, err, indexKeySizeMsg)

	_, err = table.Put(&types.PutItemInput{Item: backfillItem("i1", &types.Item{S: new("b")})})
	require.NoError(t, err)
	require.Equal(t, []string{"i0", "i1"}, scanBackfillIndex(t, table))

	_, err = table.Delete(&types.DeleteItemInput{Key: key})
	require.NoError(t, err)
}

// An item the backfill left out of a new index, for an empty or an oversized key, is not in it: a
// delete of the item, or an update that keeps the key, has no entry of the index to write, so
// ReturnConsumedCapacity INDEXES bills no unit for it (#274).
func TestWriteIndexDeltasSkipItemsTheBackfillLeftOut(t *testing.T) {
	table := newBackfillTable(t, &types.Item{S: new("a")}, &types.Item{S: new("")}, sizedS(2049))
	require.NoError(t, createBackfillIndex(table, gsiAllProjection()))
	require.Equal(t, []string{"i0"}, scanBackfillIndex(t, table))

	indexed := table.Data[table.SortedKeys[0]]
	require.Len(t, table.WriteIndexDeltas(indexed, nil), 1, "an indexed item is billed")

	for _, pk := range []string{"i1", "i2"} {
		stored := table.StoredItem(map[string]*types.Item{"pk": {S: new(pk)}})
		require.NotNil(t, stored)
		require.Empty(t, table.WriteIndexDeltas(stored, nil), pk)

		old, err := table.Delete(&types.DeleteItemInput{Key: map[string]*types.Item{"pk": {S: new(pk)}}})
		require.NoError(t, err)
		require.Empty(t, table.WriteIndexDeltas(old, nil), pk)
	}
}

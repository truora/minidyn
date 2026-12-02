package core

import (
	"strings"
	"testing"

	"github.com/stretchr/testify/require"
	docsize "github.com/truora/minidyn/calculate-size"
	"github.com/truora/minidyn/types"
)

// An item is at most 400 KB (409600 bytes): the UTF-8 bytes of the attribute names plus the size
// of the values (#320). The texts are DynamoDB Local's: PutItem, BatchWriteItem and the Put of a
// TransactWriteItems say "Item size has exceeded the maximum allowed size"; UpdateItem and the
// Update of a TransactWriteItems say "Item size to update has exceeded the maximum allowed size".
const (
	putItemSizeMsg    = "Item size has exceeded the maximum allowed size"
	updateItemSizeMsg = "Item size to update has exceeded the maximum allowed size"

	maxItemBytes = 409600
)

// sizedItem sets the attribute "fill" of item so that it is size bytes.
func sizedItem(size int, item map[string]*types.Item) map[string]*types.Item {
	delete(item, "fill")
	item["fill"] = sizedS(size - sizeOf(item) - len("fill"))

	return item
}

// bigItem is an ikItem with extra attributes whose size is size bytes.
func bigItem(size int, extra map[string]*types.Item) map[string]*types.Item {
	return sizedItem(size, ikItem(extra))
}

func TestPutItemSizeLimit(t *testing.T) {
	cases := []struct {
		name string
		item map[string]*types.Item
		want string
	}{
		{"at the limit", bigItem(maxItemBytes, nil), ""},
		{"one byte over", bigItem(maxItemBytes+1, nil), putItemSizeMsg},
		{"of bytes, not runes", ikItem(map[string]*types.Item{"fill": sizedRunes("€", 136533)}), putItemSizeMsg},
		{"of 3-byte runes at the limit", ikItem(map[string]*types.Item{"fill": {S: new(strings.Repeat("€", 136529) + "a")}}), ""},
		{"of 3-byte runes over", ikItem(map[string]*types.Item{"fill": {S: new(strings.Repeat("€", 136529) + "aa")}}), putItemSizeMsg},
		{"binary at the limit", ikItem(map[string]*types.Item{"fill": sizedB(maxItemBytes - 12)}), ""},
		{"binary over", ikItem(map[string]*types.Item{"fill": sizedB(maxItemBytes - 12 + 1)}), putItemSizeMsg},
		{"a name counts", func() map[string]*types.Item {
			item := bigItem(maxItemBytes, nil)
			item["x"] = &types.Item{S: new("")}

			return item
		}(), putItemSizeMsg},
		{"index keys count the same", bigItem(maxItemBytes+1, map[string]*types.Item{"type": {S: new("t")}}), putItemSizeMsg},
	}

	for _, tt := range cases {
		t.Run(tt.name, func(t *testing.T) {
			table := ikTable(t)

			_, err := table.Put(&types.PutItemInput{Item: tt.item})
			if tt.want == "" {
				require.NoError(t, err)

				return
			}

			require.ErrorContains(t, err, tt.want)
			require.Empty(t, table.Data, "a rejected item is not stored")

			var tErr types.Error

			require.ErrorAs(t, err, &tErr)
			require.Equal(t, "ValidationException", tErr.Code())
			require.Empty(t, CancellationCodeOf(err), "it is an error of the whole request")
			require.Equal(t, putItemSizeMsg, CancellationReasonMessage(err))
		})
	}
}

func TestPutItemSizeLimitShapes(t *testing.T) {
	// the size of each value type, as the developer guide counts it: a list or map is 3 bytes plus
	// 1 per element and the elements, a boolean or null 1, a number 1 byte per 2 digits plus 1
	shapes := map[string]*types.Item{
		"list":    {L: []*types.Item{{S: new("ab")}, {N: new("1")}, {NULL: new(true)}, {L: []*types.Item{}}}},
		"map":     {M: map[string]*types.Item{"abc": {S: new("de")}, "m": {M: map[string]*types.Item{}}}},
		"numbers": {NS: []*string{new("1"), new("22.5"), new("-3")}},
		"strings": {SS: []*string{new("a"), new("bcd")}},
		"binary":  {BS: [][]byte{{1}, {2, 3}}},
		"bool":    {BOOL: new(true)},
		"null":    {NULL: new(true)},
		"number":  {N: new("12345678901234567890123456789012345678")},
	}

	for name, shape := range shapes {
		t.Run(name, func(t *testing.T) {
			table := ikTable(t)
			item := ikItem(map[string]*types.Item{"shape": shape})
			base := sizeOf(item)

			item["fill"] = sizedS(maxItemBytes - base - len("fill"))
			_, err := table.Put(&types.PutItemInput{Item: item})
			require.NoError(t, err, "an item of exactly the limit is stored")

			item["fill"] = sizedS(maxItemBytes - base - len("fill") + 1)
			_, err = table.Put(&types.PutItemInput{Item: item})
			require.ErrorContains(t, err, putItemSizeMsg)
		})
	}
}

// The size comes after the numbers and sets of the item, and before every other check of the put:
// the key, the index keys, the placeholders and the condition (#320, probed against DynamoDB Local).
func TestPutItemSizeOrder(t *testing.T) {
	over := func(extra map[string]*types.Item) map[string]*types.Item { return bigItem(maxItemBytes+1, extra) }
	badNumber := map[string]*types.Item{"x": {N: new("abc")}}
	emptySet := map[string]*types.Item{"x": {SS: []*string{}}}
	cond := func(expr string) func(*types.PutItemInput) {
		return func(in *types.PutItemInput) { in.ConditionExpression = &expr }
	}

	cases := []struct {
		name string
		item map[string]*types.Item
		mod  func(*types.PutItemInput)
		want string
	}{
		{"invalid number first", over(badNumber), nil, "cannot be converted into a number"},
		{"empty set first", over(emptySet), nil, "may not be empty"},
		{"over a hash key over the limit", over(map[string]*types.Item{"id": sizedS(2049)}), nil, putItemSizeMsg},
		{"over a missing key attribute", func() map[string]*types.Item {
			i := ikItem(nil)
			delete(i, "name")

			return sizedItem(maxItemBytes+1, i)
		}(), nil, putItemSizeMsg},
		{"over a key of the wrong type", over(map[string]*types.Item{"id": {N: new("1")}}), nil, putItemSizeMsg},
		{"over an empty key", over(map[string]*types.Item{"id": emptyS()}), nil, putItemSizeMsg},
		{"over an index key over the limit", over(map[string]*types.Item{"type": sizedS(2049)}), nil, putItemSizeMsg},
		{"over an undeclared condition name", over(nil), cond("#a = :v"), putItemSizeMsg},
		{"over a failing condition", over(nil), cond("attribute_exists(zzz)"), putItemSizeMsg},
		{"over a condition syntax error", over(nil), cond("a b"), putItemSizeMsg},
		{"over a RVOCCF outside the enum", over(nil), func(in *types.PutItemInput) { in.ReturnValuesOnConditionCheckFailure = new("X") }, putItemSizeMsg},
		{"over a condition number", over(nil), func(in *types.PutItemInput) {
			in.ConditionExpression = new("fill = :v")
			in.ExpressionAttributeValues = map[string]*types.Item{":v": {N: new("abc")}}
		}, putItemSizeMsg},
		{"return values first", over(nil), func(in *types.PutItemInput) { in.ReturnValues = new("ALL_NEW") }, "Return values set to invalid value"},
	}

	for _, tt := range cases {
		t.Run(tt.name, func(t *testing.T) {
			table := ikTable(t)
			in := &types.PutItemInput{Item: tt.item}

			if tt.mod != nil {
				tt.mod(in)
			}

			_, err := table.Put(in)
			require.ErrorContains(t, err, tt.want)
		})
	}
}

func sizeOf(item map[string]*types.Item) int { return docsize.ItemSize(item) }

// UpdateItem checks the item it would store (#320). It comes after the condition has been
// evaluated and the update has run, and before the index keys of the result.
func TestUpdateItemSizeLimit(t *testing.T) {
	grow := func(table *Table, extra int, mod func(*types.UpdateItemInput)) error {
		in := &types.UpdateItemInput{
			Key:                       map[string]*types.Item{"id": {S: new("a")}, "name": {S: new("n")}},
			UpdateExpression:          "SET fill2 = :v",
			ExpressionAttributeValues: map[string]*types.Item{":v": sizedS(extra)},
		}
		if mod != nil {
			mod(in)
		}

		_, err := table.Update(in)

		return err
	}
	// the stored item is 300000 bytes; "fill2" is 5 more, and the value is
	// what is left to the limit
	const grown = maxItemBytes - 300000 - len("fill2")

	setup := func(t *testing.T) *Table {
		t.Helper()

		table := ikTable(t)
		_, err := table.Put(&types.PutItemInput{Item: bigItem(300000, nil)})
		require.NoError(t, err)

		return table
	}

	t.Run("at the limit", func(t *testing.T) {
		require.NoError(t, grow(setup(t), grown, nil))
	})

	t.Run("one byte over", func(t *testing.T) {
		table := setup(t)
		before := deepCopyItemMap(table.Data[mustKey(t, table)])

		err := grow(table, grown+1, nil)
		require.ErrorContains(t, err, updateItemSizeMsg)
		require.NotContains(t, err.Error(), putItemSizeMsg)
		require.Equal(t, before, table.Data[mustKey(t, table)], "the stored item is left as it was")

		var tErr types.Error

		require.ErrorAs(t, err, &tErr)
		require.Equal(t, "ValidationException", tErr.Code())
		require.Equal(t, CancellationReasonCodeValidationError, CancellationCodeOf(err), "a transaction item is cancelled")
		require.Equal(t, updateItemSizeMsg, CancellationReasonMessage(err))
	})

	t.Run("replacing an attribute counts the new value only", func(t *testing.T) {
		table := setup(t)
		in := &types.UpdateItemInput{
			Key:                       map[string]*types.Item{"id": {S: new("a")}, "name": {S: new("n")}},
			UpdateExpression:          "SET fill = :v",
			ExpressionAttributeValues: map[string]*types.Item{":v": sizedS(maxItemBytes - 8 - len("fill"))},
		}
		_, err := table.Update(in)
		require.NoError(t, err)
	})

	t.Run("creating an item", func(t *testing.T) {
		table := ikTable(t)
		in := &types.UpdateItemInput{
			Key:                       map[string]*types.Item{"id": {S: new("a")}, "name": {S: new("n")}},
			UpdateExpression:          "SET fill = :v",
			ExpressionAttributeValues: map[string]*types.Item{":v": sizedS(maxItemBytes - 8 - len("fill") + 1)},
		}
		_, err := table.Update(in)
		require.ErrorContains(t, err, updateItemSizeMsg)
		require.Empty(t, table.Data)
	})

	t.Run("a failing condition comes first", func(t *testing.T) {
		err := grow(setup(t), grown+1, func(in *types.UpdateItemInput) { in.ConditionExpression = new("attribute_exists(zzz)") })
		require.ErrorContains(t, err, "The conditional request failed")
	})

	t.Run("a passing condition does not matter", func(t *testing.T) {
		err := grow(setup(t), grown+1, func(in *types.UpdateItemInput) { in.ConditionExpression = new("attribute_exists(fill)") })
		require.ErrorContains(t, err, updateItemSizeMsg)
	})

	t.Run("an undeclared condition name comes first", func(t *testing.T) {
		err := grow(setup(t), grown+1, func(in *types.UpdateItemInput) { in.ConditionExpression = new("#a = :v") })
		require.ErrorContains(t, err, "An expression attribute name used in the document path is not defined")
	})

	t.Run("a RVOCCF outside the enum comes first", func(t *testing.T) {
		err := grow(setup(t), grown+1, func(in *types.UpdateItemInput) { in.ReturnValuesOnConditionCheckFailure = new("X") })
		require.ErrorContains(t, err, "returnValuesOnConditionCheckFailure")
	})

	t.Run("an operand of the wrong type comes first", func(t *testing.T) {
		err := grow(setup(t), grown+1, func(in *types.UpdateItemInput) {
			in.UpdateExpression = "SET fill2 = :v ADD fill :one"
			in.ExpressionAttributeValues[":one"] = &types.Item{N: new("1")}
		})
		require.ErrorContains(t, err, "An operand in the update expression has an incorrect data type")
	})

	t.Run("it comes before the index keys", func(t *testing.T) {
		err := grow(setup(t), grown+1-2049-len("type"), func(in *types.UpdateItemInput) {
			in.UpdateExpression = "SET fill2 = :v, #t = :t"
			in.ExpressionAttributeNames = map[string]string{"#t": "type"}
			in.ExpressionAttributeValues[":t"] = sizedS(2049)
		})
		require.ErrorContains(t, err, updateItemSizeMsg)

		err = grow(setup(t), grown-len("type"), func(in *types.UpdateItemInput) {
			in.UpdateExpression = "SET fill2 = :v, #t = :t"
			in.ExpressionAttributeNames = map[string]string{"#t": "type"}
			in.ExpressionAttributeValues[":t"] = &types.Item{S: new("")}
		})
		require.ErrorContains(t, err, "attempted to update a secondary index key to a value that is not supported")
	})
}

func TestValidateBatchWriteItemSize(t *testing.T) {
	table := ikTable(t)
	lookup := func(string) (*Table, bool) { return table, true }
	put := func(item map[string]*types.Item) WriteRequest { return WriteRequest{Put: item} }
	over := func(extra map[string]*types.Item) WriteRequest { return put(bigItem(maxItemBytes+1, extra)) }
	other := func(name string) map[string]*types.Item { return ikItem(map[string]*types.Item{"name": {S: &name}}) }
	del := WriteRequest{Delete: map[string]*types.Item{"id": {S: new("a")}, "name": {S: new("n")}}}

	cases := []struct {
		name     string
		requests []WriteRequest
		want     string
	}{
		{"at the limit", []WriteRequest{put(bigItem(maxItemBytes, nil))}, ""},
		{"over", []WriteRequest{over(nil)}, putItemSizeMsg},
		{"second over", []WriteRequest{put(other("1")), over(map[string]*types.Item{"name": {S: new("2")}})}, putItemSizeMsg},
		{"over a hash key over the limit", []WriteRequest{over(map[string]*types.Item{"id": sizedS(2049)})}, putItemSizeMsg},
		{"over a missing key attribute", []WriteRequest{put(func() map[string]*types.Item {
			i := ikItem(nil)
			delete(i, "name")

			return sizedItem(maxItemBytes+1, i)
		}())}, putItemSizeMsg},
		{"over, then a key over the limit", []WriteRequest{over(nil), put(ikItem(map[string]*types.Item{"id": sizedS(2049)}))}, putItemSizeMsg},
		{"a key over the limit, then over", []WriteRequest{put(ikItem(map[string]*types.Item{"id": sizedS(2049)})), over(map[string]*types.Item{"name": {S: new("2")}})}, putItemSizeMsg},
		{"a missing key, then over", []WriteRequest{put(map[string]*types.Item{"id": {S: new("a")}}), over(map[string]*types.Item{"name": {S: new("2")}})}, putItemSizeMsg},
		{"a duplicate, then over", []WriteRequest{put(other("1")), put(other("1")), over(map[string]*types.Item{"name": {S: new("2")}})}, putItemSizeMsg},
		{"over, then a duplicate", []WriteRequest{over(nil), del}, putItemSizeMsg},
		{"over, then an invalid number", []WriteRequest{over(nil), put(ikItem(map[string]*types.Item{"name": {S: new("2")}, "x": {N: new("abc")}}))}, putItemSizeMsg},
		{"an invalid number, then over", []WriteRequest{put(ikItem(map[string]*types.Item{"name": {S: new("2")}, "x": {N: new("abc")}})), over(nil)}, "cannot be converted into a number"},
		{"a delete is not sized", []WriteRequest{del}, ""},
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

func TestValidateWriteValuesItemSize(t *testing.T) {
	put := func(item map[string]*types.Item) WriteValues {
		return WriteValues{Operations: 1, Put: true, Item: item}
	}
	over := put(bigItem(maxItemBytes+1, nil))
	// the Key of an Update, a Delete or a ConditionCheck is never sized
	key := WriteValues{Operations: 1, Item: bigItem(maxItemBytes+1, nil)}
	badNumber := put(ikItem(map[string]*types.Item{"x": {N: new("abc")}}))

	require.NoError(t, ValidateWriteValues([]WriteValues{put(bigItem(maxItemBytes, nil))}))
	require.NoError(t, ValidateWriteValues([]WriteValues{key}))
	require.ErrorContains(t, ValidateWriteValues([]WriteValues{over}), putItemSizeMsg)
	require.ErrorContains(t, ValidateWriteValues([]WriteValues{put(ikItem(nil)), over}), putItemSizeMsg)

	// per item, in request order: the operation count, the numbers, then the size
	require.ErrorContains(t, ValidateWriteValues([]WriteValues{over, badNumber}), putItemSizeMsg)
	require.ErrorContains(t, ValidateWriteValues([]WriteValues{badNumber, over}), "cannot be converted into a number")
	require.ErrorContains(t, ValidateWriteValues([]WriteValues{over, {Operations: 0}}), putItemSizeMsg)
	require.ErrorContains(t, ValidateWriteValues([]WriteValues{{Operations: 0}, over}), msgTransactWriteNoOp)

	err := ValidateWriteValues([]WriteValues{over})
	require.Empty(t, CancellationCodeOf(err), "it is an error of the whole request")
}

// A put of a TransactWriteItems has been sized by ValidateWriteValues, so PutInTransaction does not
// size the item a second time; Put does.
func TestPutInTransactionDoesNotSizeTheItemAgain(t *testing.T) {
	over := bigItem(maxItemBytes+1, nil)

	_, err := ikTable(t).Put(&types.PutItemInput{Item: over})
	require.ErrorContains(t, err, putItemSizeMsg)

	table := ikTable(t)

	_, err = table.PutInTransaction(&types.PutItemInput{Item: over})
	require.NoError(t, err)
	require.Len(t, table.Data, 1)
}

// The value bound to an expression placeholder is size-checked by DynamoDB Local only when it is a
// list or a map, and as an item: a list counts the sizes of its elements with no overhead of its
// own, a map the names and the values; nested lists and maps use the item rules. A string, a binary
// and a set are not checked. Local has no stable order between the size and the numbers and the empty
// sets (#341); minidyn checks the numbers and sets first and the size second. Over 409600 bytes is "ExpressionAttributeValues contains invalid
// value: Item size has exceeded the maximum allowed size for key :v".
func TestValidateExpressionValuesSize(t *testing.T) {
	const want = "ExpressionAttributeValues contains invalid value: " + putItemSizeMsg + " for key :v"

	list := func(elems ...*types.Item) *types.Item { return &types.Item{L: elems} }
	mp := func(m map[string]*types.Item) *types.Item { return &types.Item{M: m} }

	cases := []struct {
		name  string
		value *types.Item
		over  bool
	}{
		{"list at the limit", list(sizedS(maxItemBytes)), false},
		{"list over", list(sizedS(maxItemBytes + 1)), true},
		{"list of binary over", list(sizedB(maxItemBytes + 1)), true},
		{"map at the limit", mp(map[string]*types.Item{"k": sizedS(maxItemBytes - 1)}), false},
		{"map over", mp(map[string]*types.Item{"k": sizedS(maxItemBytes)}), true},
		{"map with a longer name at the limit", mp(map[string]*types.Item{"kkkkk": sizedS(maxItemBytes - 5)}), false},
		{"map with a longer name over", mp(map[string]*types.Item{"kkkkk": sizedS(maxItemBytes - 4)}), true},
		{"nested list at the limit", list(list(sizedS(maxItemBytes - 4))), false},
		{"nested list over", list(list(sizedS(maxItemBytes - 3))), true},
		{"list with a number at the limit", list(&types.Item{N: new("12")}, sizedS(maxItemBytes-2)), false},
		{"list with a number over", list(&types.Item{N: new("12")}, sizedS(maxItemBytes-1)), true},
		{"string over is not checked", sizedS(maxItemBytes + 1), false},
		{"binary over is not checked", sizedB(maxItemBytes + 1), false},
		{"string set over is not checked", &types.Item{SS: []*string{sizedS(maxItemBytes + 1).S}}, false},
		{"binary set over is not checked", &types.Item{BS: [][]byte{make([]byte, maxItemBytes+1)}}, false},
	}

	for _, tt := range cases {
		t.Run(tt.name, func(t *testing.T) {
			err := validateExpressionValues(map[string]*types.Item{":v": tt.value})
			if !tt.over {
				require.NoError(t, err)

				return
			}

			require.ErrorContains(t, err, want)
		})
	}

	// minidyn checks the numbers and the sets before the size, in any value: Local's order is not
	// stable (#341), and sizing an unvalidated value would cost time and memory (a huge exponent)
	big := list(sizedS(maxItemBytes + 1))
	require.ErrorContains(t, validateExpressionValues(map[string]*types.Item{":z": big, ":a": {N: new("abc")}}), "cannot be converted into a number")
	require.ErrorContains(t, validateExpressionValues(map[string]*types.Item{":z": big, ":a": {SS: []*string{}}}), "may not be empty")
	// with several values over the limit, the lowest name is reported, whatever the map order
	require.ErrorContains(t, validateExpressionValues(map[string]*types.Item{":z": big, ":a": big}), "Item size has exceeded the maximum allowed size for key :a")
	require.ErrorContains(t, validateExpressionValues(map[string]*types.Item{":z": {M: map[string]*types.Item{"k": sizedS(maxItemBytes), "j": {N: new("abc")}}}}), "cannot be converted into a number")
}

// The numbers and the sets of the placeholder values are checked before their size (#341 says
// Local's order is not stable), so a value that is not a number is never sized.
func TestValidateExpressionValues_NumbersAndSetsBeforeSize(t *testing.T) {
	big := &types.Item{L: []*types.Item{sizedS(maxItemBytes - 6), {N: new("abc")}}}

	// a list just under the limit with a bad number: the number error, not the size error
	near := &types.Item{L: []*types.Item{sizedS(409590), {N: new("abc")}}}
	err := validateExpressionValues(map[string]*types.Item{":v": near})
	require.ErrorContains(t, err, "A value provided cannot be converted into a number")
	require.NotContains(t, err.Error(), "Item size")

	err = validateExpressionValues(map[string]*types.Item{":v": big})
	require.ErrorContains(t, err, "cannot be converted into a number")

	// a binary set with a nil member, next to an oversized list
	over := &types.Item{L: []*types.Item{sizedS(maxItemBytes + 1)}}
	err = validateExpressionValues(map[string]*types.Item{":b": {BS: [][]byte{nil}}, ":c": over})
	require.Error(t, err)
	require.NotContains(t, err.Error(), "Item size")

	// a huge exponent is rejected as an overflow before the value is sized
	huge := &types.Item{L: []*types.Item{{N: new("1e1000000")}}}
	require.ErrorContains(t, validateExpressionValues(map[string]*types.Item{":v": huge}), "Number overflow")

	// and it is not sized: sizing the number allocates about 10 MB in about 50 allocations
	values := map[string]*types.Item{":v": huge}
	allocs := testing.AllocsPerRun(20, func() { _ = validateExpressionValues(values) })
	require.LessOrEqual(t, allocs, 20.0)
}

// An empty placeholder key is a name like any other: it is reported, and as the lowest one.
func TestValidateExpressionValuesSize_EmptyKey(t *testing.T) {
	big := &types.Item{L: []*types.Item{sizedS(maxItemBytes + 1)}}

	err := validateExpressionValuesSize(map[string]*types.Item{"": big})
	require.ErrorContains(t, err, "Item size has exceeded the maximum allowed size for key  |")

	for range 50 {
		err = validateExpressionValuesSize(map[string]*types.Item{"": big, ":z": big})
		require.ErrorContains(t, err, "maximum allowed size for key  |")
	}
}

package core

import (
	"fmt"
	"maps"
	"slices"
	"strconv"
	"strings"
	"testing"

	"github.com/stretchr/testify/require"
	"github.com/truora/minidyn/interpreter"
	"github.com/truora/minidyn/types"
)

// The expression limits of the AWS documentation, which DynamoDB Local enforces (#140), and the
// text it gives an empty placeholder key (#362). Each is checked before any item is read.

const (
	sizeCond   = "Invalid ConditionExpression: Expression size has exceeded the maximum allowed size; expression size: "
	sizeFilter = "Invalid FilterExpression: Expression size has exceeded the maximum allowed size; expression size: "
	sizeKeyCnd = "Invalid KeyConditionExpression: Expression size has exceeded the maximum allowed size; expression size: "
	sizeUpdate = "Invalid UpdateExpression: Expression size has exceeded the maximum allowed size;"
	sizeProj   = "Invalid ProjectionExpression: Expression size has exceeded the maximum allowed size;"
	emptyKey   = "The expression attribute map contains an empty key;"
	longName   = "ExpressionAttributeNames contains invalid key: The expression attribute map contains a key that is too long; size of key: "
	longValue  = "ExpressionAttributeValues contains invalid key: The expression attribute map contains a key that is too long;"
	namesBig   = "ExpressionAttributeNames exceeds max size"
	valuesBig  = "ExpressionAttributeValues exceeds max size"
)

func spaces(base string, n int) string { return base + strings.Repeat(" ", n) }

func TestSearchData_expressionLimits(t *testing.T) {
	s := func(v string) *types.Item { return &types.Item{S: &v} }
	id := map[string]*types.Item{":id": s("001")}
	bigFilter := spaces("attribute_exists(a)", 5000)
	bigProj := spaces("a", 5000)
	bigKey := spaces("id = :id", 5000)

	tests := []struct {
		name string
		in   QueryInput
		want string
	}{
		{"ScanBigFilter", QueryInput{Scan: true, FilterExpression: bigFilter}, sizeFilter + "5019"},
		{"ScanBigProjection", QueryInput{Scan: true, ProjectionExpression: bigProj}, sizeProj},
		{"QueryBigKeyCondition", QueryInput{KeyConditionExpression: bigKey, ExpressionAttributeValues: id}, sizeKeyCnd + "5008"},
		{"QueryBigFilterBeforeBigProjection", QueryInput{KeyConditionExpression: "id = :id", FilterExpression: bigFilter, ProjectionExpression: bigProj, ExpressionAttributeValues: id}, sizeFilter + "5019"},
		{"QueryBigProjectionBeforeBigKeyCondition", QueryInput{KeyConditionExpression: bigKey, ProjectionExpression: bigProj, ExpressionAttributeValues: id}, sizeProj},
		{"BigFilterBeforeItsSyntax", QueryInput{Scan: true, FilterExpression: spaces("(((", 5000)}, sizeFilter + "5003"},
		{"BigFilterBeforeItsUndeclaredName", QueryInput{Scan: true, FilterExpression: spaces("attribute_exists(#n)", 5000)}, sizeFilter + "5020"},
		{"BigFilterBeforeItsUndefinedValue", QueryInput{Scan: true, FilterExpression: spaces("a = :v", 5000)}, sizeFilter + "5006"},
		{"BigFilterBeforeUnusedNames", QueryInput{Scan: true, FilterExpression: bigFilter, Aliases: map[string]string{"#u": "a"}}, sizeFilter + "5019"},
		{"BigProjectionBeforeUnusedValues", QueryInput{KeyConditionExpression: "id = :id", ProjectionExpression: bigProj, ExpressionAttributeValues: map[string]*types.Item{":id": s("1"), ":u": s("1")}}, sizeProj},
		{"FilterSyntaxBeforeBigProjection", QueryInput{Scan: true, FilterExpression: "(((", ProjectionExpression: bigProj}, "Invalid FilterExpression: Syntax error"},
		{"FilterUndeclaredBeforeBigProjection", QueryInput{Scan: true, FilterExpression: "attribute_exists(#n)", ProjectionExpression: bigProj}, "Invalid FilterExpression: An expression attribute name used in the document path is not defined; attribute name: #n"},
		{"LimitBeforeBigFilter", QueryInput{Scan: true, FilterExpression: bigFilter, Limit: -1}, "Limit must be greater than or equal to 1"},
		{"UnknownIndexBeforeBigFilter", QueryInput{Scan: true, FilterExpression: bigFilter, Index: "nope"}, "The table does not have the specified index: nope"},
		{"InvalidNameKeyBeforeBigFilter", QueryInput{Scan: true, FilterExpression: bigFilter, Aliases: map[string]string{"#a-b": "a"}}, `ExpressionAttributeNames contains invalid key: Syntax error; key: "#a-b"`},
		{"EmptyNameKey", QueryInput{Scan: true, FilterExpression: "a = a", Aliases: map[string]string{"": "a"}}, "ExpressionAttributeNames contains invalid key: " + emptyKey},
		{"EmptyValueKey", QueryInput{Scan: true, FilterExpression: "a = a", ExpressionAttributeValues: map[string]*types.Item{"": s("x")}}, "ExpressionAttributeValues contains invalid key: " + emptyKey},
		{"EmptyNameKeyBeforeEmptyValueKey", QueryInput{Scan: true, FilterExpression: "a = a", Aliases: map[string]string{"": "a"}, ExpressionAttributeValues: map[string]*types.Item{"": s("x")}}, "ExpressionAttributeNames contains invalid key: " + emptyKey},
		{"EmptyNameKeyBeforeBigFilter", QueryInput{Scan: true, FilterExpression: bigFilter, Aliases: map[string]string{"": "a"}}, emptyKey},
		{"EmptyNameKeyBeforeItsFilterSyntax", QueryInput{Scan: true, FilterExpression: "(((", Aliases: map[string]string{"": "a"}}, emptyKey},
		{"EmptyNameKeyOnItsOwn", QueryInput{Scan: true, Aliases: map[string]string{"": "a"}}, "ExpressionAttributeNames can only be specified when using expressions"},
		{"EmptyValueKeyBeforeUndefinedValue", QueryInput{KeyConditionExpression: "id = :id", ExpressionAttributeValues: map[string]*types.Item{"": s("x")}}, emptyKey},
		{"EmptyValueKeyBeforeInvalidNumber", QueryInput{Scan: true, FilterExpression: "a = :n", ExpressionAttributeValues: map[string]*types.Item{"": s("x"), ":n": {N: new("x")}}}, emptyKey},
		{"LongNameKey", QueryInput{Scan: true, FilterExpression: "a = a", Aliases: map[string]string{"#" + strings.Repeat("a", 255): "a"}}, longName + "256"},
		{"LongValueKey", QueryInput{Scan: true, FilterExpression: "a = a", ExpressionAttributeValues: map[string]*types.Item{":" + strings.Repeat("a", 255): s("x")}}, longValue},
		{"ValuesTooBig", QueryInput{Scan: true, FilterExpression: "a = :v", ExpressionAttributeValues: map[string]*types.Item{":v": s(strings.Repeat("x", 2*1024*1024-1))}}, valuesBig},
		{"ValuesTooBigBeforeFilterSyntax", QueryInput{Scan: true, FilterExpression: "(((", ExpressionAttributeValues: map[string]*types.Item{":v": s(strings.Repeat("x", 2*1024*1024))}}, valuesBig},
		{"ValuesTooBigAfterInvalidNumber", QueryInput{Scan: true, FilterExpression: "a = :v AND b = :n", ExpressionAttributeValues: map[string]*types.Item{":v": s(strings.Repeat("x", 2*1024*1024)), ":n": {N: new("x")}}}, "The parameter cannot be converted to a numeric value: x"},
		{"NamesTooBig", QueryInput{Scan: true, FilterExpression: "attribute_exists(#a)", Aliases: bigNames(33)}, namesBig},
		{"NamesTooBigBeforeValues", QueryInput{Scan: true, FilterExpression: "a = :v", Aliases: bigNames(33), ExpressionAttributeValues: map[string]*types.Item{":v": s(strings.Repeat("x", 2*1024*1024))}}, namesBig},
	}

	for _, withItem := range []bool{false, true} {
		table, err := createPokemonTable()
		require.NoError(t, err)

		if withItem {
			_, err = table.Put(&types.PutItemInput{Item: createPokemon(pokemon{ID: "001", Type: "grass", Name: "Bulbasaur"}), TableName: &table.Name})
			require.NoError(t, err)
		}

		for _, tt := range tests {
			t.Run(tt.name+strconv.FormatBool(withItem), func(t *testing.T) {
				in := tt.in
				in.ScanIndexForward = true

				_, err := table.SearchData(in)
				require.Error(t, err)
				require.Contains(t, err.Error(), tt.want)
			})
		}
	}
}

// bigNames is n distinct aliases of 65535 bytes, the longest a name can be, to reach 2 MiB.
func bigNames(n int) map[string]string {
	m := make(map[string]string, n)
	for i := range n {
		m["#a"+strconv.Itoa(i)] = fmt.Sprintf("%05d", i) + strings.Repeat("a", 65530)
	}

	return m
}

// Local's limits are inclusive: 4096 bytes of expression, 255 bytes of placeholder, 2 MiB of
// names or of values (the keys counted with their values).
func TestSearchData_expressionLimitsAreInclusive(t *testing.T) {
	table, err := createPokemonTable()
	require.NoError(t, err)

	s := func(v string) *types.Item { return &types.Item{S: &v} }
	search := func(in QueryInput) error {
		in.Scan, in.ScanIndexForward = true, true
		_, err := table.SearchData(in)

		return err
	}

	require.NoError(t, search(QueryInput{FilterExpression: spaces("attribute_exists(a)", 4096-19)}))
	require.NoError(t, search(QueryInput{ProjectionExpression: spaces("a", 4095)}))
	require.NoError(t, search(QueryInput{FilterExpression: "a = b", Aliases: map[string]string{"#" + strings.Repeat("a", 254): "a"}, ProjectionExpression: "#" + strings.Repeat("a", 254)}))
	require.NoError(t, search(QueryInput{FilterExpression: "a = :" + strings.Repeat("a", 254), ExpressionAttributeValues: map[string]*types.Item{":" + strings.Repeat("a", 254): s("x")}}))
	// 2 MiB exactly: the key ":v" and its 2 MiB - 2 bytes pass the 2 MiB check of the map and meet the
	// 1 MiB one of the request (#468).
	require.ErrorContains(t, search(QueryInput{FilterExpression: "a = :v", ExpressionAttributeValues: map[string]*types.Item{":v": s(strings.Repeat("x", 2*1024*1024-2))}}), "Invalid FilterExpression: Expression size has exceeded")

	require.ErrorContains(t, search(QueryInput{FilterExpression: spaces("attribute_exists(a)", 4097-19)}), sizeFilter+"4097")
	require.ErrorContains(t, search(QueryInput{ProjectionExpression: spaces("a", 4096)}), sizeProj)
	require.ErrorContains(t, search(QueryInput{FilterExpression: "a = :v", ExpressionAttributeValues: map[string]*types.Item{":v": s(strings.Repeat("x", 2*1024*1024-1))}}), valuesBig)

	// The names: 31 of 65535 bytes, and a last one that brings the total to 2 MiB exactly.
	names := bigNames(31)
	total := len("#last")

	for k, v := range names {
		total += len(k) + len(v)
	}

	names["#last"] = strings.Repeat("b", 2*1024*1024-total)
	used := slices.Sorted(maps.Keys(names))

	// An expression over 4096 bytes would come first, so the names go in a short projection.
	proj := strings.Join(used, ",")
	require.Less(t, len(proj), 4096)
	require.ErrorContains(t, search(QueryInput{ProjectionExpression: proj, Aliases: names}), "Invalid ProjectionExpression: Expression size has exceeded")

	names["#last"] += "b"
	require.ErrorContains(t, search(QueryInput{ProjectionExpression: proj, Aliases: names}), namesBig)
}

func TestGetItem_expressionLimits(t *testing.T) {
	table, err := createPokemonTable()
	require.NoError(t, err)

	key := map[string]*types.Item{"id": {S: new("001")}, "name": {S: new("Bulbasaur")}}
	badKey := map[string]*types.Item{"id": {S: new("001")}}

	// The projection is checked before the key, its size first.
	_, err = table.GetItem(badKey, new(spaces("a,,", 5000)), nil)
	require.ErrorContains(t, err, sizeProj)

	_, err = table.GetItem(key, new(spaces("#n", 5000)), nil)
	require.ErrorContains(t, err, sizeProj)

	_, err = table.GetItem(key, new("#u"), map[string]string{"#u": "a"})
	require.NoError(t, err)

	_, err = table.GetItem(badKey, new("a"), bigNames(33))
	require.ErrorContains(t, err, namesBig)

	_, err = batchGetOne(table, []map[string]*types.Item{key}, new(spaces("a", 5000)), nil)
	require.ErrorContains(t, err, sizeProj)

	// A batch validates its keys before the projection.
	_, err = batchGetOne(table, []map[string]*types.Item{badKey}, new(spaces("a", 5000)), nil)
	require.Error(t, err)
	require.NotContains(t, err.Error(), sizeProj)

	_, err = batchGetOne(table, []map[string]*types.Item{key}, new("a"), bigNames(33))
	require.ErrorContains(t, err, namesBig)
}

func TestWrites_expressionLimits(t *testing.T) {
	table, err := createPokemonTable()
	require.NoError(t, err)

	s := func(v string) *types.Item { return &types.Item{S: &v} }
	key := map[string]*types.Item{"id": s("001"), "name": s("Bulbasaur")}
	item := createPokemon(pokemon{ID: "001", Type: "grass", Name: "Bulbasaur"})
	bigCond := spaces("attribute_exists(id)", 5000)
	bigUpdate := spaces("REMOVE zz", 5000)
	cond := func(c string) *string { return &c }

	tests := []struct {
		name string
		run  func() error
		want string
	}{
		{"PutBigCondition", func() error {
			_, err := table.Put(&types.PutItemInput{Item: item, ConditionExpression: cond(bigCond)})
			return err
		}, sizeCond + "5020"},
		{"PutBigConditionBeforeSyntax", func() error {
			_, err := table.Put(&types.PutItemInput{Item: item, ConditionExpression: cond(spaces("(((", 5000))})
			return err
		}, sizeCond + "5003"},
		{"PutBigConditionBeforeUndeclaredName", func() error {
			_, err := table.Put(&types.PutItemInput{Item: item, ConditionExpression: cond(spaces("attribute_exists(#n)", 5000))})
			return err
		}, sizeCond + "5020"},
		{"PutValuesTooBig", func() error {
			_, err := table.Put(&types.PutItemInput{Item: item, ConditionExpression: cond("a = :v"), ExpressionAttributeValues: map[string]*types.Item{":v": s(strings.Repeat("x", 2*1024*1024))}})
			return err
		}, valuesBig},
		{"PutNamesTooBig", func() error {
			_, err := table.Put(&types.PutItemInput{Item: item, ConditionExpression: cond("attribute_exists(#a)"), ExpressionAttributeNames: bigNames(33)})
			return err
		}, namesBig},
		{"UpdateBigUpdate", func() error {
			_, err := table.Update(&types.UpdateItemInput{Key: key, UpdateExpression: bigUpdate})
			return err
		}, sizeUpdate},
		{"UpdateBigUpdateBeforeConditionSyntax", func() error {
			_, err := table.Update(&types.UpdateItemInput{Key: key, UpdateExpression: bigUpdate, ConditionExpression: cond("(((")})
			return err
		}, sizeUpdate},
		{"UpdateSyntaxBeforeBigCondition", func() error {
			_, err := table.Update(&types.UpdateItemInput{Key: key, UpdateExpression: "SET", ConditionExpression: cond(bigCond)})
			return err
		}, "Invalid UpdateExpression: Syntax error"},
		{"UpdateUndefinedValueBeforeBigCondition", func() error {
			_, err := table.Update(&types.UpdateItemInput{Key: key, UpdateExpression: "SET a = :v", ConditionExpression: cond(bigCond)})
			return err
		}, "Invalid UpdateExpression: An expression attribute value used in expression is not defined; attribute value: :v"},
		{"UpdateBigCondition", func() error {
			_, err := table.Update(&types.UpdateItemInput{Key: key, UpdateExpression: "REMOVE zz", ConditionExpression: cond(bigCond)})
			return err
		}, sizeCond + "5020"},
		{"UpdateBadKeyBeforeBigUpdate", func() error {
			_, err := table.Update(&types.UpdateItemInput{Key: map[string]*types.Item{"id": s("1")}, UpdateExpression: bigUpdate})
			return err
		}, "The number of conditions on the keys is invalid"},
		{"DeleteBigCondition", func() error {
			_, err := table.Delete(&types.DeleteItemInput{Key: key, ConditionExpression: cond(bigCond)})
			return err
		}, sizeCond + "5020"},
		{"DeleteValuesTooBig", func() error {
			_, err := table.Delete(&types.DeleteItemInput{Key: key, ConditionExpression: cond("a = :v"), ExpressionAttributeValues: map[string]*types.Item{":v": s(strings.Repeat("x", 2*1024*1024))}})
			return err
		}, valuesBig},
		{"ConditionCheckBigCondition", func() error {
			_, err := table.MatchConditionCheck(bigCond, nil, nil, item)
			return err
		}, sizeCond + "5020"},
		{"ConditionCheckValuesTooBig", func() error {
			_, err := table.MatchConditionCheck("a = :v", nil, map[string]*types.Item{":v": s(strings.Repeat("x", 2*1024*1024))}, item)
			return err
		}, valuesBig},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			err := tt.run()
			if tt.want == "" {
				require.NoError(t, err)

				return
			}

			require.ErrorContains(t, err, tt.want)
		})
	}
}

func TestValidateWriteValues_expressionLimits(t *testing.T) {
	s := func(v string) *types.Item { return &types.Item{S: &v} }
	big := spaces("a = b", 5000)
	cond := func(e string) []interpreter.LabeledExpression {
		return []interpreter.LabeledExpression{{Label: "ConditionExpression", Expression: e}}
	}
	// A condition that is "" is one the request did not send, as LabeledWriteExpressions leaves it
	// out: a sent "" is an error (#336).
	upd := func(u, c string) []interpreter.LabeledExpression {
		if c == "" {
			return []interpreter.LabeledExpression{{Label: "UpdateExpression", Expression: u}}
		}

		return []interpreter.LabeledExpression{{Label: "UpdateExpression", Expression: u}, {Label: "ConditionExpression", Expression: c}}
	}

	tests := []struct {
		name string
		op   WriteValues
		want string
	}{
		{"BigCondition", WriteValues{Operations: 1, Sized: cond(big)}, sizeCond + "5005"},
		{"BigUpdate", WriteValues{Operations: 1, Sized: upd(spaces("REMOVE a", 5000), "")}, sizeUpdate},
		{"BigConditionOfUpdate", WriteValues{Operations: 1, Sized: upd("REMOVE a", big)}, sizeCond + "5005"},
		{"InvalidNumberBeforeBig", WriteValues{Operations: 1, Sized: cond(big), Expression: map[string]*types.Item{":n": {N: new("x")}}}, "The parameter cannot be converted to a numeric value: x"},
		{"EmptyNameValueBeforeBig", WriteValues{Operations: 1, Sized: cond(big), Names: map[string]string{"#n": ""}}, "Empty attribute name for key #n"},
		{"ValuesTooBigBeforeBig", WriteValues{Operations: 1, Sized: cond(big), Expression: map[string]*types.Item{":v": s(strings.Repeat("x", 2*1024*1024))}}, valuesBig},
		{"BigBeforeItemNumber", WriteValues{Operations: 1, Sized: cond(big), Item: map[string]*types.Item{"n": {N: new("x")}}}, sizeCond + "5005"},
		{"BigBeforeItemSize", WriteValues{Operations: 1, Put: true, Sized: cond(big), Item: map[string]*types.Item{"b": s(strings.Repeat("x", 410000))}}, sizeCond + "5005"},
		{"ValuesTooBig", WriteValues{Operations: 1, Expressions: []string{"a = :v"}, Expression: map[string]*types.Item{":v": s(strings.Repeat("x", 2*1024*1024))}}, valuesBig},
		{"NamesTooBig", WriteValues{Operations: 1, Expressions: []string{"attribute_exists(#a)"}, Names: bigNames(33)}, namesBig},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			require.ErrorContains(t, ValidateWriteValues([]WriteValues{tt.op}), tt.want)
		})
	}

	require.NoError(t, ValidateWriteValues([]WriteValues{{Operations: 1, Sized: cond(spaces("a = b", 4091))}}))

	// An item is checked in full before the next, so a big expression in a later item comes after
	// the numbers of an earlier one.
	err := ValidateWriteValues([]WriteValues{
		{Operations: 1, Expressions: []string{"a = :n"}, Expression: map[string]*types.Item{":n": {N: new("x")}}},
		{Operations: 1, Sized: cond(big)},
	})
	require.ErrorContains(t, err, "The parameter cannot be converted to a numeric value: x")
}

func TestLabeledWriteExpressions(t *testing.T) {
	update, condition := "REMOVE a", "attribute_exists(a)"

	require.Empty(t, LabeledWriteExpressions(nil, nil))
	require.Equal(t, []interpreter.LabeledExpression{{Label: "ConditionExpression", Expression: condition}}, LabeledWriteExpressions(nil, &condition))
	require.Equal(t, []interpreter.LabeledExpression{
		{Label: "UpdateExpression", Expression: update}, {Label: "ConditionExpression", Expression: condition},
	}, LabeledWriteExpressions(&update, &condition))
}

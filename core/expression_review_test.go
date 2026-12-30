package core

import (
	"strings"
	"testing"

	"github.com/stretchr/testify/require"
	"github.com/truora/minidyn/interpreter"
	"github.com/truora/minidyn/types"
)

// A Put reports the entries of ExpressionAttributeNames, and the primary key of the item, before
// the 2 MiB of the names and values, as DynamoDB Local does (#140).
func TestPut_attributesSizeComesAfterNamesAndKey(t *testing.T) {
	table, err := createPokemonTable()
	require.NoError(t, err)

	item := createPokemon(pokemon{ID: "001", Type: "grass", Name: "Bulbasaur"})
	noKey := map[string]*types.Item{"type": {S: new("grass")}}
	bigName := map[string]string{"#a": strings.Repeat("a", 2200000)}
	bigValues := map[string]*types.Item{":v": {S: new(strings.Repeat("x", 2200000))}}

	tests := []struct {
		name  string
		input types.PutItemInput
		want  string
	}{
		{"NameValueTooLong", types.PutItemInput{Item: item, ConditionExpression: new("attribute_not_exists(#a)"), ExpressionAttributeNames: bigName}, "Attribute name is too large, must be less than 65536 bytes"},
		{"MissingKeyBeforeValues", types.PutItemInput{Item: noKey, ConditionExpression: new("a = :v"), ExpressionAttributeValues: bigValues}, "One of the required keys was not given a value"},
		{"MissingKeyBeforeNames", types.PutItemInput{Item: noKey, ConditionExpression: new("attribute_not_exists(#a)"), ExpressionAttributeNames: bigName}, "One of the required keys was not given a value"},
		{"ValuesTooBig", types.PutItemInput{Item: item, ConditionExpression: new("a = :v"), ExpressionAttributeValues: bigValues}, valuesBig},
		{"NamesTooBig", types.PutItemInput{Item: item, ConditionExpression: new("attribute_not_exists(#a)"), ExpressionAttributeNames: bigNames(33)}, namesBig},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			_, err := table.Put(&tt.input)
			require.ErrorContains(t, err, tt.want)
		})
	}
}

// MatchConditionCheck, the entry point of a ConditionCheck for callers of core, checks the numbers
// and the 2 MiB of the values before the size of the condition, and leaves the size of a text a
// native matcher owns alone (#140).
func TestMatchConditionCheck_orderAndNativeMatcher(t *testing.T) {
	table, err := createPokemonTable()
	require.NoError(t, err)

	stored := createPokemon(pokemon{ID: "001", Type: "grass", Name: "Bulbasaur"})
	bigCond := spaces("a = :v", 5000)

	tests := []struct {
		name   string
		values map[string]*types.Item
		want   string
	}{
		{"InvalidNumberBeforeSize", map[string]*types.Item{":v": {N: new("x")}}, "cannot be converted to a numeric value"},
		{"ValuesTooBigBeforeSize", map[string]*types.Item{":v": {S: new(strings.Repeat("x", 2*1024*1024))}}, valuesBig},
		{"Size", map[string]*types.Item{":v": {S: new("x")}}, sizeCond + "5006"},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			_, checkErr := table.MatchConditionCheck(bigCond, nil, tt.values, stored)
			require.ErrorContains(t, checkErr, tt.want)
		})
	}

	// A native matcher owns its text, which is not DynamoDB syntax and has no 4096-byte limit.
	native := nativeOf(table)
	table.UseNativeInterpreter = true

	native.AddMatcher(table.Name, interpreter.ExpressionTypeConditional, bigCond, func(_, _ map[string]*types.Item) bool { return true })

	matched, err := table.MatchConditionCheck(bigCond, nil, nil, stored)
	require.NoError(t, err)
	require.True(t, matched)
}

// A blank expression, whitespace only, is an expression to DynamoDB: its size is checked in a
// TransactWriteItems item and its names are not "without an expression" (#140).
func TestValidateWriteValues_blankExpressionIsChecked(t *testing.T) {
	blank := []interpreter.LabeledExpression{{Label: "ConditionExpression", Expression: strings.Repeat(" ", 5000)}}

	require.ErrorContains(t, ValidateWriteValues([]WriteValues{{Operations: 1, Sized: blank}}), sizeCond+"5000")

	// With a bad entry of the names, it is the names that come first, so they were looked at.
	require.ErrorContains(t, ValidateWriteValues([]WriteValues{{Operations: 1, Sized: blank, Names: map[string]string{"#n": ""}}}), "Empty attribute name for key #n")

	// a blank expression passes its size and has a syntax error, reported in the item's turn (#444)
	small := []interpreter.LabeledExpression{{Label: "ConditionExpression", Expression: " "}}
	require.ErrorContains(t, ValidateWriteValues([]WriteValues{{Operations: 1, Sized: small}}), "Invalid ConditionExpression: Syntax error")
	require.ErrorContains(t, ValidateWriteValues([]WriteValues{{Operations: 1, Sized: small, Expression: map[string]*types.Item{"": {S: new("x")}}}}), emptyKey)
}

// attributeBytes counts the content of a value: the text of a string or string set member, the
// encoded size of a number or number set member (numberBytes), the bytes of a binary, one for a boolean or a null, and a list's elements and a map's names and
// values, with no overhead for the container. It is an int64 so that values sharing memory cannot
// wrap it on a 32-bit target.
func TestAttributeBytes(t *testing.T) {
	shared := &types.Item{S: new(strings.Repeat("x", 4096))}

	tests := []struct {
		name string
		v    *types.Item
		want int64
	}{
		{"nil", nil, 0},
		{"empty", &types.Item{}, 0},
		{"S", &types.Item{S: new("abc")}, 3},
		{"N", &types.Item{N: new("-12.5")}, 4},
		{"N38", &types.Item{N: new("12345678901234567890123456789012345678")}, 20},
		{"B", &types.Item{B: []byte{1, 2, 3, 4}}, 4},
		{"BOOL", &types.Item{BOOL: new(false)}, 1},
		{"NULL", &types.Item{NULL: new(true)}, 1},
		{"SS", &types.Item{SS: []*string{new("ab"), new("c"), nil}}, 3},
		{"NS", &types.Item{NS: []*string{new("10"), new("2.5"), nil}}, 5},
		{"NS38", &types.Item{NS: []*string{new("12345678901234567890123456789012345678"), new("7")}}, 22},
		{"BS", &types.Item{BS: [][]byte{{1, 2}, {3}}}, 3},
		{"L", &types.Item{L: []*types.Item{{S: new("ab")}, {N: new("7")}, {BOOL: new(true)}, nil}}, 5},
		{"M", &types.Item{M: map[string]*types.Item{"ab": {S: new("c")}, "d": {NULL: new(true)}}}, 5},
		{"nested", &types.Item{L: []*types.Item{{M: map[string]*types.Item{"k": {L: []*types.Item{{S: new("vv")}}}}}}}, 3},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			require.Equal(t, tt.want, types.AttributeBytes(tt.v))
		})
	}

	// 600000 references to one 4096-byte string are 2.4 GB, which wraps a 32-bit int.
	list := make([]*types.Item, 600000)
	for i := range list {
		list[i] = shared
	}

	require.Equal(t, int64(600000*4096), types.AttributeBytes(&types.Item{L: list}))
	require.Equal(t, int64(2+600000*4096), valuesSize(map[string]*types.Item{":v": {L: list}}))

	err := validateExpressionAttributesSize(nil, map[string]*types.Item{":v": {L: list}})
	require.ErrorContains(t, err, valuesBig)
	require.ErrorContains(t, err, "size: 2457600002")

	require.Equal(t, int64(7), namesSize(map[string]string{"#a": "bc", "#d": "e"}))
}

// validateReadExpressions checks the names of a read, their 2 MiB and the size of its projection
// before the key, as GetItem does (#140).
func TestValidateReadExpressions(t *testing.T) {
	checked, err := validateReadExpressions(new("a"), map[string]string{"#n": "x"})
	require.NoError(t, err)
	require.NotNil(t, checked)

	checked, err = validateReadExpressions(nil, nil)
	require.NoError(t, err)
	require.Nil(t, checked)

	// A projection sent as "" is an error, not no projection (#336).
	_, err = validateReadExpressions(new(""), nil)
	require.ErrorContains(t, err, "ValidationException: Invalid ProjectionExpression: The expression can not be empty;")

	readErr := func(expr string, names map[string]string) error {
		_, rErr := validateReadExpressions(&expr, names)

		return rErr
	}

	require.ErrorContains(t, readErr("a", map[string]string{"#n": ""}), "Empty attribute name for key #n")
	require.ErrorContains(t, readErr("a", bigNames(33)), namesBig)
	require.ErrorContains(t, readErr(spaces("a", 5000), nil), sizeProj)
	// the syntax of the projection comes before the key of the item (#181)
	require.ErrorContains(t, readErr("a b", nil), `Invalid ProjectionExpression: Syntax error; token: "b", near: "a b"`)
	// two paths that overlap are rejected with the projection's own problems, whatever the read (#435)
	require.ErrorContains(t, readErr("#n, x.y", map[string]string{"#n": "x"}),
		"ValidationException: Invalid ProjectionExpression: Two document paths overlap with each other; must remove or rewrite one of these paths; path one: [x], path two: [x, y]")
	require.NoError(t, readErr("x.y, x.z", nil))
}

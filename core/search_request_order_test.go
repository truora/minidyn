package core

import (
	"maps"
	"testing"

	"github.com/stretchr/testify/require"
	"github.com/truora/minidyn/interpreter"
	"github.com/truora/minidyn/types"
)

// Every Query or Scan request error is reported before an item is read, in DynamoDB Local's
// order, so a request fails the same way on an empty table and on a full one (#242).
func TestSearchData_requestErrorsComeBeforeAnyItemIsRead(t *testing.T) {
	const (
		limit      = "Limit must be greater than or equal to 1"
		filterSyn  = "Invalid FilterExpression: Syntax error"
		projSyn    = "Invalid ProjectionExpression: Syntax error"
		kcSyn      = "Invalid KeyConditionExpression: Syntax error"
		namesOnly  = "ExpressionAttributeNames can only be specified when using expressions"
		valuesOnly = "ExpressionAttributeValues can only be specified when using expressions"
		noKeyCond  = "Either the KeyConditions or KeyConditionExpression parameter must be specified in the request."
		undeclared = "Invalid FilterExpression: An expression attribute name used in the document path is not defined; attribute name: #n"
		undefined  = "Invalid FilterExpression: An expression attribute value used in expression is not defined; attribute value: :zz"
		unusedName = "Value provided in ExpressionAttributeNames unused in expressions: keys: {#u}"
		unusedVal  = "Value provided in ExpressionAttributeValues unused in expressions: keys: {:u}"

		emptyKeyCond    = "Invalid KeyConditionExpression: The expression can not be empty;"
		emptyFilter     = "Invalid FilterExpression: The expression can not be empty;"
		emptyProjection = "Invalid ProjectionExpression: The expression can not be empty;"
	)

	s := func(v string) *types.Item { return &types.Item{S: &v} }
	id := map[string]*types.Item{":id": s("001")}
	badStart := map[string]*types.Item{"zz": s("x")}

	tests := []struct {
		name string
		in   QueryInput
		want string
	}{
		{"ScanFilterSyntax", QueryInput{Scan: true, FilterExpression: "a = = b"}, filterSyn},
		{"ScanFilterOperands", QueryInput{Scan: true, FilterExpression: "attribute_exists(a, b)"}, "Invalid FilterExpression: Incorrect number of operands"},
		{"ScanProjectionSyntax", QueryInput{Scan: true, ProjectionExpression: "("}, projSyn},
		{"ScanLimitZero", QueryInput{Scan: true, Limit: 0, LimitSet: true}, limit},
		{"ScanLimitNegative", QueryInput{Scan: true, Limit: -1}, limit},
		{"QueryLimitZero", QueryInput{KeyConditionExpression: "id = :id", ExpressionAttributeValues: id, LimitSet: true}, limit},
		{"QueryLimitBeforeUnknownIndex", QueryInput{Index: "nope", Limit: -1}, limit},
		{"ScanUnknownIndexBeforeLimit", QueryInput{Scan: true, Index: "nope", Limit: -1}, "The table does not have the specified index: nope"},
		{"QueryNoKeyCondition", QueryInput{}, noKeyCond},
		{"ScanBlankFilter", QueryInput{Scan: true, FilterExpression: "   "}, filterSyn},
		{"ScanBlankProjection", QueryInput{Scan: true, ProjectionExpression: "   "}, projSyn},
		{"QueryBlankFilter", QueryInput{KeyConditionExpression: "id = :id", FilterExpression: "   ", ExpressionAttributeValues: id}, filterSyn},
		{"QueryBlankProjection", QueryInput{KeyConditionExpression: "id = :id", ProjectionExpression: "   ", ExpressionAttributeValues: id}, projSyn},
		{"QueryBlankKeyCondition", QueryInput{KeyConditionExpression: "   "}, kcSyn},
		{"QuerySingleNameKeyCondition", QueryInput{KeyConditionExpression: "id"}, kcSyn},
		{"ScanSingleNameFilter", QueryInput{Scan: true, FilterExpression: "a"}, filterSyn},
		{
			"ScanIgnoresKeyConditionForNames",
			QueryInput{Scan: true, KeyConditionExpression: "id = :id", ExpressionAttributeValues: id},
			valuesOnly,
		},
		{
			"ScanIgnoresKeyConditionForUnusedValue",
			QueryInput{
				Scan: true, KeyConditionExpression: "id = :id", FilterExpression: "a = :v",
				ExpressionAttributeValues: map[string]*types.Item{":v": s("x"), ":id": s("1")},
			},
			"unused in expressions: keys: {:id}",
		},
		{"QueryNoKeyConditionBeforeStartKey", QueryInput{ExclusiveStartKey: badStart}, noKeyCond},
		{"QueryKeyConditionSyntax", QueryInput{KeyConditionExpression: "id = = :id", ExpressionAttributeValues: id}, kcSyn},
		{
			"QueryKeyConditionSyntaxBeforeFilterKeyAttribute",
			QueryInput{KeyConditionExpression: "id = = :id", FilterExpression: "id = :id", ExpressionAttributeValues: id},
			kcSyn,
		},
		{
			"QueryFilterSyntaxBeforeKeyConditionSyntax",
			QueryInput{KeyConditionExpression: "id = = :id", FilterExpression: "a = = :id", ExpressionAttributeValues: id},
			filterSyn,
		},
		{
			"QueryProjectionSyntaxBeforeKeyConditionSyntax",
			QueryInput{KeyConditionExpression: "id = = :id", ProjectionExpression: "(", ExpressionAttributeValues: id},
			projSyn,
		},
		{
			"FilterUndeclaredNameFirstInText",
			QueryInput{Scan: true, FilterExpression: "#n = :zz", ExpressionAttributeValues: map[string]*types.Item{":v": s("x")}},
			undeclared,
		},
		{
			"FilterUndefinedValueFirstInText",
			QueryInput{Scan: true, FilterExpression: "a = :zz AND #n = :v", ExpressionAttributeValues: map[string]*types.Item{":v": s("x")}},
			undefined,
		},
		{
			"FilterUndefinedValueBeforeProjectionUndeclaredName",
			QueryInput{Scan: true, FilterExpression: "a = :zz", ProjectionExpression: "#n"},
			undefined,
		},
		{
			"FilterOperandsBeforeItsUndeclaredName",
			QueryInput{Scan: true, FilterExpression: "attribute_exists(a, b) AND #n = :v", ExpressionAttributeValues: map[string]*types.Item{":v": s("x")}},
			"Invalid FilterExpression: Incorrect number of operands",
		},
		{"ScanNamesWithoutExpression", QueryInput{Scan: true, Aliases: map[string]string{"#u": "a"}, Limit: -1}, namesOnly},
		{"ScanValuesWithoutFilter", QueryInput{Scan: true, ExpressionAttributeValues: id, ProjectionExpression: "a"}, valuesOnly},
		{"QueryNamesWithoutExpression", QueryInput{Aliases: map[string]string{"#u": "a"}}, namesOnly},
		{
			"QueryValuesWithoutFilterOrKeyCondition",
			QueryInput{ExpressionAttributeValues: id},
			valuesOnly + ": FilterExpression and KeyConditionExpression are null",
		},
		{"QueryLimitBeforeNamesWithoutExpression", QueryInput{Aliases: map[string]string{"#u": "a"}, Limit: -1}, limit},
		{
			"InvalidNameKey",
			QueryInput{Scan: true, FilterExpression: "a = a", Aliases: map[string]string{"#a-b": "a"}},
			`ExpressionAttributeNames contains invalid key: Syntax error; key: "#a-b"`,
		},
		{
			"InvalidValueKey",
			QueryInput{Scan: true, FilterExpression: "a = a", ExpressionAttributeValues: map[string]*types.Item{":a-b": s("x")}},
			`ExpressionAttributeValues contains invalid key: Syntax error; key: ":a-b"`,
		},
		{
			"InvalidNameKeyBeforeFilterSyntax",
			QueryInput{Scan: true, FilterExpression: "= :v", Aliases: map[string]string{"#a-b": "a"}, ExpressionAttributeValues: map[string]*types.Item{":v": s("x")}},
			`ExpressionAttributeNames contains invalid key: Syntax error; key: "#a-b"`,
		},
		{
			"FilterSyntaxBeforeUnusedValue",
			QueryInput{Scan: true, FilterExpression: "= :v", ExpressionAttributeValues: map[string]*types.Item{":v": s("x"), ":u": s("x")}},
			filterSyn,
		},
		{
			"UnusedNameBeforeUnusedValue",
			QueryInput{
				Scan: true, FilterExpression: "a = :v", Aliases: map[string]string{"#u": "a"},
				ExpressionAttributeValues: map[string]*types.Item{":v": s("x"), ":u": s("x")},
			},
			unusedName,
		},
		{
			"UnusedValueBeforeStartKey",
			QueryInput{
				Scan: true, FilterExpression: "a = :v", ExclusiveStartKey: badStart,
				ExpressionAttributeValues: map[string]*types.Item{":v": s("x"), ":u": s("x")},
			},
			unusedVal,
		},
		{
			"UnusedValueIsAPlaceholderNotASubstring",
			QueryInput{
				KeyConditionExpression: "id = :ids", ExpressionAttributeValues: map[string]*types.Item{":ids": s("1"), ":id": s("1")},
			},
			"Value provided in ExpressionAttributeValues unused in expressions: keys: {:id}",
		},
		// An expression sent as "" is read at its syntax step (#336): after the placeholder keys
		// and the numbers, in the order filter, projection, key condition, and it counts as an
		// expression for the names and values that need one.
		{"QueryEmptyKeyCondition", QueryInput{EmptyExpressions: types.KeyConditionExpr}, emptyKeyCond},
		{"ScanEmptyFilter", QueryInput{Scan: true, EmptyExpressions: types.FilterExpr}, emptyFilter},
		{"ScanEmptyProjection", QueryInput{Scan: true, EmptyExpressions: types.ProjectionExpr}, emptyProjection},
		{
			"ScanIgnoresEmptyKeyCondition",
			QueryInput{Scan: true, EmptyExpressions: types.KeyConditionExpr, Aliases: map[string]string{"#u": "a"}},
			namesOnly,
		},
		{
			"QueryEmptyFilterBeforeEmptyKeyCondition",
			QueryInput{EmptyExpressions: types.FilterExpr | types.KeyConditionExpr},
			emptyFilter,
		},
		{
			"QueryFilterSyntaxBeforeEmptyKeyCondition",
			QueryInput{FilterExpression: "= =", EmptyExpressions: types.KeyConditionExpr},
			filterSyn,
		},
		{
			"QueryEmptyFilterBeforeKeyConditionSyntax",
			QueryInput{KeyConditionExpression: "= =", EmptyExpressions: types.FilterExpr},
			emptyFilter,
		},
		{
			"QueryEmptyKeyConditionBeforeUnusedName",
			QueryInput{Aliases: map[string]string{"#u": "a"}, EmptyExpressions: types.KeyConditionExpr},
			emptyKeyCond,
		},
		{
			"QueryEmptyKeyConditionWithNamesIsNotNamesWithoutExpression",
			QueryInput{Aliases: map[string]string{"#u": "a"}, ExpressionAttributeValues: id, EmptyExpressions: types.KeyConditionExpr},
			emptyKeyCond,
		},
		{
			"QueryEmptyKeyConditionAfterInvalidNameKey",
			QueryInput{Aliases: map[string]string{"#a-b": "a"}, EmptyExpressions: types.KeyConditionExpr},
			`ExpressionAttributeNames contains invalid key: Syntax error; key: "#a-b"`,
		},
		{
			"QueryEmptyKeyConditionAfterBadNumber",
			QueryInput{ExpressionAttributeValues: map[string]*types.Item{":n": {N: new("abc")}}, EmptyExpressions: types.KeyConditionExpr},
			"The parameter cannot be converted to a numeric value: abc",
		},
	}

	for _, withItem := range []bool{false, true} {
		table, err := createPokemonTable()
		require.NoError(t, err)

		if withItem {
			_, err = table.Put(&types.PutItemInput{Item: createPokemon(pokemon{ID: "001", Type: "grass", Name: "Bulbasaur"}), TableName: &table.Name})
			require.NoError(t, err)
		}

		for _, tt := range tests {
			name := tt.name + "OnEmptyTable"
			if withItem {
				name = tt.name + "OnTableWithItem"
			}

			t.Run(name, func(t *testing.T) {
				in := tt.in
				in.ScanIndexForward = true

				_, err := table.SearchData(in)
				require.Error(t, err)
				require.Contains(t, err.Error(), tt.want)

				// Local words a Scan's values error with no suffix.
				if tt.want == valuesOnly {
					require.NotContains(t, err.Error(), valuesOnly+":")
				}
			})
		}
	}
}

// A Scan has no key condition: whatever a caller leaves in KeyConditionExpression is not parsed,
// does not count as an expression and does not use a placeholder.
func TestSearchData_scanIgnoresKeyConditionExpression(t *testing.T) {
	table, err := createPokemonTable()
	require.NoError(t, err)

	_, err = table.SearchData(QueryInput{Scan: true, KeyConditionExpression: "= =", ScanIndexForward: true})
	require.NoError(t, err)

	_, err = table.SearchData(QueryInput{Scan: true, KeyConditionExpression: "#u = :u", ScanIndexForward: true})
	require.NoError(t, err)
}

// onlyUsedPlaceholders drops the names and values that no expression of in uses: DynamoDB rejects
// them, and a table-driven test shares one set of them among requests that use some.
func onlyUsedPlaceholders(in QueryInput) QueryInput {
	exprs := []string{in.FilterExpression, in.KeyConditionExpression, derefString(in.ConditionExpression)}
	names, values := interpreter.UnusedPlaceholders(in.Aliases, in.ExpressionAttributeValues, append(exprs, in.ProjectionExpression), exprs)

	in.Aliases = maps.Clone(in.Aliases)
	in.ExpressionAttributeValues = maps.Clone(in.ExpressionAttributeValues)

	for _, n := range names {
		delete(in.Aliases, n)
	}

	for _, v := range values {
		delete(in.ExpressionAttributeValues, v)
	}

	return in
}

// An expression a native matcher handles is Go code, not DynamoDB syntax: it is not parsed, and its
// placeholders are still checked.
func TestSearchData_nativeMatcherExpressionIsNotParsed(t *testing.T) {
	table, err := createPokemonTable()
	require.NoError(t, err)

	table.UseNativeInterpreter = true
	nativeOf(table).AddMatcher(table.Name, interpreter.ExpressionTypeFilter, "ok", func(_, _ map[string]*types.Item) bool { return true })

	_, err = table.SearchData(QueryInput{Scan: true, FilterExpression: "ok", ScanIndexForward: true})
	require.NoError(t, err)

	_, err = table.SearchData(QueryInput{Scan: true, FilterExpression: "ok", ScanIndexForward: true, Aliases: map[string]string{"#u": "a"}})
	require.ErrorContains(t, err, "unused in expressions: keys: {#u}")

	// Without a matcher the same text is a syntax error.
	table.UseNativeInterpreter = false

	_, err = table.SearchData(QueryInput{Scan: true, FilterExpression: "ok", ScanIndexForward: true})
	require.ErrorContains(t, err, "Invalid FilterExpression: Syntax error")
}

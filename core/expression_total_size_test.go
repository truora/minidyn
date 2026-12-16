package core

import (
	"strings"
	"testing"

	"github.com/stretchr/testify/require"
	"github.com/truora/minidyn/types"
)

// An expression is rejected when it weighs over 1 MiB as DynamoDB Local counts it (#468): its text,
// plus, each time it names a placeholder, the attribute name or the value it stands for. The keys of
// the placeholders and the names and values of other expressions do not count. The cases are the
// boundaries Local was probed with (e2e/parity_expression_total_size_test.go), and real DynamoDB
// rejects a value of 1048577 bytes and accepts one of 1048000
// (docs/verification/real-dynamodb-2026-12-10/SizeExpressionTotal.json.gz).

const (
	totalLimit    = 1024 * 1024
	totalSuffix   = ": Expression size has exceeded the maximum allowed size;"
	combinedTotal = "Combined size of ExpressionAttributeNames and ExpressionAttributeValues exceeds max size"
)

func totalValue(n int) *types.Item { return &types.Item{S: new(strings.Repeat("x", n))} }

func totalValues(n int) map[string]*types.Item { return map[string]*types.Item{":v": totalValue(n)} }

// requireTotalBoundary says that the request is accepted with a value of at bytes and rejected with
// one byte more, with the error of the label.
func requireTotalBoundary(t *testing.T, at int, run func(n int) error, label string) {
	t.Helper()

	if err := run(at); err != nil {
		require.NotContains(t, err.Error(), "Expression size has exceeded")
	}

	require.ErrorContains(t, run(at+1), "Invalid "+label+totalSuffix)
}

// distinctNames are count names of about 65535 bytes whose values are not paths that overlap, the
// names and the projection that lists them.
func distinctNames(count int) (map[string]string, []string) {
	names := make(map[string]string, count)
	list := make([]string, 0, count)

	for i := range count {
		k := "#a" + string(rune('a'+i))
		names[k] = strings.Repeat(string(rune('a'+i)), 65535)
		list = append(list, k)
	}

	return names, list
}

func TestSearchData_totalSizeOfAnExpression(t *testing.T) {
	table, err := createPokemonTable()
	require.NoError(t, err)

	search := func(in QueryInput) error {
		_, searchErr := table.SearchData(in)

		return searchErr
	}
	scan := func(in QueryInput) error {
		in.Scan, in.ScanIndexForward = true, true

		return search(in)
	}
	names := func(value string) map[string]string { return map[string]string{"#n": value} }

	// "a = :v" is 6 bytes and the key ":v" does not count: a value of limit - 6 weighs the limit.
	requireTotalBoundary(t, totalLimit-6, func(n int) error {
		return scan(QueryInput{FilterExpression: "a = :v", ExpressionAttributeValues: totalValues(n)})
	}, "FilterExpression")

	// the real DynamoDB record: 1048577 bytes is over, 1048000 is not
	require.ErrorContains(t, scan(QueryInput{FilterExpression: "a = :v", ExpressionAttributeValues: totalValues(1048577)}), "Invalid FilterExpression"+totalSuffix)
	require.NoError(t, scan(QueryInput{FilterExpression: "a = :v", ExpressionAttributeValues: totalValues(1048000)}))

	// a longer key weighs nothing, a longer text does
	requireTotalBoundary(t, totalLimit-15, func(n int) error {
		return scan(QueryInput{FilterExpression: "a = :vvvvvvvvvv", ExpressionAttributeValues: map[string]*types.Item{":vvvvvvvvvv": totalValue(n)}})
	}, "FilterExpression")
	requireTotalBoundary(t, totalLimit-106, func(n int) error {
		return scan(QueryInput{FilterExpression: "a = :v" + strings.Repeat(" ", 100), ExpressionAttributeValues: totalValues(n)})
	}, "FilterExpression")

	// a name counts by its value, not by its key
	requireTotalBoundary(t, totalLimit-8, func(n int) error {
		return scan(QueryInput{FilterExpression: "#n = :v", Aliases: names("a"), ExpressionAttributeValues: totalValues(n)})
	}, "FilterExpression")
	requireTotalBoundary(t, totalLimit-1007, func(n int) error {
		return scan(QueryInput{FilterExpression: "#n = :v", Aliases: names(strings.Repeat("a", 1000)), ExpressionAttributeValues: totalValues(n)})
	}, "FilterExpression")

	// every mention counts: the name twice, and the value twice
	requireTotalBoundary(t, totalLimit-19-2000-1, func(n int) error {
		return scan(QueryInput{
			FilterExpression: "#n = :v AND #n = :w", Aliases: names(strings.Repeat("n", 1000)),
			ExpressionAttributeValues: map[string]*types.Item{":v": totalValue(n), ":w": totalValue(1)},
		})
	}, "FilterExpression")
	requireTotalBoundary(t, (totalLimit-17)/2, func(n int) error {
		return scan(QueryInput{FilterExpression: "a = :v AND b = :v", ExpressionAttributeValues: totalValues(n)})
	}, "FilterExpression")

	// what another expression names does not count: the filter weighs the same with a projection
	// that names a name of 1000 bytes
	requireTotalBoundary(t, totalLimit-8, func(n int) error {
		return scan(QueryInput{
			FilterExpression: "#n = :v", ProjectionExpression: "#p", Aliases: map[string]string{"#n": "a", "#p": strings.Repeat("p", 1000)},
			ExpressionAttributeValues: totalValues(n),
		})
	}, "FilterExpression")

	// a Query: the key condition and the filter are weighed apart, the filter first
	idKey := func(filter string, n int) QueryInput {
		return QueryInput{
			KeyConditionExpression: "id = :k", FilterExpression: filter, ScanIndexForward: true,
			ExpressionAttributeValues: map[string]*types.Item{":k": {S: new("001")}, ":v": totalValue(n)},
		}
	}

	requireTotalBoundary(t, totalLimit-6, func(n int) error { return search(idKey("a = :v", n)) }, "FilterExpression")

	// the projection weighs its text and the names it names
	proj := QueryInput{ProjectionExpression: "#a", Aliases: map[string]string{"#a": strings.Repeat("a", 60000)}}
	require.NoError(t, scan(proj))

	names17, list := distinctNames(17)

	// 17 names of 65535 bytes and their text are over 1 MiB, 15 are not
	err = scan(QueryInput{ProjectionExpression: strings.Join(list, ","), Aliases: names17})
	require.ErrorContains(t, err, "Invalid ProjectionExpression"+totalSuffix)

	names15, list15 := distinctNames(15)
	require.NoError(t, scan(QueryInput{ProjectionExpression: strings.Join(list15, ","), Aliases: names15}))
}

// A Scan ignores its KeyConditionExpression, so it weighs nothing.
func TestSearchData_scanDoesNotWeighItsKeyCondition(t *testing.T) {
	table, err := createPokemonTable()
	require.NoError(t, err)

	_, err = table.SearchData(QueryInput{Scan: true, ScanIndexForward: true, FilterExpression: "a = :v", KeyConditionExpression: "id = :v", ExpressionAttributeValues: totalValues(totalLimit - 6)})
	require.NoError(t, err)
}

// What an expression is checked for before its size and after it, in Local's order.
func TestSearchData_totalSizeOrder(t *testing.T) {
	table, err := createPokemonTable()
	require.NoError(t, err)

	scan := func(in QueryInput) error {
		in.Scan, in.ScanIndexForward = true, true
		_, err := table.SearchData(in)

		return err
	}
	over := totalValues(totalLimit)

	// the syntax and the undeclared placeholders of the expression come first
	require.ErrorContains(t, scan(QueryInput{FilterExpression: "a = :v AND (((", ExpressionAttributeValues: over}), "Invalid FilterExpression: Syntax error")
	require.ErrorContains(t, scan(QueryInput{FilterExpression: "a = :v AND b = :w", ExpressionAttributeValues: over}), "attribute value: :w")
	require.ErrorContains(t, scan(QueryInput{FilterExpression: "nofunc(a) AND a = :v", ExpressionAttributeValues: over}), "Invalid function name")

	// the size comes before the names and values no expression uses
	require.ErrorContains(t, scan(QueryInput{FilterExpression: "a = :v", ExpressionAttributeValues: map[string]*types.Item{":v": totalValue(totalLimit), ":u": totalValue(1)}}), "Invalid FilterExpression"+totalSuffix)
	require.ErrorContains(t, scan(QueryInput{FilterExpression: "a = :v", Aliases: map[string]string{"#u": "u"}, ExpressionAttributeValues: over}), "Invalid FilterExpression"+totalSuffix)

	// a value no expression uses is not weighed: unused is what is reported
	require.ErrorContains(t, scan(QueryInput{FilterExpression: "a = :v", ExpressionAttributeValues: map[string]*types.Item{":v": totalValue(1), ":u": totalValue(totalLimit + 100)}}), MsgUnusedValues)

	// an expression over 4096 bytes is the 4096 error, with its size, before the 1 MiB one
	require.ErrorContains(t, scan(QueryInput{FilterExpression: "a = :v" + strings.Repeat(" ", 5000), ExpressionAttributeValues: over}), sizeFilter+"5006")

	// each map over 2 MiB has its own text, then both together over 2 MiB
	require.ErrorContains(t, scan(QueryInput{FilterExpression: "a = :v", ExpressionAttributeValues: totalValues(2*1024*1024 - 1)}), valuesBig)

	names := map[string]string{}
	proj := make([]string, 0, 20)

	for _, k := range strings.Split("#a,#b,#c,#d,#e,#f,#g,#h,#i,#j,#k,#l,#m,#n,#o,#p,#q,#r,#s,#t", ",") {
		names[k] = strings.Repeat("n", 65000)
		proj = append(proj, k)
	}

	in := QueryInput{FilterExpression: "a = :v", ProjectionExpression: strings.Join(proj, ","), Aliases: names, ExpressionAttributeValues: totalValues(1200000)}
	require.ErrorContains(t, scan(in), combinedTotal)
}

func TestWrites_totalSizeOfAnExpression(t *testing.T) {
	table, err := createPokemonTable()
	require.NoError(t, err)

	key := map[string]*types.Item{"id": {S: new("001")}, "name": {S: new("Bulbasaur")}}
	item := createPokemon(pokemon{ID: "001", Type: "grass", Name: "Bulbasaur"})
	cond := func(c string) *string { return &c }

	// "a = :v" is 6 bytes, "SET b = :v" 10, "REMOVE b" 8
	requireTotalBoundary(t, totalLimit-6, func(n int) error {
		_, runErr := table.Put(&types.PutItemInput{Item: item, ConditionExpression: cond("a = :v"), ExpressionAttributeValues: totalValues(n)})
		return runErr
	}, "ConditionExpression")
	requireTotalBoundary(t, totalLimit-6, func(n int) error {
		_, runErr := table.Delete(&types.DeleteItemInput{Key: key, ConditionExpression: cond("a = :v"), ExpressionAttributeValues: totalValues(n)})
		return runErr
	}, "ConditionExpression")
	requireTotalBoundary(t, totalLimit-6, func(n int) error {
		_, runErr := table.MatchConditionCheck("a = :v", nil, totalValues(n), item)
		return runErr
	}, "ConditionExpression")

	// an update expression and its condition are weighed apart, each with the values it names
	requireTotalBoundary(t, totalLimit-6, func(n int) error {
		_, runErr := table.Update(&types.UpdateItemInput{
			Key: key, UpdateExpression: "SET b = :u", ConditionExpression: cond("a = :v"),
			ExpressionAttributeValues: map[string]*types.Item{":u": totalValue(1000), ":v": totalValue(n)},
		})

		return runErr
	}, "ConditionExpression")
	requireTotalBoundary(t, totalLimit-6, func(n int) error {
		_, runErr := table.Update(&types.UpdateItemInput{Key: key, UpdateExpression: "REMOVE b", ConditionExpression: cond("a = :w"), ExpressionAttributeValues: map[string]*types.Item{":w": totalValue(n)}})

		return runErr
	}, "ConditionExpression")

	// both over: the update expression is named, as it is checked first
	_, err = table.Update(&types.UpdateItemInput{Key: key, UpdateExpression: "SET b = :v", ConditionExpression: cond("a = :v"), ExpressionAttributeValues: totalValues(totalLimit - 5)})
	require.ErrorContains(t, err, "Invalid UpdateExpression"+totalSuffix)

	// a GetItem projection
	names, list := distinctNames(17)

	_, err = table.GetItem(key, cond(strings.Join(list, ",")), names)
	require.ErrorContains(t, err, "Invalid ProjectionExpression"+totalSuffix)
}

func TestValidateWriteValues_totalSizeOfAnExpression(t *testing.T) {
	item := createPokemon(pokemon{ID: "001", Type: "grass", Name: "Bulbasaur"})

	// an item of a transaction is weighed like the operation alone
	requireTotalBoundary(t, totalLimit-6, func(n int) error {
		return ValidateWriteValues([]WriteValues{{
			Operations: 1, Item: item, Put: true, Expression: totalValues(n),
			Expressions: []string{"a = :v"}, Sized: LabeledWriteExpressions(nil, new("a = :v")),
		}})
	}, "ConditionExpression")
}

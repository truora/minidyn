package core

import (
	"testing"

	"github.com/aws/aws-sdk-go-v2/aws"
	"github.com/stretchr/testify/require"
	"github.com/truora/minidyn/types"
)

// A Query that stops at Limit returns a LastEvaluatedKey, as DynamoDB Local does (#153, #466),
// except on a table when the last item read sits exactly on the inclusive end of the sort key
// range in the direction of the walk: <= or the upper bound of BETWEEN going forward, >= or
// the lower bound of BETWEEN going backward. Local probes (2026-12): an index returns it
// always; a table also when the next item is outside the range by an exclusive bound or a
// prefix, and at the end of the partition. Real DynamoDB answers those ends at random, and
// the key is one of its answers.

func lastKeyTable(t *testing.T) *Table {
	t.Helper()

	// Partition p holds sk a, b, bb, c, d, whose l and gr are c, bb, a, b, d: a Query by l
	// or gr walks bb, c, b, a, d (by sk), so the index order differs from the table's.
	table := startKeyTestTable(t, "S", []string{"a", "b", "bb", "c", "d"}, []string{"c", "bb", "a", "b", "d"})

	_, err := table.Put(&types.PutItemInput{TableName: aws.String("startkey"), Item: map[string]*types.Item{
		"pk": skS("q"), "sk": skS("a"), "l": skS("a"), "g": skS("h"), "gr": skS("a"),
	}})
	require.NoError(t, err)

	return table
}

func TestSearchData_lastEvaluatedKeyFollowsLocal(t *testing.T) {
	table := lastKeyTable(t)

	cases := []struct {
		name  string
		index string
		cond  string
		vals  map[string]*types.Item
		limit int64
		// forward and backward are the sort key the LastEvaluatedKey is for, "" for none.
		forward, backward string
	}{
		{"table partition, Limit below the count", "", "pk = :h", nil, 4, "c", "b"},
		{"table partition, Limit equal to the count", "", "pk = :h", nil, 5, "d", "a"},
		{"table partition, Limit above the count", "", "pk = :h", nil, 6, "", ""},
		{"<= on the last item", "", "pk = :h AND sk <= :b", skItem{":b": skS("b")}, 2, "", "a"},
		{"<= with an item left", "", "pk = :h AND sk <= :b", skItem{":b": skS("c")}, 2, "b", "bb"},
		{"<= with a bound that is no item", "", "pk = :h AND sk <= :b", skItem{":b": skS("bc")}, 3, "bb", "a"},
		{"<= with operands reversed", "", "pk = :h AND :b >= sk", skItem{":b": skS("b")}, 2, "", "a"},
		{">= on the last item", "", "pk = :h AND sk >= :b", skItem{":b": skS("b")}, 4, "d", ""},
		{"BETWEEN, Limit equal to the range", "", "pk = :h AND sk BETWEEN :b AND :c", skItem{":b": skS("b"), ":c": skS("c")}, 3, "", ""},
		{"BETWEEN, Limit below the range", "", "pk = :h AND sk BETWEEN :b AND :c", skItem{":b": skS("b"), ":c": skS("c")}, 2, "bb", "bb"},
		{"BETWEEN, bounds that are no items", "", "pk = :h AND sk BETWEEN :b AND :c", skItem{":b": skS("ab"), ":c": skS("bc")}, 2, "bb", "b"},
		{"< with the next item outside", "", "pk = :h AND sk < :b", skItem{":b": skS("c")}, 3, "bb", "a"},
		{"> with the next item outside", "", "pk = :h AND sk > :b", skItem{":b": skS("b")}, 2, "c", "c"},
		{"begins_with with the next item outside", "", "pk = :h AND begins_with(sk, :b)", skItem{":b": skS("b")}, 2, "bb", "b"},
		{"<= in parentheses", "", "pk = :h AND (sk <= :b)", skItem{":b": skS("b")}, 2, "", "a"},
		{"= on the range key", "", "pk = :h AND sk = :b", skItem{":b": skS("b")}, 1, "b", "b"},
		{"LSI, the partition", "by-l", "pk = :h", nil, 5, "d", "bb"},
		{"LSI, Limit above the count", "by-l", "pk = :h", nil, 6, "", ""},
		{"LSI, on the inclusive bound", "by-l", "pk = :h AND l <= :b", skItem{":b": skS("b")}, 2, "c", "bb"},
		{"LSI, BETWEEN on its bounds", "by-l", "pk = :h AND l BETWEEN :b AND :c", skItem{":b": skS("a"), ":c": skS("b")}, 2, "c", "bb"},
		{"GSI, the partition", "by-g", "g = :h", nil, 5, "d", "bb"},
	}

	for _, tc := range cases {
		for _, forward := range []bool{true, false} {
			name, want := tc.name+"/forward", tc.forward
			if !forward {
				name, want = tc.name+"/backward", tc.backward
			}

			t.Run(name, func(t *testing.T) {
				vals := map[string]*types.Item{":h": skS("p")}
				if tc.index == "by-g" {
					vals[":h"] = skS("g")
				}

				for k, v := range tc.vals {
					vals[k] = v
				}

				res, err := table.SearchData(QueryInput{
					Index: tc.index, KeyConditionExpression: tc.cond, ExpressionAttributeValues: vals,
					Limit: tc.limit, LimitSet: true, ScanIndexForward: forward,
				})
				require.NoError(t, err)

				if want == "" {
					require.Nil(t, res.LastEvaluatedKey)

					return
				}

				require.NotNil(t, res.LastEvaluatedKey)
				require.Equal(t, want, *res.LastEvaluatedKey["sk"].S)
			})
		}
	}
}

// Local omits the key of a GSI over the table's sort key at the inclusive bound, and loses the
// items tied with the last one (#153). minidyn keeps the key, as real DynamoDB does (#276).
func TestSearchData_lastEvaluatedKeyOnAGSIOverTheTableSortKey(t *testing.T) {
	table := NewTable("ties")
	table.AttributesDef = map[string]string{"pk": "S", "sk": "S", "g": "S"}
	table.KeySchema = newKeySchema("pk", "sk")

	require.NoError(t, table.AddIndexes([]*types.GlobalSecondaryIndex{{
		IndexName: aws.String("by-g"), Projection: &types.Projection{ProjectionType: aws.String("ALL")},
		ProvisionedThroughput: &types.ProvisionedThroughput{ReadCapacityUnits: 1, WriteCapacityUnits: 1},
		KeySchema:             []*types.KeySchemaElement{{AttributeName: "g", KeyType: "HASH"}, {AttributeName: "sk", KeyType: "RANGE"}},
	}}, nil))

	for _, key := range [][2]string{{"p1", "a"}, {"p1", "b"}, {"p2", "b"}, {"p1", "c"}} {
		_, err := table.Put(&types.PutItemInput{TableName: aws.String("ties"), Item: skItem{"pk": skS(key[0]), "sk": skS(key[1]), "g": skS("g")}})
		require.NoError(t, err)
	}

	// The first page ends on the first of the two items tied at the bound b.
	for _, tc := range []struct {
		cond    string
		forward bool
	}{{"g = :h AND sk <= :b", true}, {"g = :h AND sk >= :b", false}} {
		in := QueryInput{
			Index: "by-g", KeyConditionExpression: tc.cond, Limit: 2, LimitSet: true, ScanIndexForward: tc.forward,
			ExpressionAttributeValues: skItem{":h": skS("g"), ":b": skS("b")},
		}

		first, err := table.SearchData(in)
		require.NoError(t, err)
		require.Len(t, first.Items, 2)
		require.Equal(t, "b", *first.Items[1]["sk"].S)
		require.NotNil(t, first.LastEvaluatedKey, tc.cond)

		in.ExclusiveStartKey = first.LastEvaluatedKey
		second, err := table.SearchData(in)
		require.NoError(t, err)
		require.Len(t, second.Items, 1)
		require.Equal(t, "b", *second.Items[0]["sk"].S)
		require.NotEqual(t, *first.Items[1]["pk"].S, *second.Items[0]["pk"].S)
	}
}

func TestSearchData_lastEvaluatedKeyBoundIsComparedByValue(t *testing.T) {
	table := startKeyTestTable(t, "N", []string{"1", "2", "3", "4", "5"}, []string{"a", "b", "c", "d", "e"})

	res, err := table.SearchData(QueryInput{
		KeyConditionExpression: "pk = :h AND sk <= :b", Limit: 3, LimitSet: true, ScanIndexForward: true,
		ExpressionAttributeValues: map[string]*types.Item{":h": skS("p"), ":b": skN("3.0")},
	})
	require.NoError(t, err)
	require.Len(t, res.Items, 3)
	require.Nil(t, res.LastEvaluatedKey)
}

func TestSearchData_lastEvaluatedKeyForAFilteredPage(t *testing.T) {
	table := lastKeyTable(t)

	// The bound counts when the last item read is filtered out: Local compares the last item
	// it scanned.
	in := QueryInput{
		KeyConditionExpression:    "pk = :h AND sk <= :c",
		FilterExpression:          "l <> :skip",
		ExpressionAttributeValues: map[string]*types.Item{":h": skS("p"), ":c": skS("b"), ":skip": skS("bb")},
		ScanIndexForward:          true, Limit: 2, LimitSet: true,
	}

	res, err := table.SearchData(in)
	require.NoError(t, err)
	require.Len(t, res.Items, 1)
	require.Nil(t, res.LastEvaluatedKey)

	in.ExpressionAttributeValues[":c"] = skS("bb")
	res, err = table.SearchData(in)
	require.NoError(t, err)
	require.Equal(t, "b", *res.LastEvaluatedKey["sk"].S)
}

func TestSearchData_lastEvaluatedKeyOfAScanStays(t *testing.T) {
	table := lastKeyTable(t)

	// A Scan returns a key when Limit equals the count of items: DynamoDB does.
	res, err := table.SearchData(QueryInput{Scan: true, Limit: 6, LimitSet: true, ScanIndexForward: true})
	require.NoError(t, err)
	require.Len(t, res.Items, 6)
	require.NotNil(t, res.LastEvaluatedKey)
}

func TestSearchData_lastEvaluatedKeyBoundOfOtherTypes(t *testing.T) {
	// A number bound written as 1e1 is the item stored as 10.
	nums := startKeyTestTable(t, "N", []string{"5", "10", "15"}, []string{"a", "b", "c"})

	res, err := nums.SearchData(QueryInput{
		KeyConditionExpression: "pk = :h AND sk <= :b", Limit: 2, LimitSet: true, ScanIndexForward: true,
		ExpressionAttributeValues: map[string]*types.Item{":h": skS("p"), ":b": skN("1e1")},
	})
	require.NoError(t, err)
	require.Len(t, res.Items, 2)
	require.Nil(t, res.LastEvaluatedKey)

	// A binary bound is compared by its bytes.
	bins := startKeyTestTable(t, "B", []string{"a", "b", "c"}, []string{"a", "b", "c"})

	in := QueryInput{
		KeyConditionExpression: "pk = :h AND sk <= :b", Limit: 2, LimitSet: true, ScanIndexForward: true,
		ExpressionAttributeValues: map[string]*types.Item{":h": skS("p"), ":b": {B: []byte("b")}},
	}

	res, err = bins.SearchData(in)
	require.NoError(t, err)
	require.Len(t, res.Items, 2)
	require.Nil(t, res.LastEvaluatedKey)

	in.ExpressionAttributeValues[":b"] = &types.Item{B: []byte("c")}
	res, err = bins.SearchData(in)
	require.NoError(t, err)
	require.NotNil(t, res.LastEvaluatedKey)
}

func TestSearchData_lastEvaluatedKeyBackwardFilteredPage(t *testing.T) {
	table := lastKeyTable(t)

	// Walking backward reads d, c, bb, b. The last one is filtered out and sits on the >= bound.
	res, err := table.SearchData(QueryInput{
		KeyConditionExpression:    "pk = :h AND sk >= :b",
		FilterExpression:          "l <> :skip",
		ExpressionAttributeValues: map[string]*types.Item{":h": skS("p"), ":b": skS("b"), ":skip": skS("bb")},
		ScanIndexForward:          false, Limit: 4, LimitSet: true,
	})
	require.NoError(t, err)
	require.Len(t, res.Items, 3)
	require.Nil(t, res.LastEvaluatedKey)
}

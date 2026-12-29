package core

import (
	"fmt"
	"strings"
	"testing"

	"github.com/aws/aws-sdk-go-v2/aws"
	"github.com/stretchr/testify/require"
	"github.com/truora/minidyn/types"

	docsize "github.com/truora/minidyn/calculate-size"
)

// pageSizeTable is keyed pk/sk, with a GSI on g/sk and an LSI on pk/l for each projection: "g-all",
// "g-ko", "g-inc", "l-ko" and "l-inc", where INCLUDE projects mid.
func pageSizeTable(t *testing.T) *Table {
	t.Helper()

	table := NewTable("pages")
	table.AttributesDef = map[string]string{"pk": "S", "sk": "S", "g": "S", "l": "S"}
	table.KeySchema = newKeySchema("pk", "sk")

	projections := map[string]*types.Projection{
		"all": {ProjectionType: aws.String("ALL")},
		"ko":  {ProjectionType: aws.String("KEYS_ONLY")},
		"inc": {ProjectionType: aws.String("INCLUDE"), NonKeyAttributes: []*string{aws.String("mid"), aws.String("sk"), aws.String("absent")}},
	}

	var (
		gsis []*types.GlobalSecondaryIndex
		lsis []*types.LocalSecondaryIndex
	)

	for name, projection := range projections {
		gsis = append(gsis, &types.GlobalSecondaryIndex{
			IndexName: aws.String("g-" + name), Projection: projection,
			ProvisionedThroughput: &types.ProvisionedThroughput{ReadCapacityUnits: 1, WriteCapacityUnits: 1},
			KeySchema:             []*types.KeySchemaElement{{AttributeName: "g", KeyType: "HASH"}, {AttributeName: "sk", KeyType: "RANGE"}},
		})
		lsis = append(lsis, &types.LocalSecondaryIndex{
			IndexName: aws.String("l-" + name), Projection: projection,
			KeySchema: []*types.KeySchemaElement{{AttributeName: "pk", KeyType: "HASH"}, {AttributeName: "l", KeyType: "RANGE"}},
		})
	}

	require.NoError(t, table.AddIndexes(gsis, lsis))

	return table
}

// pageSizePut stores an item of partition pk that weighs size bytes, mid of them in mid.
func pageSizePut(t *testing.T, table *Table, pk, sk string, size, mid int) {
	t.Helper()

	item := skItem{"pk": skS(pk), "sk": skS(sk), "g": skS("g"), "l": skS(sk), "mid": skS(strings.Repeat("m", mid)), "pad": skS("")}
	item["pad"] = skS(strings.Repeat("x", size-docsize.ItemSize(item)))

	_, err := table.Put(&types.PutItemInput{TableName: aws.String("pages"), Item: item})
	require.NoError(t, err)
}

// pageSizeWalk pages through in and describes each page: the sort keys it returned, how many
// items it read, and the sort key of its LastEvaluatedKey.
func pageSizeWalk(t *testing.T, table *Table, in QueryInput) string {
	t.Helper()

	var pages []string

	for range 20 {
		res, err := table.SearchData(in)
		require.NoError(t, err)

		page := ""
		for _, item := range res.Items {
			page += *item["sk"].S
		}

		page += fmt.Sprintf("/%d", res.ScannedCount)

		if res.LastEvaluatedKey == nil {
			return strings.Join(append(pages, page), " ")
		}

		pages = append(pages, page+">"+*res.LastEvaluatedKey["sk"].S)
		in.ExclusiveStartKey = res.LastEvaluatedKey
	}

	require.Fail(t, "the walk does not end", pages)

	return ""
}

// A page stops after the item that brings the bytes read to 1048576, as on DynamoDB Local.
func TestSearchData_pageSizeThreshold(t *testing.T) {
	for total, want := range map[int]string{
		1048575: "1234/4",
		1048576: "123/3>3 4/1",
		1048577: "123/3>3 4/1",
	} {
		table := pageSizeTable(t)
		pageSizePut(t, table, "a", "1", 350000, 0)
		pageSizePut(t, table, "a", "2", 350000, 0)
		pageSizePut(t, table, "a", "3", total-700000, 0)
		pageSizePut(t, table, "a", "4", 1000, 0)

		require.Equal(t, want, pageSizeWalk(t, table, QueryInput{
			KeyConditionExpression: "pk = :p", ExpressionAttributeValues: skItem{":p": skS("a")}, ScanIndexForward: true,
		}), "Query of %d bytes", total)
		require.Equal(t, want, pageSizeWalk(t, table, QueryInput{Scan: true, ScanIndexForward: true}), "Scan of %d bytes", total)
	}
}

func TestSearchData_pageSizeCut(t *testing.T) {
	table := pageSizeTable(t)

	for i := 1; i <= 7; i++ {
		pageSizePut(t, table, "a", fmt.Sprint(i), 350000, 120000)
	}

	pageSizePut(t, table, "b", "8", 350000, 120000)

	query := func(cond string, change func(*QueryInput), values ...string) QueryInput {
		in := QueryInput{KeyConditionExpression: cond, ExpressionAttributeValues: skItem{":p": skS("a")}, ScanIndexForward: true}
		for i := 0; i < len(values); i += 2 {
			in.ExpressionAttributeValues[values[i]] = skS(values[i+1])
		}

		if change != nil {
			change(&in)
		}

		return in
	}
	index := func(name string) func(*QueryInput) {
		return func(in *QueryInput) {
			in.Index = name
			if strings.HasPrefix(name, "g") {
				in.ExpressionAttributeValues[":p"] = skS("g")
			}
		}
	}
	limit := func(n int64) func(*QueryInput) { return func(in *QueryInput) { in.Limit, in.LimitSet = n, true } }

	cases := []struct {
		name string
		in   QueryInput
		want string
	}{
		{"forward", query("pk = :p", nil), "123/3>3 456/3>6 7/1"},
		{"backward", query("pk = :p", func(in *QueryInput) { in.ScanIndexForward = false }), "765/3>5 432/3>2 1/1"},
		{"tracked read", query("pk = :p", func(in *QueryInput) { in.TrackRead = true }), "123/3>3 456/3>6 7/1"},
		{"projection", query("pk = :p", func(in *QueryInput) { in.ProjectionExpression = "sk" }), "123/3>3 456/3>6 7/1"},
		{"filter drops everything", query("pk = :p", func(in *QueryInput) { in.FilterExpression = "attribute_exists(nope)" }), "/3>3 /3>6 /1"},
		{"filter counts what it drops", query("pk = :p", func(in *QueryInput) { in.FilterExpression = "l = :f" }, ":f", "5"), "/3>3 5/3>6 /1"},

		// The cut returns a key only when the range has another item.
		{"cut on the last item of the partition", query("pk = :p AND sk >= :s", nil, ":s", "5"), "567/3"},
		{"cut on the inclusive bound", query("pk = :p AND sk <= :s", nil, ":s", "3"), "123/3"},
		{"cut before an item outside the range", query("pk = :p AND sk < :s", nil, ":s", "4"), "123/3"},
		{"cut before the bound", query("pk = :p AND sk <= :s", nil, ":s", "4"), "123/3>3 4/1"},

		// Limit keeps its own rule, also when both stop at one item.
		{"Limit first", query("pk = :p", limit(2)), "12/2>2 34/2>4 56/2>6 7/1"},
		{"Limit on the same item", query("pk = :p", limit(3)), "123/3>3 456/3>6 7/1"},
		{"Limit on the same last item", query("pk = :p AND sk >= :s", limit(3), ":s", "5"), "567/3>7 /0"},
		{"Limit later", query("pk = :p", limit(5)), "123/3>3 456/3>6 7/1"},

		// An index is weighed by its entries: whole items, keys only, or keys and 120000 bytes.
		{"index with every attribute", query("g = :p", index("g-all")), "123/3>3 456/3>6 78/2"},
		{"KEYS_ONLY global index", query("g = :p", index("g-ko")), "12345678/8"},
		{"KEYS_ONLY local index", query("pk = :p", index("l-ko")), "1234567/7"},
		{"INCLUDE local index", query("pk = :p", index("l-inc")), "1234567/7"},
		{"KEYS_ONLY index, Scan", QueryInput{Scan: true, Index: "g-ko", ScanIndexForward: true}, "12345678/8"},
		{"local index that fetches every attribute", query("pk = :p", func(in *QueryInput) {
			in.Index, in.Select = "l-ko", "ALL_ATTRIBUTES"
		}), "123/3>3 456/3>6 7/1"},
		{"local index that fetches one attribute", query("pk = :p", func(in *QueryInput) {
			in.Index, in.ProjectionExpression = "l-ko", "sk, mid"
		}), "123/3>3 456/3>6 7/1"},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) { require.Equal(t, tc.want, pageSizeWalk(t, table, tc.in)) })
	}
}

// An INCLUDE entry weighs its keys and the attributes the index projects, each counted once.
func TestIndex_entrySize(t *testing.T) {
	table := pageSizeTable(t)
	item := skItem{"pk": skS("a"), "sk": skS("1"), "g": skS("g"), "l": skS("1"), "mid": skS("mmm"), "pad": skS("xxxxx")}

	for name, idx := range table.Indexes {
		require.Equal(t, docsize.ItemSize(idx.ProjectItem(item)), idx.entrySize(item), name)
		require.Zero(t, testing.AllocsPerRun(10, func() { idx.entrySize(item) }), name)
	}
}

// The items of another segment do not count, for the size or for what follows the page.
func TestSearchData_pageSizeSegments(t *testing.T) {
	table := pageSizeTable(t)
	want := []string{}

	for i := range 10 {
		pageSizePut(t, table, fmt.Sprintf("p%d", i), fmt.Sprint(i), 350000, 0)
		want = append(want, fmt.Sprint(i))
	}

	read, cuts := []string{}, 0

	for segment := range int32(2) {
		in := QueryInput{Scan: true, ScanIndexForward: true, Segment: aws.Int32(segment), TotalSegments: aws.Int32(2)}

		for {
			res, err := table.SearchData(in)
			require.NoError(t, err)

			for _, item := range res.Items {
				read = append(read, *item["sk"].S)
			}

			if res.LastEvaluatedKey == nil {
				require.NotEmpty(t, res.Items, "the page before had a key though nothing followed in the segment")

				break
			}

			require.Len(t, res.Items, 3)

			cuts++
			in.ExclusiveStartKey = res.LastEvaluatedKey
		}
	}

	require.ElementsMatch(t, want, read)
	require.Positive(t, cuts)
}

// Items tied on the index's range key are split across pages without losing or repeating one,
// in both directions, and one without the index key is not in the index.
func TestSearchData_pageSizeIndexTies(t *testing.T) {
	table := pageSizeTable(t)

	for i := range 8 {
		pageSizePut(t, table, fmt.Sprintf("p%d", i), "tie", 350000, 0)
	}

	_, err := table.Put(&types.PutItemInput{TableName: aws.String("pages"), Item: skItem{
		"pk": skS("sparse"), "sk": skS("tie"), "l": skS("l"), "pad": skS(strings.Repeat("x", 350000)),
	}})
	require.NoError(t, err)

	for _, forward := range []bool{true, false} {
		in := QueryInput{
			Index: "g-all", KeyConditionExpression: "g = :g", ExpressionAttributeValues: skItem{":g": skS("g")}, ScanIndexForward: forward,
		}

		var (
			sizes []int
			read  []string
		)

		for {
			res, serr := table.SearchData(in)
			require.NoError(t, serr)

			sizes = append(sizes, len(res.Items))

			for _, item := range res.Items {
				read = append(read, *item["pk"].S)
			}

			if res.LastEvaluatedKey == nil {
				break
			}

			in.ExclusiveStartKey = res.LastEvaluatedKey
		}

		require.Equal(t, []int{3, 3, 2}, sizes)
		require.ElementsMatch(t, []string{"p0", "p1", "p2", "p3", "p4", "p5", "p6", "p7"}, read)
	}
}

// An index that projects part of the item is cut by the size of its entries, not of the items.
func TestSearchData_pageSizeCutsIndexEntries(t *testing.T) {
	table := pageSizeTable(t)

	for i := 1; i <= 7; i++ {
		pageSizePut(t, table, "a", fmt.Sprint(i), 390000, 300000)
	}

	in := QueryInput{Index: "g-inc", KeyConditionExpression: "g = :g", ExpressionAttributeValues: skItem{":g": skS("g")}, ScanIndexForward: true}
	require.Equal(t, "1234/4>4 567/3", pageSizeWalk(t, table, in))

	in.ScanIndexForward = false
	require.Equal(t, "7654/4>4 321/3", pageSizeWalk(t, table, in))
}

// The item after a cut is not in what the search reports as read, which is billed.
func TestSearchData_pageSizeReportsOnlyThePage(t *testing.T) {
	table := pageSizeTable(t)

	for i := 1; i <= 4; i++ {
		pageSizePut(t, table, "a", fmt.Sprint(i), 350000, 0)
	}

	res, err := table.SearchData(QueryInput{
		KeyConditionExpression: "pk = :p", ExpressionAttributeValues: skItem{":p": skS("a")}, ScanIndexForward: true, TrackRead: true,
	})
	require.NoError(t, err)
	require.Len(t, res.Items, 3)
	require.Len(t, res.ReadItems, 3)
	require.EqualValues(t, 3, res.ScannedCount)
	require.Equal(t, "3", *res.LastEvaluatedKey["sk"].S)
}

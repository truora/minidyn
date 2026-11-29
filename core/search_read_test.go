package core

import (
	"testing"

	"github.com/stretchr/testify/require"
	"github.com/truora/minidyn/types"
)

// SearchData reports the items a Query or Scan read, for the front ends to bill (#211, #307):
// the stored items, or the entries of the index it reads, that it evaluated after the start key
// and up to Limit, before the FilterExpression and the projection. An LSI Query that fetches
// from the table also reports the stored items it fetched.

// createReadTable is createProjectionTable with the items p/n1..n3 (a = a1..a3, b = b1..b3) and
// q/n1 under another key.
func createReadTable(t *testing.T) *Table {
	t.Helper()

	table := createProjectionTable(t, false)
	s := func(v string) *types.Item { return &types.Item{S: &v} }

	for _, it := range []struct{ id, name, g, l, a string }{
		{"p", "n1", "g", "l1", "a1"}, {"p", "n2", "g", "l2", "a2"}, {"p", "n3", "g", "l3", "a3"}, {"q", "n1", "h", "l1", "a4"},
	} {
		_, err := table.Put(&types.PutItemInput{TableName: &table.Name, Item: map[string]*types.Item{
			"id": s(it.id), "name": s(it.name), "g": s(it.g), "l": s(it.l), "a": s(it.a), "b": s("b" + it.a),
		}})
		require.NoError(t, err)
	}

	return table
}

func readNames(items []map[string]*types.Item) [][]string {
	out := make([][]string, 0, len(items))
	for _, item := range items {
		out = append(out, projectionNames([]map[string]*types.Item{item}))
	}

	return out
}

func TestSearchDataReportsTheItemsRead(t *testing.T) {
	table := createReadTable(t)

	whole := []string{"a", "b", "g", "id", "l", "name"}
	keys := []string{"g", "id", "name"}
	lkeys := []string{"id", "l", "name"}

	str := func(v string) *types.Item { return &types.Item{S: &v} }
	aliases := map[string]string{"#a": "a"}

	query := func(index string, mutate func(*QueryInput)) QueryInput {
		in := projectionQuery("")
		in.Index = index

		if index == "ginc" || index == "gko" {
			in = projectionQuery(index)
		}

		if index == "linc" || index == "lko" {
			in = projectionQuery(index)
		}

		in.TrackRead = true
		mutate(&in)

		return in
	}

	filter := func(in *QueryInput) {
		in.FilterExpression = "#a = :a"
		in.Aliases = aliases
		in.ExpressionAttributeValues[":a"] = str("a1")
	}

	rows := func(n int, names []string) [][]string {
		out := make([][]string, n)
		for i := range out {
			out[i] = names
		}

		return out
	}

	tests := []struct {
		name    string
		input   QueryInput
		items   int
		read    [][]string
		fetched [][]string
	}{
		{"QueryFilterReadsEveryMatch", query("", filter), 1, rows(3, whole), nil},
		{"QueryProjectionReadsStoredItems", query("", func(in *QueryInput) { in.ProjectionExpression = "a" }), 3, rows(3, whole), nil},
		{"QueryLimitStopsTheRead", query("", func(in *QueryInput) { filter(in); in.Limit = 2 }), 1, rows(2, whole), nil},
		{"QueryOtherKeyIsNotRead", query("", func(in *QueryInput) {
			in.ExpressionAttributeValues[":k"] = str("zz")
		}), 0, nil, nil},
		{"QueryStartKeySkips", query("", func(in *QueryInput) {
			in.ExclusiveStartKey = map[string]*types.Item{"id": str("p"), "name": str("n1")}
		}), 2, rows(2, whole), nil},
		{"ScanReadsEveryItem", QueryInput{
			Scan: true, ScanIndexForward: true, TrackRead: true, FilterExpression: "#a = :a",
			Aliases: aliases, ExpressionAttributeValues: map[string]*types.Item{":a": str("a1")},
		}, 1, rows(4, whole), nil},
		// An index is read through its entries, a Scan included.
		{"GSIKeysOnlyScanReadsEntries", QueryInput{Index: "gko", Scan: true, ScanIndexForward: true, TrackRead: true}, 4, rows(4, keys), nil},
		{"GSIIncludeQueryFilterReadsEntries", query("ginc", filter), 1, rows(3, append([]string{"a"}, keys...)), nil},
		{"LSIKeysOnlyDefaultFetchesNothing", query("lko", func(*QueryInput) {}), 3, rows(3, lkeys), nil},
		{"LSIKeysOnlyCountFetchesNothing", query("lko", func(in *QueryInput) { in.Select = "COUNT" }), 3, rows(3, lkeys), nil},
		{"LSIKeysOnlyAllAttributesFetches", query("lko", func(in *QueryInput) { in.Select = "ALL_ATTRIBUTES" }), 3, rows(3, lkeys), rows(3, whole)},
		// The fetch covers the items a filter removes and any projection, even of projected attributes.
		{"LSIIncludeProjectionFetchesTheReadItems", query("linc", func(in *QueryInput) {
			filter(in)
			in.ProjectionExpression = "a"
		}), 1, rows(3, append([]string{"a"}, lkeys...)), rows(3, whole)},
		{"LSIIncludeLimitFetchesTheReadItems", query("linc", func(in *QueryInput) {
			in.ProjectionExpression = "a"
			in.Limit = 2
		}), 2, rows(2, append([]string{"a"}, lkeys...)), rows(2, whole)},
		{
			"LSIScanNeverFetches",
			QueryInput{Index: "linc", Scan: true, ScanIndexForward: true, TrackRead: true, ProjectionExpression: "a"},
			4, rows(4, append([]string{"a"}, lkeys...)), nil,
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			res, err := table.SearchData(tt.input)
			require.NoError(t, err)
			require.Len(t, res.Items, tt.items)
			require.Equal(t, tt.read, nilIfEmpty(readNames(res.ReadItems)))
			require.Equal(t, tt.fetched, nilIfEmpty(readNames(res.FetchedItems)))
		})
	}
}

func nilIfEmpty(v [][]string) [][]string {
	if len(v) == 0 {
		return nil
	}

	return v
}

// Reading is only tracked when the front end bills it: the copies would be wasted otherwise.
func TestSearchDataTracksTheReadOnlyOnRequest(t *testing.T) {
	table := createReadTable(t)

	input := projectionQuery("lko")
	input.Select = "ALL_ATTRIBUTES"

	res, err := table.SearchData(input)
	require.NoError(t, err)
	require.Len(t, res.Items, 3)
	require.Empty(t, res.ReadItems)
	require.Empty(t, res.FetchedItems)
}

// An LSI that projects every attribute never fetches from the table.
func TestIndexFetchesFromTable(t *testing.T) {
	projection := func(pt string) *types.Projection { return &types.Projection{ProjectionType: &pt} }
	withProjection := func(typ indexType, p *types.Projection) *index { return &index{typ: typ, projection: p} }

	projected := QueryInput{ProjectionExpression: "a"}
	all := QueryInput{Select: "ALL_ATTRIBUTES"}

	tests := []struct {
		name  string
		index *index
		input QueryInput
		want  bool
	}{
		{"KeysOnlyProjection", withProjection(indexTypeLocal, projection("KEYS_ONLY")), projected, true},
		{"IncludeAllAttributes", withProjection(indexTypeLocal, projection("INCLUDE")), all, true},
		{"IncludeDefaultSelect", withProjection(indexTypeLocal, projection("INCLUDE")), QueryInput{}, false},
		{"AllProjectsEverything", withProjection(indexTypeLocal, projection("ALL")), projected, false},
		{"NoProjectionProjectsEverything", withProjection(indexTypeLocal, nil), all, false},
		{"NoProjectionTypeProjectsEverything", withProjection(indexTypeLocal, &types.Projection{}), all, false},
		{"GSINeverFetches", withProjection(indexTypeGlobal, projection("KEYS_ONLY")), projected, false},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			require.Equal(t, tt.want, tt.index.fetchesFromTable(tt.input))
		})
	}
}

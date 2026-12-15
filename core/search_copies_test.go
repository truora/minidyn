package core

import (
	"testing"

	"github.com/stretchr/testify/require"
	"github.com/truora/minidyn/types"
)

// A search hands out no stored item: its Items, ReadItems and FetchedItems are copies, so a
// caller that changes them leaves the table as it was. The search copies only what it hands out.
func TestSearchDataHandsOutCopies(t *testing.T) {
	tests := []struct {
		name  string
		input QueryInput
	}{
		{"Scan", QueryInput{Scan: true, ScanIndexForward: true}},
		{"ScanTracked", QueryInput{Scan: true, ScanIndexForward: true, TrackRead: true}},
		{"ScanFilterTracked", QueryInput{
			Scan: true, ScanIndexForward: true, TrackRead: true, FilterExpression: "a = :none",
			ExpressionAttributeValues: map[string]*types.Item{":none": {S: new("none")}},
		}},
		{"LSIFetchTracked", lsiFetchTracked()},
		{"GSIQuery", projectionQuery("ginc")},
		{"LSIProjection", lsiProjection()},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			table := createProjectionTable(t, true)

			res, err := table.SearchData(tt.input)
			require.NoError(t, err)

			handedOut := append(append(append([]map[string]*types.Item{}, res.Items...), res.ReadItems...), res.FetchedItems...)
			require.NotEmpty(t, handedOut)

			for _, item := range handedOut {
				clear(item)
			}

			for _, stored := range table.Data {
				require.Contains(t, stored, "b", "a search handed out the stored item")
			}
		})
	}
}

// lsiFetchTracked reads the LSI lko with ALL_ATTRIBUTES, which fetches the item from the table.
func lsiFetchTracked() QueryInput {
	in := projectionQuery("lko")
	in.Select = "ALL_ATTRIBUTES"
	in.TrackRead = true

	return in
}

// lsiProjection reads the LSI linc with a ProjectionExpression, which projects the stored item.
func lsiProjection() QueryInput {
	in := projectionQuery("linc")
	in.ProjectionExpression = "a, b"

	return in
}

// UpdateItem's returned attributes are a map of their own, never the stored item.
func TestUpdateReturnsCopies(t *testing.T) {
	for _, rv := range []string{"ALL_NEW", "ALL_OLD", "UPDATED_NEW", "UPDATED_OLD"} {
		t.Run(rv, func(t *testing.T) {
			table := createProjectionTable(t, true)

			var key map[string]*types.Item
			for _, stored := range table.Data {
				key = map[string]*types.Item{"id": stored["id"], "name": stored["name"]}
			}

			out, err := table.Update(&types.UpdateItemInput{
				Key:                       key,
				UpdateExpression:          "SET a = :a",
				ExpressionAttributeValues: map[string]*types.Item{":a": {S: new("changed")}},
				ReturnValues:              new(rv),
			})
			require.NoError(t, err)
			require.NotEmpty(t, out)

			clear(out)

			stored := table.StoredItem(key)
			require.Contains(t, stored, "a")
			require.Equal(t, "changed", *stored["a"].S)
		})
	}
}

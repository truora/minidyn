package core

import (
	"testing"

	"github.com/stretchr/testify/require"
	"github.com/truora/minidyn/types"
)

// The writes of a validated batch store exactly what Put and Delete store: the same items, in
// canonical form, the same sorted keys and the same index entries.
func TestValidatedWritesStoreWhatPutAndDeleteStore(t *testing.T) {
	type write struct {
		put map[string]*types.Item
		del map[string]*types.Item
	}

	item := func(pk, gk string) map[string]*types.Item {
		it := map[string]*types.Item{
			"pk":   {S: new(pk)},
			"list": {L: []*types.Item{{N: new("01.50")}}},
			"set":  {NS: []*string{new("2.0"), new("10")}},
		}
		if gk != "" {
			it["gk"] = &types.Item{N: new(gk)}
		}

		return it
	}
	key := func(pk string) map[string]*types.Item {
		return map[string]*types.Item{"pk": {S: new(pk)}}
	}

	writes := []write{
		{put: item("a", "007")},
		{put: item("b", "1.0")},
		{put: item("c", "")},
		{put: item("a", "3")},
		{del: key("b")},
		{del: key("missing")},
		{put: item("d", "1e2")},
		{del: key("d")},
		{put: item("e", "-0.50")},
	}

	viaPut := newTableWithExistingIndex(t)
	viaValidated := newTableWithExistingIndex(t)

	for _, w := range writes {
		if w.put != nil {
			_, err := viaPut.Put(&types.PutItemInput{TableName: new("described"), Item: w.put})
			require.NoError(t, err)
			require.NoError(t, viaValidated.PutValidated(w.put))

			continue
		}

		_, err := viaPut.Delete(&types.DeleteItemInput{TableName: new("described"), Key: w.del})
		require.NoError(t, err)
		require.NoError(t, viaValidated.DeleteValidated(w.del))
	}

	require.Equal(t, viaPut.Data, viaValidated.Data)
	require.Equal(t, viaPut.SortedKeys, viaValidated.SortedKeys)

	want, got := viaPut.Indexes["existing"], viaValidated.Indexes["existing"]
	require.Equal(t, want.refs, got.refs)
	require.Equal(t, want.sortedKeys, got.sortedKeys)
	require.Equal(t, want.sortedRefs, got.sortedRefs)
}

// PutValidated stores a copy of the map, as Put does: replacing or adding an attribute of the
// request afterwards does not change the table.
func TestPutValidatedStoresACopy(t *testing.T) {
	table := newTableWithExistingIndex(t)
	it := map[string]*types.Item{"pk": {S: new("a")}, "v": {S: new("before")}}

	require.NoError(t, table.PutValidated(it))

	it["v"] = &types.Item{S: new("after")}
	it["extra"] = &types.Item{S: new("x")}

	stored := table.Data[table.SortedKeys[0]]
	require.Equal(t, "before", *stored["v"].S)
	require.NotContains(t, stored, "extra")
}

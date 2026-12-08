package core

import (
	"slices"
	"testing"

	"github.com/stretchr/testify/require"
	"github.com/truora/minidyn/types"
)

// newKeySchema is the key schema of one hash attribute and, when rng is not "", one range attribute:
// the shape of a primary key and of most of the keys the tests build.
func newKeySchema(hash, rng string) keySchema {
	ks := keySchema{Hash: []string{hash}}

	if rng != "" {
		ks.Range = []string{rng}
	}

	return ks
}

func TestKeySchemaAccessors(t *testing.T) {
	t.Parallel()

	multi := keySchema{Hash: []string{"a", "b"}, Range: []string{"c", "d", "e"}}

	require.Equal(t, []string{"a", "b", "c", "d", "e"}, slices.Collect(multi.attrs()))
	require.True(t, multi.isMultiAttribute())
	require.True(t, keySchema{Hash: []string{"a", "b"}}.isMultiAttribute())
	require.True(t, keySchema{Hash: []string{"a"}, Range: []string{"b", "c"}}.isMultiAttribute())
	require.False(t, newKeySchema("a", "b").isMultiAttribute())
	require.False(t, newKeySchema("a", "").isMultiAttribute())

	// the accessors of a primary key, and of a schema with nothing in it
	require.Equal(t, "pk", newKeySchema("pk", "sk").hashName())
	require.Equal(t, "sk", newKeySchema("pk", "sk").rangeName())
	require.Empty(t, newKeySchema("pk", "").rangeName())
	require.Empty(t, keySchema{}.hashName())
	require.Empty(t, keySchema{}.rangeName())
	require.Empty(t, slices.Collect(keySchema{}.attrs()))

	// a loop that stops early stops the walk
	var first []string

	for attr := range multi.attrs() {
		first = append(first, attr)

		if len(first) == 3 {
			break
		}
	}

	require.Equal(t, []string{"a", "b", "c"}, first)

	for _, stop := range []int{1, 2} {
		count := 0

		for range multi.attrs() {
			count++

			if count == stop {
				break
			}
		}

		require.Equal(t, stop, count)
	}
}

// DescribeTable lists every attribute of a key, the HASH ones first, each part in the order the
// request gave it, and getKeyItem picks the ones an item has.
func TestKeySchemaDescribesEveryAttribute(t *testing.T) {
	t.Parallel()

	multi := keySchema{Hash: []string{"a", "b"}, Range: []string{"d", "c"}}

	require.Equal(t, []types.KeySchemaElement{
		{AttributeName: "a", KeyType: "HASH"},
		{AttributeName: "b", KeyType: "HASH"},
		{AttributeName: "d", KeyType: "RANGE"},
		{AttributeName: "c", KeyType: "RANGE"},
	}, multi.describe())

	one := newKeySchema("pk", "")
	require.Equal(t, []types.KeySchemaElement{{AttributeName: "pk", KeyType: "HASH"}}, one.describe())

	item := map[string]*types.Item{"a": {S: new("1")}, "c": {S: new("3")}, "other": {S: new("x")}}
	require.Equal(t, map[string]*types.Item{"a": item["a"], "c": item["c"]}, multi.getKeyItem(item))
}

// A table key map has as many attributes as the key schema has.
func TestValidatePrimaryKeyMapCountsEveryAttribute(t *testing.T) {
	t.Parallel()

	err := keySchema{Hash: []string{"a", "b"}, Range: []string{"c"}}.validatePrimaryKeyMap(nil, map[string]*types.Item{"a": {S: new("1")}})
	require.ErrorIs(t, err, errInvalidKeyConditionCount)
	require.Contains(t, err.Error(), "expected keys: 3; got keys: 1")
}

func TestValidatePrimaryKeyMap(t *testing.T) {
	t.Parallel()

	hashOnly := newKeySchema("id", "")
	composite := newKeySchema("pk", "sk")

	t.Run("hash_only_empty", func(t *testing.T) {
		t.Parallel()
		err := hashOnly.validatePrimaryKeyMap(nil, map[string]*types.Item{})
		require.ErrorIs(t, err, errInvalidKeyConditionCount)
	})

	t.Run("hash_only_ok", func(t *testing.T) {
		t.Parallel()
		err := hashOnly.validatePrimaryKeyMap(nil, map[string]*types.Item{
			"id": {S: new("1")},
		})
		require.NoError(t, err)
	})

	t.Run("hash_only_wrong_name_same_len", func(t *testing.T) {
		t.Parallel()
		err := hashOnly.validatePrimaryKeyMap(nil, map[string]*types.Item{
			"wrong": {S: new("1")},
		})
		require.ErrorIs(t, err, errMissingField)
	})

	t.Run("hash_only_extra_attr", func(t *testing.T) {
		t.Parallel()
		err := hashOnly.validatePrimaryKeyMap(nil, map[string]*types.Item{
			"id":    {S: new("1")},
			"extra": {S: new("x")},
		})
		require.ErrorIs(t, err, errInvalidKeyConditionCount)
	})

	t.Run("composite_missing_range", func(t *testing.T) {
		t.Parallel()
		err := composite.validatePrimaryKeyMap(nil, map[string]*types.Item{
			"pk": {S: new("a")},
		})
		require.ErrorIs(t, err, errInvalidKeyConditionCount)
	})

	t.Run("composite_ok", func(t *testing.T) {
		t.Parallel()
		err := composite.validatePrimaryKeyMap(nil, map[string]*types.Item{
			"pk": {S: new("a")},
			"sk": {S: new("b")},
		})
		require.NoError(t, err)
	})

	t.Run("composite_wrong_range_attr_name_same_len", func(t *testing.T) {
		t.Parallel()
		err := composite.validatePrimaryKeyMap(nil, map[string]*types.Item{
			"pk":    {S: new("a")},
			"wrong": {S: new("b")},
		})
		require.ErrorIs(t, err, errMissingField)
	})

	t.Run("secondary_skipped", func(t *testing.T) {
		t.Parallel()
		gsi := keySchema{Hash: []string{"g"}, Secondary: true}
		err := gsi.validatePrimaryKeyMap(nil, map[string]*types.Item{})
		require.NoError(t, err)
	})
}

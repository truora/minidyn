package core

import (
	"testing"

	"github.com/stretchr/testify/require"
	"github.com/truora/minidyn/types"
)

func TestListTableNames(t *testing.T) {
	tables := map[string]*Table{"bbb": nil, "AAA": nil, "aaa": nil, "ccc": nil}
	limit := func(n int32) *int32 { return &n }

	names, last, err := ListTableNames(tables, nil, nil)
	require.NoError(t, err)
	require.Equal(t, []string{"AAA", "aaa", "bbb", "ccc"}, names)
	require.Nil(t, last)

	names, last, err = ListTableNames(tables, nil, limit(2))
	require.NoError(t, err)
	require.Equal(t, []string{"AAA", "aaa"}, names)
	require.Equal(t, "aaa", *last)

	names, last, err = ListTableNames(tables, new("aaa"), limit(2))
	require.NoError(t, err)
	require.Equal(t, []string{"bbb", "ccc"}, names)
	require.Nil(t, last)

	names, last, err = ListTableNames(tables, new("ccc"), nil)
	require.NoError(t, err)
	require.NotNil(t, names)
	require.Empty(t, names)
	require.Nil(t, last)

	for n, msg := range map[int32]string{
		-1:  "Limit must be greater than or equal to 1 | limit: -1",
		0:   "Limit must be greater than or equal to 1 | limit: 0",
		101: "Limit in ListTables must be <= 100 | limit: 101",
	} {
		_, _, err = ListTableNames(tables, nil, limit(n))

		var tErr types.Error
		require.ErrorAs(t, err, &tErr)
		require.Equal(t, "ValidationException", tErr.Code())
		require.Equal(t, msg, tErr.Message())
	}
}

// A start name that names no table is a position in the order, not an error.
func TestListTableNamesStartsAfterANameThatNamesNoTable(t *testing.T) {
	tables := map[string]*Table{"bbb": nil, "AAA": nil, "aaa": nil, "ccc": nil}

	names, last, err := ListTableNames(tables, new("bba"), nil)
	require.NoError(t, err)
	require.Equal(t, []string{"bbb", "ccc"}, names)
	require.Nil(t, last)

	// A start name is checked as a table name is, so one that is too short is an error.
	_, _, err = ListTableNames(tables, new("b"), nil)
	require.EqualError(t, err, "ValidationException: Invalid table/index name.  Table/index names must be between 3 and 255 "+
		"characters long, and may contain only the characters a-z, A-Z, 0-9, '_', '-', and '.'")

	names, last, err = ListTableNames(tables, new("bbc"), new(int32(1)))
	require.NoError(t, err)
	require.Equal(t, []string{"ccc"}, names)
	require.Nil(t, last)

	names, last, err = ListTableNames(tables, new("aaa0"), new(int32(1)))
	require.NoError(t, err)
	require.Equal(t, []string{"bbb"}, names)
	require.Equal(t, "bbb", *last)
}

// Names sort by byte, so "-" (0x2d) comes before "." (0x2e) and a start name excludes by that order.
func TestListTableNamesOrdersPunctuationByByte(t *testing.T) {
	tables := map[string]*Table{"alpha.1": nil, "alpha-2": nil, "alpha_3": nil, "alpha": nil}

	names, last, err := ListTableNames(tables, nil, nil)
	require.NoError(t, err)
	require.Equal(t, []string{"alpha", "alpha-2", "alpha.1", "alpha_3"}, names)
	require.Nil(t, last)

	names, last, err = ListTableNames(tables, new("alpha-2"), nil)
	require.NoError(t, err)
	require.Equal(t, []string{"alpha.1", "alpha_3"}, names)
	require.Nil(t, last)

	names, last, err = ListTableNames(tables, new("alpha"), new(int32(1)))
	require.NoError(t, err)
	require.Equal(t, []string{"alpha-2"}, names)
	require.Equal(t, "alpha-2", *last)
}

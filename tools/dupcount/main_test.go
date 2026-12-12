package main

import (
	"bytes"
	"os"
	"path/filepath"
	"testing"

	"github.com/stretchr/testify/require"
)

const awsSource = `package client

import (
	"github.com/aws/aws-sdk-go-v2/service/dynamodb"
	"github.com/aws/aws-sdk-go-v2/service/dynamodb/types"
	mtypes "github.com/truora/minidyn/types"
)

// Put stores an item.
func (fd *Client) PutItem(in *dynamodb.PutItemInput) (*dynamodb.PutItemOutput, error) {
	fd.mu.Lock()

	/* a block
	   comment */
	var item map[string]types.AttributeValue
	var before *mtypes.Item
	return nil, only
}

func onlyAWS() {
	a := 1
}
`

const serverSource = `package server

import (
	ddbtypes "github.com/aws/aws-sdk-go-v2/service/dynamodb/types"
	"github.com/truora/minidyn/types"
)

func (c *Client) PutItem(in *PutItemInput) (*PutItemOutput, error) {
	c.mu.Lock()

	var item map[string]*AttributeValue
	var before *types.Item
	var extra ddbtypes.Tag
	return nil, only
}

func onlyServer() {
	b := 1
}
`

func TestCompareNormalizesNamesAndCountsIdenticalLines(t *testing.T) {
	dir := t.TempDir()
	a := filepath.Join(dir, "a.go")
	b := filepath.Join(dir, "b.go")

	require.NoError(t, os.WriteFile(a, []byte(awsSource), 0o600))
	require.NoError(t, os.WriteFile(b, []byte(serverSource), 0o600))

	r, err := compareFiles(a, b)
	require.NoError(t, err)

	byName := map[string]funcStat{}
	for _, f := range r.Funcs {
		byName[f.Name] = f
	}

	// 6 code lines against 7: the signature, the lock, the item, the minidyn type, the
	// return and the closing brace are the same once spelled alike; the server's extra line
	// is not.
	put := byName["PutItem"]
	require.Equal(t, funcStat{Name: "PutItem", A: 6, B: 7, Identical: 6}, put)

	require.False(t, byName["onlyAWS"].paired())
	require.False(t, byName["onlyServer"].paired())

	onlyA, onlyB := r.unpaired()
	require.Equal(t, 3, onlyA)
	require.Equal(t, 3, onlyB)

	pa, pb, identical := r.totals()
	require.Equal(t, 6, pa)
	require.Equal(t, 7, pb)
	require.Equal(t, 6, identical)
}

func TestLCSCountsInOrderLinesOnce(t *testing.T) {
	require.Equal(t, 0, lcs(nil, []string{"a"}))
	require.Equal(t, 2, lcs([]string{"a", "x", "b"}, []string{"a", "b", "b"}))
	require.Equal(t, 1, lcs([]string{"a", "a"}, []string{"a"}))
}

func TestRunPrintsTotals(t *testing.T) {
	dir := t.TempDir()
	a := filepath.Join(dir, "a.go")
	b := filepath.Join(dir, "b.go")

	require.NoError(t, os.WriteFile(a, []byte(awsSource), 0o600))
	require.NoError(t, os.WriteFile(b, []byte(serverSource), 0o600))

	var out bytes.Buffer

	require.NoError(t, run(&out, [][2]string{{a, b}}, true))
	require.Contains(t, out.String(), "PutItem")
	require.Contains(t, out.String(), "total: 6 identical lines in paired functions (6 and 7 code lines)")
}

func TestCompareReportsFunctionsOfDifferentNamesAsPairs(t *testing.T) {
	a := map[string][]string{"mapDynamoToTypesSliceItem": {"x", "y"}, "onlyHere": {"z"}}
	b := map[string][]string{"mapAttributeValueListToTypes": {"x", "y", "w"}}

	r := compare("a.go", "b.go", a, b)

	require.Equal(t, 1, countPaired(r))
	require.Equal(t, []funcStat{
		{Name: "mapAttributeValueListToTypes", A: 2, B: 3, Identical: 2},
		{Name: "onlyHere", A: 1},
	}, r.Funcs)
}

// The default mapper pair must find its functions: if aws-v2's or server's mapper changes a name
// the table does not know, this fails instead of the report quietly counting fewer pairs.
func TestNamePairsFindTheFunctionsOfTheRealMappers(t *testing.T) {
	a, err := loadFuncs("../../aws-v2/client/mapper.go")
	require.NoError(t, err)

	b, err := loadFuncs("../../server/mapper.go")
	require.NoError(t, err)

	for from, to := range namePairs {
		require.Contains(t, a, from, "aws-v2/client/mapper.go has no %s", from)
		require.Contains(t, b, to, "server/mapper.go has no %s", to)
	}
}

func TestReportWarnsWhenNoFunctionIsPaired(t *testing.T) {
	var out bytes.Buffer

	printReport(&out, compare("a.go", "b.go", map[string][]string{"f": {"x"}}, map[string][]string{"g": {"x"}}), false)
	require.Contains(t, out.String(), "WARNING: no function of a.go is paired with one of b.go")

	out.Reset()
	printReport(&out, compare("a.go", "b.go", map[string][]string{"f": {"x"}}, map[string][]string{"f": {"x"}}), false)
	require.NotContains(t, out.String(), "WARNING")
}

func TestRunReportsMissingAndInvalidFiles(t *testing.T) {
	var out bytes.Buffer

	require.Error(t, run(&out, [][2]string{{"missing.go", "missing.go"}}, false))

	bad := filepath.Join(t.TempDir(), "bad.go")
	require.NoError(t, os.WriteFile(bad, []byte("not go"), 0o600))
	require.Error(t, run(&out, [][2]string{{bad, bad}}, false))
}

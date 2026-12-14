package sdkmap_test

import (
	"testing"

	"github.com/aws/aws-sdk-go-v2/aws"
	"github.com/stretchr/testify/require"

	"github.com/truora/minidyn/capacity"
	"github.com/truora/minidyn/internal/sdkmap"
)

const orders = "arn:aws:dynamodb:us-east-1:123456789012:table/orders"

type request struct{ TableName *string }

func tableOf(r *request) **string { return &r.TableName }

func TestWithTableARN(t *testing.T) {
	t.Parallel()

	byName := &request{TableName: aws.String("orders")}
	require.Same(t, byName, sdkmap.WithTableARN(byName, tableOf))

	// something that is not an ARN of a table is left for the check of the name to report
	odd := &request{TableName: aws.String("arn:aws:s3:::bucket")}
	require.Same(t, odd, sdkmap.WithTableARN(odd, tableOf))

	missing := &request{}
	require.Same(t, missing, sdkmap.WithTableARN(missing, tableOf))

	byARN := &request{TableName: aws.String(orders)}
	got := sdkmap.WithTableARN(byARN, tableOf)
	require.NotSame(t, byARN, got)
	require.Equal(t, "orders", aws.ToString(got.TableName))
	require.Equal(t, orders, aws.ToString(byARN.TableName), "the request of the caller is not changed")
}

func TestBatchReferences(t *testing.T) {
	t.Parallel()

	batch := map[string][]int{"users": {1, 2}, orders: {3}, "empty": nil}

	require.True(t, sdkmap.NamesATableARN(batch))
	require.False(t, sdkmap.NamesATableARN(map[string][]int{"users": nil}))
	require.False(t, sdkmap.NamesATableARN(map[string]int(nil)))

	require.Equal(t, map[string]int{"users": 2, orders: 1, "empty": 0}, sdkmap.ListLengths(batch))
	require.Empty(t, sdkmap.ListLengths(map[string][]int(nil)))

	// the references as written, sorted
	require.Equal(t, []string{orders, "empty", "users"}, sdkmap.TableNames(batch))
}

func TestBatchGetKey(t *testing.T) {
	t.Parallel()

	keys := func(list []string) []string { return list }

	byName := map[string][]string{"users": {"a", "b"}}
	require.Equal(t, "b", sdkmap.BatchGetKey(byName, false, "users", 1, keys))

	// a table named twice is its entries one after the other, by the order of the references
	twice := map[string][]string{"orders": {"c", "d"}, orders: {"a", "b"}, "users": {"z"}}
	require.True(t, sdkmap.NamesATableARN(twice))

	for i, want := range []string{"a", "b", "c", "d"} {
		require.Equal(t, want, sdkmap.BatchGetKey(twice, true, "orders", i, keys))
	}

	require.Equal(t, "z", sdkmap.BatchGetKey(twice, true, "users", 0, keys))
	require.Empty(t, sdkmap.BatchGetKey(twice, true, "orders", 4, keys), "past the last key there is none")
}

func TestConsumedList(t *testing.T) {
	t.Parallel()

	one := func(c *capacity.Consumed) *string {
		if c == nil || c.CapacityUnits == 0 {
			return nil
		}

		return aws.String(c.TableName)
	}

	require.Nil(t, sdkmap.ConsumedList(nil, one))
	require.Nil(t, sdkmap.ConsumedList([]*capacity.Consumed{}, one))
	// nothing is reported for a nil entry or one the mapper skips
	require.Nil(t, sdkmap.ConsumedList([]*capacity.Consumed{nil, {TableName: "t"}}, one))

	out := sdkmap.ConsumedList([]*capacity.Consumed{{TableName: "a", CapacityUnits: 1}, nil, {TableName: "b", CapacityUnits: 2}}, one)
	require.Equal(t, []string{"a", "b"}, out)
}

func TestBreakdown(t *testing.T) {
	t.Parallel()

	entry := func(units float64) float64 { return units }

	table, gsi, lsi := sdkmap.Breakdown(&capacity.Consumed{TableUnits: 1}, entry)
	require.Equal(t, 1.0, table)
	require.Nil(t, gsi)
	require.Nil(t, lsi)

	table, gsi, lsi = sdkmap.Breakdown(&capacity.Consumed{
		TableUnits: 4,
		Indexes: []capacity.IndexUnits{
			{Name: "g1", Kind: "GSI", Units: 1},
			{Name: "g2", Kind: "GSI", Units: 2},
			{Name: "l1", Kind: "LSI", Units: 3},
			{Name: "other", Kind: "?", Units: 9},
		},
	}, entry)
	require.Equal(t, 4.0, table)
	require.Equal(t, map[string]float64{"g1": 1, "g2": 2}, gsi)
	require.Equal(t, map[string]float64{"l1": 3}, lsi)
}

func TestOrEmpty(t *testing.T) {
	t.Parallel()

	// a nil request is the empty one, a new value each time
	empty := sdkmap.OrEmpty[request](nil)
	require.NotNil(t, empty)
	require.Equal(t, request{}, *empty)
	require.NotSame(t, empty, sdkmap.OrEmpty[request](nil))

	// a request that is there is returned as it is, not copied
	in := &request{TableName: aws.String("orders")}
	require.Same(t, in, sdkmap.OrEmpty(in))
}

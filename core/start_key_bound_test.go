package core

import (
	"testing"

	"github.com/stretchr/testify/require"
)

// searchStartKey runs in with start in both directions and returns the two error texts ("" for
// none).
func searchStartKey(t *testing.T, table *Table, in QueryInput, start skItem) (forward, backward string) {
	t.Helper()

	out := [2]string{}

	for i, fwd := range []bool{true, false} {
		in.ExclusiveStartKey = start
		in.ScanIndexForward = fwd

		if _, err := table.SearchData(in); err != nil {
			out[i] = skMessage(err)
		}
	}

	return out[0], out[1]
}

// A table rejects a start key equal to the inclusive end of the range by value, whatever the
// spelling of the number or the type of the key (#153, #466).
func TestSearchData_startKeyAtBoundCompareByValue(t *testing.T) {
	table := NewTable("nums")
	table.AttributesDef = map[string]string{"pk": "N", "sk": "N"}
	table.KeySchema = newKeySchema("pk", "sk")

	le := skQuery("", "pk = :p AND sk <= :s", skItem{":p": skN("1"), ":s": skN("1e1")})
	ge := skQuery("", "pk = :p AND sk >= :s", skItem{":p": skN("1"), ":s": skN("10.0")})

	for _, spelling := range []string{"10", "1e1", "10.0"} {
		start := skItem{"pk": skN("1"), "sk": skN(spelling)}

		fwd, bwd := searchStartKey(t, table, le, start)
		require.Equal(t, skPredicateMsg, fwd, spelling)
		require.Empty(t, bwd, spelling)

		fwd, bwd = searchStartKey(t, table, ge, start)
		require.Empty(t, fwd, spelling)
		require.Equal(t, skPredicateMsg, bwd, spelling)
	}
}

func TestSearchData_startKeyAtBoundBinary(t *testing.T) {
	table := NewTable("bin")
	table.AttributesDef = map[string]string{"pk": "S", "sk": "B"}
	table.KeySchema = newKeySchema("pk", "sk")

	bound := skItem{":p": skS("p"), ":s": {B: []byte("b")}}
	start := skItem{"pk": skS("p"), "sk": {B: []byte("b")}}

	fwd, bwd := searchStartKey(t, table, skQuery("", "pk = :p AND sk <= :s", bound), start)
	require.Equal(t, skPredicateMsg, fwd)
	require.Empty(t, bwd)

	fwd, bwd = searchStartKey(t, table, skQuery("", "pk = :p AND sk >= :s", bound), start)
	require.Empty(t, fwd)
	require.Equal(t, skPredicateMsg, bwd)
}

// BETWEEN with equal bounds ends both walks at that key.
func TestSearchData_startKeyAtEqualBetweenBounds(t *testing.T) {
	table := skTable(t)
	q := skTableQuery("pk = :p AND sk BETWEEN :s AND :t", skItem{":s": skS("b"), ":t": skS("b")})

	for _, sk := range []string{"a", "b", "c"} {
		fwd, bwd := searchStartKey(t, table, q, skTableKey(sk))
		require.Equal(t, skPredicateMsg, fwd, sk)
		require.Equal(t, skPredicateMsg, bwd, sk)
	}
}

// An index accepts the bound its walk ends at, with a Limit or a filter too.
func TestSearchData_startKeyAtBoundOnIndexes(t *testing.T) {
	table := skTable(t)
	filter := "attribute_exists(sk)"

	lsi := skLSIQuery("pk = :p AND l >= :s", skItem{":s": skS("2")})
	gsi := skGSIQuery("g = :p AND gr <= :s", skItem{":s": skS("2")})

	for name, in := range map[string]QueryInput{"LSI": lsi, "GSI": gsi} {
		for _, variant := range []string{"plain", "limit", "filter"} {
			q := in

			switch variant {
			case "limit":
				q.Limit = 1
			case "filter":
				q.FilterExpression = filter
			}

			start := skLSIKey("b", "2")
			if name == "GSI" {
				start = skGSIKey("b", "2")
			}

			fwd, bwd := searchStartKey(t, table, q, start)
			require.Empty(t, fwd, name+" "+variant)
			require.Empty(t, bwd, name+" "+variant)
		}
	}
}

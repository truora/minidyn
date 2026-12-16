package e2e

import (
	"encoding/json"
	"net/http"
	"strconv"
	"testing"

	"github.com/stretchr/testify/require"
)

// Checks of the paging comparison itself (no engine needed): it must accept the documented
// #466 differences of an index and nothing else.

func walkItem(sk string) any {
	return map[string]any{"pk": map[string]any{"S": "a"}, "sk": map[string]any{"S": sk}}
}

func walkPage(lek string, sks ...string) traceEntry {
	items := make([]any, 0, len(sks))
	for _, sk := range sks {
		items = append(items, walkItem(sk))
	}

	n := json.Number(strconv.Itoa(len(items)))
	resp := map[string]any{"Items": items, "Count": n, "ScannedCount": n}
	if lek != "" {
		resp["LastEvaluatedKey"] = walkItem(lek)
	}

	return traceEntry{Op: "Query", Status: http.StatusOK, Response: resp}
}

func TestFuzzWalkCompare(t *testing.T) {
	w := fuzzWalk{limit: 2, ordered: true, rangeCond: true}
	unpaged := walkPage("", "1", "2", "3", "4")

	// Local ends on the bound without a key, on a full page.
	local := []traceEntry{unpaged, walkPage("2", "1", "2"), walkPage("", "3", "4")}

	t.Run("identical walks", func(t *testing.T) {
		require.Empty(t, w.compare(local, local))
	})

	t.Run("a table does not get the extra key and empty page", func(t *testing.T) {
		m := []traceEntry{unpaged, walkPage("2", "1", "2"), walkPage("4", "3", "4"), walkPage("")}
		require.NotEmpty(t, w.compare(m, local))
	})

	t.Run("extra page without a range condition", func(t *testing.T) {
		m := []traceEntry{unpaged, walkPage("2", "1", "2"), walkPage("4", "3", "4"), walkPage("")}
		nw := w
		nw.rangeCond = false
		require.NotEmpty(t, nw.compare(m, local))
	})

	t.Run("extra page that has items", func(t *testing.T) {
		m := []traceEntry{unpaged, walkPage("2", "1", "2"), walkPage("4", "3", "4"), walkPage("", "5")}
		require.NotEmpty(t, w.compare(m, local))
	})

	t.Run("missing item", func(t *testing.T) {
		m := []traceEntry{unpaged, walkPage("1", "1"), walkPage("", "3", "4")}
		require.NotEmpty(t, w.compare(m, local))
	})

	t.Run("duplicated item", func(t *testing.T) {
		m := []traceEntry{unpaged, walkPage("2", "1", "2"), walkPage("3", "2", "3"), walkPage("4", "4"), walkPage("")}
		require.NotEmpty(t, w.compare(m, local))
	})

	t.Run("page above limit", func(t *testing.T) {
		m := []traceEntry{unpaged, walkPage("", "1", "2", "3", "4")}
		require.NotEmpty(t, w.compare(m, local))
	})

	t.Run("walk never ends", func(t *testing.T) {
		m := []traceEntry{unpaged, walkPage("2", "1", "2"), walkPage("4", "3", "4")}
		require.NotEmpty(t, w.compare(m, local))
	})

	t.Run("error on one side", func(t *testing.T) {
		bad := traceEntry{Op: "Query", Status: http.StatusBadRequest, Response: map[string]any{"__type": "x"}}
		require.NotEmpty(t, w.compare([]traceEntry{unpaged, walkPage("2", "1", "2"), bad}, local))
	})

	t.Run("no extra key on a short page", func(t *testing.T) {
		// The extra page is Local's walk plus an empty page of minidyn, on the GSI over the
		// table's sort key. Local's last page holds one item, below Limit 2: not a page that
		// stopped at Limit.
		iw := fuzzWalk{limit: 2, tieAttr: "sk", rangeCond: true}
		un := walkPage("", "1", "2", "3")
		l := []traceEntry{un, walkPage("2", "1", "2"), walkPage("", "3")}
		m := []traceEntry{un, walkPage("2", "1", "2"), walkPage("3", "3"), walkPage("")}
		require.NotEmpty(t, iw.compare(m, l))

		// A table walk gets no allowance at all.
		require.NotEmpty(t, w.compare(m, l))

		// With a filter a page is full when it scanned Limit items, whatever it returned.
		fw := iw
		fw.filtered = true
		require.NotEmpty(t, fw.compare(m, l))

		m[2].Response.(map[string]any)["ScannedCount"] = json.Number("2")
		l[2].Response.(map[string]any)["ScannedCount"] = json.Number("2")
		require.Empty(t, fw.compare(m, l))

		// A table walk with the same pages still fails.
		tw := w
		tw.filtered = true
		require.NotEmpty(t, tw.compare(m, l))
	})

	t.Run("a table does not get an extra key on a full page", func(t *testing.T) {
		un := walkPage("", "1", "2")
		l := []traceEntry{un, walkPage("", "1", "2")}
		m := []traceEntry{un, walkPage("2", "1", "2"), walkPage("")}
		require.NotEmpty(t, w.compare(m, l))
	})

	t.Run("#466 extra empty page of an index over the table's sort key", func(t *testing.T) {
		iw := fuzzWalk{limit: 2, tieAttr: "sk", rangeCond: true}
		un := walkPage("", "1", "2")
		l := []traceEntry{un, walkPage("", "1", "2")}
		m := []traceEntry{un, walkPage("2", "1", "2"), walkPage("")}
		require.Empty(t, iw.compare(m, l))

		// Not for a Scan, nor without a range condition, nor on a short page.
		sw := fuzzWalk{limit: 2, scan: true}
		require.NotEmpty(t, sw.compare(m, l))

		iw.rangeCond = false
		require.NotEmpty(t, iw.compare(m, l))

		iw.rangeCond, iw.limit = true, 3
		require.NotEmpty(t, iw.compare(m, l))

		// Not for an index over another attribute.
		ow := fuzzWalk{limit: 2, tieAttr: "lr", rangeCond: true}
		require.NotEmpty(t, ow.compare(m, l))
	})

	t.Run("unordered walks compare items as sets, not page by page", func(t *testing.T) {
		nw := fuzzWalk{limit: 2, scan: true}
		m := []traceEntry{unpaged, walkPage("2", "2", "1"), walkPage("", "4", "3")}
		require.Empty(t, nw.compare(m, local))
	})

	t.Run("unordered walk with a wrong LastEvaluatedKey shape", func(t *testing.T) {
		nw := fuzzWalk{limit: 2, scan: true}
		m := []traceEntry{unpaged, walkPage("2", "1", "2"), walkPage("", "3", "4")}
		m[1].Response.(map[string]any)["LastEvaluatedKey"] = map[string]any{"pk": map[string]any{"S": "a"}}
		require.NotEmpty(t, nw.compare(m, local))
	})

	t.Run("unordered walk with another page count", func(t *testing.T) {
		nw := fuzzWalk{limit: 2, tieAttr: "sk"}
		m := []traceEntry{unpaged, walkPage("1", "1"), walkPage("3", "2", "3"), walkPage("4", "4"), walkPage("")}
		require.NotEmpty(t, nw.compare(m, local))

		// An extra empty page is the #153 allowance of any Query with a sort key condition.
		extra := []traceEntry{unpaged, walkPage("2", "1", "2"), walkPage("4", "3", "4"), walkPage("")}
		require.NotEmpty(t, nw.compare(extra, local))
	})

	t.Run("local loses items tied with its last one", func(t *testing.T) {
		iw := fuzzWalk{limit: 2, tieAttr: "sk", rangeCond: true}
		un := walkPage("", "1", "2", "2")
		un.Response.(map[string]any)["Items"] = []any{walkItem("1"), walkItem("2"), tiedItem("2")}
		m := []traceEntry{un, walkPage("2", "1", "2"), walkPage("", "2")}
		m[2].Response.(map[string]any)["Items"] = []any{tiedItem("2")}
		l := []traceEntry{un, walkPage("", "1", "2")}
		require.Empty(t, iw.compare(m, l))

		// Not on a short page, without a range condition, or for an item that is not tied.
		short := fuzzWalk{limit: 3, tieAttr: "sk", rangeCond: true}
		require.NotEmpty(t, short.compare(m, l))

		noRange := iw
		noRange.rangeCond = false
		require.NotEmpty(t, noRange.compare(m, l))

		un2 := walkPage("", "1", "2", "3")
		l2 := []traceEntry{un2, walkPage("", "1", "2")}
		m2 := []traceEntry{un2, walkPage("2", "1", "2"), walkPage("", "3")}
		require.NotEmpty(t, iw.compare(m2, l2))

		// minidyn losing the same item is a failure.
		require.NotEmpty(t, iw.compare(l, m))

		// Only the GSI over the table's sort key loses tied items in Local: not an LSI or
		// another GSI.
		for _, attr := range []string{"lr", "r"} {
			other := iw
			other.tieAttr = attr
			require.NotEmpty(t, other.compare(m, l), attr)
		}
	})
}

func withScanned(e traceEntry, n int) traceEntry {
	e.Response.(map[string]any)["ScannedCount"] = json.Number(strconv.Itoa(n))

	return e
}

func errPage(msg string) traceEntry {
	return traceEntry{
		Op: "Query", Status: http.StatusBadRequest,
		Response: map[string]any{"__type": "x", "message": msg},
	}
}

func TestFuzzWalkTightenedChecks(t *testing.T) {
	un := walkPage("", "1", "2", "3", "4")

	t.Run("a filtered walk losing tied items", func(t *testing.T) {
		fw := fuzzWalk{limit: 2, tieAttr: "sk", rangeCond: true, filtered: true, keyAttrs: []string{"pk", "sk"}}
		unf := walkPage("", "2", "2")
		unf.Response.(map[string]any)["Items"] = []any{walkItem("2"), tiedItem("2")}
		// Local scanned Limit items, returned one (the other was filtered out) and ended.
		l := []traceEntry{unf, withScanned(walkPage("", "2"), 2)}
		m := []traceEntry{unf, withScanned(walkPage("2", "2"), 2), withScanned(walkPage(""), 1)}
		m[2].Response.(map[string]any)["Items"] = []any{tiedItem("2")}
		require.Empty(t, fw.compare(m, l))

		// Not when Local scanned fewer than Limit items, nor with an empty last page.
		short := []traceEntry{unf, withScanned(walkPage("", "2"), 1)}
		require.NotEmpty(t, fw.compare(m, short))

		empty := []traceEntry{unf, withScanned(walkPage(""), 2)}
		require.NotEmpty(t, fw.compare(m, empty))
	})

	t.Run("a page that scanned more than Limit", func(t *testing.T) {
		w := fuzzWalk{limit: 2, ordered: true}
		m := []traceEntry{un, walkPage("2", "1", "2"), withScanned(walkPage("", "3", "4"), 3)}
		require.NotEmpty(t, w.compare(m, m))
	})

	t.Run("the extra empty page scanned items", func(t *testing.T) {
		iw := fuzzWalk{limit: 2, tieAttr: "sk", rangeCond: true, filtered: true}
		unf := walkPage("", "1", "2")
		l := []traceEntry{unf, walkPage("", "1", "2")}
		m := []traceEntry{unf, walkPage("2", "1", "2"), walkPage("")}
		require.Empty(t, iw.compare(m, l))

		m[2] = withScanned(walkPage(""), 1)
		require.NotEmpty(t, iw.compare(m, l))
	})

	t.Run("a LastEvaluatedKey missing an attribute when Local stops early", func(t *testing.T) {
		iw := fuzzWalk{limit: 2, tieAttr: "sk", rangeCond: true, keyAttrs: []string{"pk", "sk"}}
		unt := walkPage("", "1", "2", "2")
		unt.Response.(map[string]any)["Items"] = []any{walkItem("1"), walkItem("2"), tiedItem("2")}
		l := []traceEntry{unt, walkPage("", "1", "2")}
		m := []traceEntry{unt, walkPage("2", "1", "2"), walkPage("", "2")}
		m[2].Response.(map[string]any)["Items"] = []any{tiedItem("2")}
		require.Empty(t, iw.compare(m, l))

		m[1].Response.(map[string]any)["LastEvaluatedKey"] = map[string]any{"pk": map[string]any{"S": "a"}}
		require.NotEmpty(t, iw.compare(m, l))
	})

	t.Run("error messages are compared in known mode only", func(t *testing.T) {
		m := []traceEntry{un, errPage("one")}
		l := []traceEntry{un, errPage("two")}
		require.Empty(t, fuzzWalk{limit: 2}.compare(m, l))
		require.NotEmpty(t, fuzzWalk{limit: 2, known: true}.compare(m, l))
	})
}

func TestFuzzNormalizeLSITies(t *testing.T) {
	item := func(pk, lr string) any {
		return map[string]any{
			"pk": map[string]any{"S": pk}, "sk": map[string]any{"S": "x"},
			fuzzLSIRange: map[string]any{"S": lr},
		}
	}
	call := func(items ...any) traceEntry {
		return traceEntry{
			Op: "Query", Status: http.StatusOK,
			Request:  map[string]any{"IndexName": fuzzLSI},
			Response: map[string]any{"Items": items},
		}
	}

	// Two engines differ only in the order of items tied on lr.
	a := fuzzNormalize(call(item("a", "1"), item("b", "2"), item("c", "2")))
	b := fuzzNormalize(call(item("a", "1"), item("c", "2"), item("b", "2")))
	require.Equal(t, a, b)

	// Items with different lr keep their order.
	c := fuzzNormalize(call(item("a", "2"), item("b", "1")))
	d := fuzzNormalize(call(item("b", "1"), item("a", "2")))
	require.NotEqual(t, c, d)
}

func tiedItem(sk string) any {
	return map[string]any{"pk": map[string]any{"S": "b"}, "sk": map[string]any{"S": sk}}
}

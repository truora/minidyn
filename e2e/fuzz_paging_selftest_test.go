package e2e

import (
	"net/http"
	"testing"

	"github.com/stretchr/testify/require"
)

// Checks of the paging comparison itself (no engine needed): it must accept the documented
// #153 difference and nothing else.

func walkItem(sk string) any {
	return map[string]any{"pk": map[string]any{"S": "a"}, "sk": map[string]any{"S": sk}}
}

func walkPage(lek string, sks ...string) traceEntry {
	items := make([]any, 0, len(sks))
	for _, sk := range sks {
		items = append(items, walkItem(sk))
	}

	resp := map[string]any{"Items": items, "Count": len(items), "ScannedCount": len(items)}
	if lek != "" {
		resp["LastEvaluatedKey"] = walkItem(lek)
	}

	return traceEntry{Op: "Query", Status: http.StatusOK, Response: resp}
}

func TestFuzzWalkCompare(t *testing.T) {
	w := fuzzWalk{limit: 2, ordered: true, rangeCond: true}
	unpaged := walkPage("", "1", "2", "3")

	// Local ends on the bound without a key.
	local := []traceEntry{unpaged, walkPage("2", "1", "2"), walkPage("", "3")}

	t.Run("identical walks", func(t *testing.T) {
		require.Empty(t, w.compare(local, local))
	})

	t.Run("#153 key and extra empty page", func(t *testing.T) {
		m := []traceEntry{unpaged, walkPage("2", "1", "2"), walkPage("3", "3"), walkPage("")}
		require.Empty(t, w.compare(m, local))
	})

	t.Run("extra page without a range condition", func(t *testing.T) {
		m := []traceEntry{unpaged, walkPage("2", "1", "2"), walkPage("3", "3"), walkPage("")}
		nw := w
		nw.rangeCond = false
		require.NotEmpty(t, nw.compare(m, local))
	})

	t.Run("extra page that has items", func(t *testing.T) {
		m := []traceEntry{unpaged, walkPage("2", "1", "2"), walkPage("3", "3"), walkPage("", "4")}
		require.NotEmpty(t, w.compare(m, local))
	})

	t.Run("missing item", func(t *testing.T) {
		m := []traceEntry{unpaged, walkPage("1", "1"), walkPage("", "3")}
		require.NotEmpty(t, w.compare(m, local))
	})

	t.Run("duplicated item", func(t *testing.T) {
		m := []traceEntry{unpaged, walkPage("2", "1", "2"), walkPage("3", "2", "3"), walkPage("")}
		require.NotEmpty(t, w.compare(m, local))
	})

	t.Run("page above limit", func(t *testing.T) {
		m := []traceEntry{unpaged, walkPage("", "1", "2", "3")}
		require.NotEmpty(t, w.compare(m, local))
	})

	t.Run("walk never ends", func(t *testing.T) {
		m := []traceEntry{unpaged, walkPage("2", "1", "2"), walkPage("3", "3")}
		require.NotEmpty(t, w.compare(m, local))
	})

	t.Run("error on one side", func(t *testing.T) {
		bad := traceEntry{Op: "Query", Status: http.StatusBadRequest, Response: map[string]any{"__type": "x"}}
		require.NotEmpty(t, w.compare([]traceEntry{unpaged, walkPage("2", "1", "2"), bad}, local))
	})

	t.Run("pages are not compared when unordered", func(t *testing.T) {
		nw := fuzzWalk{limit: 2, tieAttr: "sk"}
		m := []traceEntry{unpaged, walkPage("1", "1"), walkPage("3", "2", "3"), walkPage("")}
		require.Empty(t, nw.compare(m, local))
	})

	t.Run("local loses items tied with its last one", func(t *testing.T) {
		iw := fuzzWalk{limit: 2, tieAttr: "sk", rangeCond: true}
		un := walkPage("", "1", "2", "2")
		un.Response.(map[string]any)["Items"] = []any{walkItem("1"), walkItem("2"), tiedItem("2")}
		m := []traceEntry{un, walkPage("2", "1", "2"), walkPage("", "2")}
		m[2].Response.(map[string]any)["Items"] = []any{tiedItem("2")}
		l := []traceEntry{un, walkPage("", "1", "2")}
		require.Empty(t, iw.compare(m, l))

		// Not on a full page, without a range condition, or for an item that is not tied.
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
	})
}

func tiedItem(sk string) any {
	return map[string]any{"pk": map[string]any{"S": "b"}, "sk": map[string]any{"S": sk}}
}

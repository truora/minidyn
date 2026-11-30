package e2e

import (
	"context"
	"encoding/json"
	"fmt"
	"maps"
	"net/http"
	"slices"
	"sort"
	"strings"

	"github.com/aws/aws-sdk-go-v2/aws"
	"github.com/aws/aws-sdk-go-v2/service/dynamodb"
	dynamodbtypes "github.com/aws/aws-sdk-go-v2/service/dynamodb/types"
	"github.com/google/go-cmp/cmp"
	"github.com/google/go-cmp/cmp/cmpopts"
)

// The "page until empty" operation of the differential fuzzer: a Query or Scan with a small
// Limit, resumed with each page's LastEvaluatedKey until there is none. The single-call Query
// operation can't combine Limit with a range condition (#153, see Query in fuzz_gen_test.go),
// so paging that ends on a range bound is covered here, on the table, the local index and the
// global index, in both directions.
//
// A walk is compared as a whole (fuzzWalk.compare). For each engine, the pages must obey
// Limit, the walk must end, and the union of the pages must equal the unpaged result. Across
// engines the unpaged results and the unions must be equal, and, where the order is defined
// (a table Query), so must every page. Where it is not (a Scan, or an index whose entries
// share a sort key), the items are compared as sets, but the number of pages and the attribute
// names of each page's LastEvaluatedKey must still match.

const (
	// fuzzMaxPages bounds a walk: a LastEvaluatedKey that never runs out is a failure.
	fuzzMaxPages = 200
)

// fuzzWalk describes what a paging operation reads, for its comparison.
type fuzzWalk struct {
	limit int
	// ordered: items come in a defined order, so pages compare one to one (a table Query).
	ordered bool
	// tieAttr is the index range key of an index Query: items sharing its value have no
	// defined order. Empty otherwise.
	tieAttr string
	// scan: the order is unspecified, so items are compared as a set.
	scan bool
	// rangeCond: the key condition has a sort key condition (#153 applies).
	rangeCond bool
	// filtered: the walk has a FilterExpression, so a page can be short without being the last.
	filtered bool
	// keyAttrs are the attribute names a LastEvaluatedKey of the walk must have: the table's
	// hash and range keys plus those of the index walked.
	keyAttrs []string
	// known is the fuzzer's known mode: error messages are compared too.
	known bool
}

// pagedRead returns a "page until empty" operation: a Query of the table, the local index or
// the global index (each with a random sort key condition), or a Scan of one of them (with a
// random filter), with Limit 1..3 and a random direction.
func (g *fuzzGen) pagedRead() fuzzOp {
	e := newFuzzExpr()
	limit := int32(1 + g.rng.IntN(3)) //nolint:gosec // 1..3
	walk := fuzzWalk{limit: int(limit), known: g.known, keyAttrs: []string{"pk", "sk"}}

	var filter *string

	if g.chance(0.3) {
		filter = aws.String(g.condition(e))
		walk.filtered = true
	}

	index := pick(g, "", "", fuzzGSI, fuzzLSI)

	if g.chance(0.35) {
		return g.pagedScan(e, walk, index, filter, limit)
	}

	forward := g.chance(0.5)
	in := &dynamodb.QueryInput{
		TableName:        aws.String(fuzzTable),
		ScanIndexForward: aws.Bool(forward),
		FilterExpression: filter,
	}

	switch index {
	case fuzzGSI:
		in.IndexName = aws.String(fuzzGSI)
		cond := g.skCondition(e, g.schema.idxRange, g.schema.idxRangeType)
		in.KeyConditionExpression = aws.String(e.name("g") + " = " + e.val(fzS(pick(g, "g1", "g2"))) + cond)
		walk.tieAttr, walk.rangeCond = g.schema.idxRange, cond != ""
		walk.keyAttrs = indexKeyAttrs(walk.keyAttrs, "g", g.schema.idxRange)
	case fuzzLSI:
		in.IndexName = aws.String(fuzzLSI)
		cond := g.skCondition(e, fuzzLSIRange, dynamodbtypes.ScalarAttributeTypeS)
		in.KeyConditionExpression = aws.String(e.name("pk") + " = " + e.val(g.pk()) + cond)
		walk.tieAttr, walk.rangeCond = fuzzLSIRange, cond != ""
		walk.keyAttrs = indexKeyAttrs(walk.keyAttrs, fuzzLSIRange)
	default:
		cond := g.skCondition(e, "sk", g.schema.skType)
		in.KeyConditionExpression = aws.String(e.name("pk") + " = " + e.val(g.pk()) + cond)
		walk.ordered, walk.rangeCond = true, cond != ""
	}

	in.ExpressionAttributeNames = e.namesOrNil()
	in.ExpressionAttributeValues = e.valuesOrNil()

	run := func(ctx context.Context, c *dynamodb.Client) {
		unpaged := *in
		_, err := c.Query(ctx, &unpaged)
		if err != nil {
			return
		}

		paged := *in
		paged.Limit = aws.Int32(limit)

		for range fuzzMaxPages {
			out, err := c.Query(ctx, &paged)
			if err != nil || len(out.LastEvaluatedKey) == 0 {
				return
			}

			paged.ExclusiveStartKey = out.LastEvaluatedKey
		}
	}

	return fuzzOp{name: "PagedQuery", run: run, compare: walk.compare}
}

// indexKeyAttrs adds an index's key attributes to the table's, without repeats.
func indexKeyAttrs(table []string, index ...string) []string {
	out := slices.Clone(table)

	for _, a := range index {
		if !slices.Contains(out, a) {
			out = append(out, a)
		}
	}

	return out
}

func (g *fuzzGen) pagedScan(e *fuzzExpr, walk fuzzWalk, index string, filter *string, limit int32) fuzzOp {
	in := &dynamodb.ScanInput{TableName: aws.String(fuzzTable), FilterExpression: filter}

	switch index {
	case fuzzGSI:
		in.IndexName = aws.String(index)
		walk.keyAttrs = indexKeyAttrs(walk.keyAttrs, "g", g.schema.idxRange)
	case fuzzLSI:
		in.IndexName = aws.String(index)
		walk.keyAttrs = indexKeyAttrs(walk.keyAttrs, fuzzLSIRange)
	}

	in.ExpressionAttributeNames = e.namesOrNil()
	in.ExpressionAttributeValues = e.valuesOrNil()
	walk.scan = true

	run := func(ctx context.Context, c *dynamodb.Client) {
		unpaged := *in
		_, err := c.Scan(ctx, &unpaged)
		if err != nil {
			return
		}

		paged := *in
		paged.Limit = aws.Int32(limit)

		for range fuzzMaxPages {
			out, err := c.Scan(ctx, &paged)
			if err != nil || len(out.LastEvaluatedKey) == 0 {
				return
			}

			paged.ExclusiveStartKey = out.LastEvaluatedKey
		}
	}

	return fuzzOp{name: "PagedScan", run: run, compare: walk.compare}
}

// compare checks the calls of one walk on each engine: the first is the unpaged read, the rest
// are the pages. It returns a description of the first difference, or "".
func (w fuzzWalk) compare(minidyn, local []traceEntry) string {
	// An error ends the walk. Both engines must fail the same way, at the same call.
	if failed(minidyn) || failed(local) {
		return diffComparable(minidyn, local, w.known)
	}

	var problems []string

	unpaged := map[string][]any{}
	pages := map[string][][]any{}

	for _, run := range []struct {
		name  string
		calls []traceEntry
	}{{"minidyn", minidyn}, {"dynamodb-local", local}} {
		name := run.name
		un, ps, err := w.split(run.calls)
		if err != "" {
			problems = append(problems, name+": "+err)

			continue
		}

		unpaged[name], pages[name] = un, ps
	}

	if len(problems) > 0 {
		return strings.Join(problems, "\n")
	}

	lostTied := false

	// The union of the pages is the unpaged result, whatever the page boundaries.
	for _, name := range []string{"minidyn", "dynamodb-local"} {
		d := cmp.Diff(w.canon(unpaged[name]), w.canon(flatten(pages[name])), cmpopts.EquateEmpty())
		if d == "" {
			continue
		}

		if name == "dynamodb-local" && w.localLostTiedItems(unpaged[name], pages[name], scannedOf(local[len(local)-1])) {
			lostTied = true

			continue
		}

		return fmt.Sprintf("%s: the union of the pages differs from the unpaged result (-unpaged +pages):\n%s", name, d)
	}

	if d := cmp.Diff(w.canon(unpaged["minidyn"]), w.canon(unpaged["dynamodb-local"]), cmpopts.EquateEmpty()); d != "" {
		return "the unpaged results differ (-minidyn +dynamodb-local):\n" + d
	}

	if !w.ordered {
		return w.comparePageShapes(minidyn[1:], local[1:], lostTied)
	}

	return w.comparePages(minidyn, local)
}

// keyNames is the sorted set of attribute names of a page's LastEvaluatedKey.
func keyNames(e traceEntry) []string {
	k, _ := lastKeyOf(e).(map[string]any)
	names := make([]string, 0, len(k))

	for n := range k {
		names = append(names, n)
	}

	sort.Strings(names)

	return names
}

// comparePageShapes is the comparison of the walks whose page contents are unordered (a Scan or
// an index Query): the engines must make the same number of pages, and each page's
// LastEvaluatedKey must have the same attribute names (a table key and index key for an index).
// The differences allowed are the documented ones of #153: the extra empty page of an index
// Query that ends on its range bound (extraEmptyPage), and the loss of Local (lostTied): its
// walk ends early, so minidyn may make more pages. In both, the key shapes are compared up to
// Local's last page, which has no key.
func (w fuzzWalk) comparePageShapes(m, l []traceEntry, lostTied bool) string {
	n := len(l)

	if w.tieAttr != "" && w.extraEmptyPage(m, l) {
		n--
	} else if lostTied {
		if len(m) < len(l) {
			return fmt.Sprintf("minidyn made %d pages, fewer than dynamodb-local's %d", len(m), len(l))
		}

		n--
	} else if len(m) != len(l) {
		return fmt.Sprintf("minidyn made %d pages, dynamodb-local %d\nminidyn:        %s\ndynamodb-local: %s",
			len(m), len(l), lastCall(m), lastCall(l))
	}

	for i := range n {
		if d := cmp.Diff(keyNames(m[i]), keyNames(l[i])); d != "" {
			return fmt.Sprintf("page %d: LastEvaluatedKey attributes differ (-minidyn +dynamodb-local):\n%s", i, d)
		}
	}

	// Where Local's pages stop short of minidyn's, minidyn's keys must still have the attributes
	// of the walk's table and index keys.
	if len(w.keyAttrs) > 0 {
		want := slices.Clone(w.keyAttrs)
		sort.Strings(want)

		for i := n; i < len(m)-1; i++ {
			if d := cmp.Diff(keyNames(m[i]), want); d != "" {
				return fmt.Sprintf("page %d: LastEvaluatedKey attributes are not the walk's keys (-minidyn +expected):\n%s", i, d)
			}
		}
	}

	return ""
}

// failed reports whether any call of a walk was an error.
func failed(calls []traceEntry) bool {
	for _, c := range calls {
		if c.Status != http.StatusOK {
			return true
		}
	}

	return false
}

func diffComparable(minidyn, local []traceEntry, known bool) string {
	if len(minidyn) != len(local) {
		return fmt.Sprintf("a call failed: minidyn made %d calls, dynamodb-local %d\nminidyn:        %s\ndynamodb-local: %s",
			len(minidyn), len(local), lastCall(minidyn), lastCall(local))
	}

	for i := range minidyn {
		if d := cmp.Diff(fuzzComparable(minidyn[i], known), fuzzComparable(local[i], known)); d != "" {
			return fmt.Sprintf("call %d of the walk differs:\n%s\nminidyn:        %s\ndynamodb-local: %s",
				i, d, lastCall(minidyn[i:i+1]), lastCall(local[i:i+1]))
		}
	}

	return ""
}

func lastCall(calls []traceEntry) string {
	if len(calls) == 0 {
		return "(none)"
	}

	c := calls[len(calls)-1]

	return fmt.Sprintf("%d %s", c.Status, fuzzJSON(c.Response))
}

// split separates the unpaged items from the pages' items and checks what must hold on one
// engine: Limit is obeyed and the walk ends. err is "" when it does.
func (w fuzzWalk) split(calls []traceEntry) (unpaged []any, pages [][]any, err string) {
	unpaged = itemsOf(calls[0])

	for i, c := range calls[1:] {
		items := itemsOf(c)
		if len(items) > w.limit {
			return nil, nil, fmt.Sprintf("page %d has %d items, above Limit %d", i, len(items), w.limit)
		}

		if n := scannedOf(c); n > w.limit {
			return nil, nil, fmt.Sprintf("page %d scanned %d items, above Limit %d", i, n, w.limit)
		}

		pages = append(pages, items)
	}

	if len(pages) == 0 {
		return nil, nil, "no page was read"
	}

	if lastKeyOf(calls[len(calls)-1]) != nil {
		return nil, nil, fmt.Sprintf("the walk did not end after %d pages: the last one still has a LastEvaluatedKey",
			len(pages))
	}

	return unpaged, pages, ""
}

// scannedOf is the ScannedCount of a page, or -1 when it has none. The trace is decoded with
// UseNumber.
func scannedOf(e traceEntry) int {
	n, ok := respOf(e)["ScannedCount"].(json.Number)
	if !ok {
		return -1
	}

	v, err := n.Int64()
	if err != nil {
		return -1
	}

	return int(v)
}

func respOf(e traceEntry) map[string]any {
	r, _ := e.Response.(map[string]any)

	return r
}

func itemsOf(e traceEntry) []any {
	items, _ := respOf(e)["Items"].([]any)

	return items
}

func lastKeyOf(e traceEntry) any { return respOf(e)["LastEvaluatedKey"] }

func flatten(pages [][]any) []any {
	var out []any

	for _, p := range pages {
		out = append(out, p...)
	}

	return out
}

// canon puts items in the order the walk guarantees: as returned for a table Query, sorted
// within runs of equal index keys for an index Query, fully sorted for a Scan.
func (w fuzzWalk) canon(items []any) []any {
	switch {
	case w.scan:
		out, _ := sortedByJSON(items).([]any)

		return out
	case w.tieAttr != "":
		return sortTies(items, w.tieAttr)
	default:
		return items
	}
}

// extraEmptyPage reports whether minidyn's pages m are Local's l plus the documented #153 extra
// page: the walk has a key condition with a range, minidyn's last page is empty and has no key,
// the page before it has a key where Local's last page has none, and that page is full, as it
// stopped at Limit: Limit items without a filter, Limit scanned items with one.
func (w fuzzWalk) extraEmptyPage(m, l []traceEntry) bool {
	if !w.rangeCond || len(m) != len(l)+1 || len(l) == 0 {
		return false
	}

	extra, full := m[len(m)-1], m[len(m)-2]

	if len(itemsOf(extra)) != 0 || scannedOf(extra) != 0 || lastKeyOf(extra) != nil ||
		lastKeyOf(full) == nil || lastKeyOf(l[len(l)-1]) != nil {
		return false
	}

	if w.filtered {
		return scannedOf(full) == w.limit
	}

	return len(itemsOf(full)) == w.limit
}

// comparePages compares the pages of a table Query one to one. The only difference allowed is
// the documented one at the end of the sort key range (#153, e2e/README.md "Intentional
// divergences"): a full last page ends on the inclusive bound, where DynamoDB Local returns
// no LastEvaluatedKey and minidyn does, followed by one more page without items or key. In
// that case minidyn's last page is compared without its key and the extra page is dropped;
// the extra page must be empty and end the walk, so nothing else can hide in it.
func (w fuzzWalk) comparePages(minidyn, local []traceEntry) string {
	m, l := minidyn[1:], local[1:]

	if w.extraEmptyPage(m, l) {
		full := m[len(m)-2]
		m = append([]traceEntry(nil), m[:len(m)-1]...)
		stripped := maps.Clone(respOf(full))
		delete(stripped, "LastEvaluatedKey")
		m[len(m)-1] = traceEntry{Op: full.Op, Status: full.Status, Response: stripped}
	}

	if len(m) != len(l) {
		return fmt.Sprintf("minidyn made %d pages, dynamodb-local %d\nminidyn:        %s\ndynamodb-local: %s",
			len(m), len(l), lastCall(m), lastCall(l))
	}

	for i := range m {
		if d := cmp.Diff(fuzzComparable(m[i], false), fuzzComparable(l[i], false)); d != "" {
			return fmt.Sprintf("page %d differs (-minidyn +dynamodb-local):\n%s\nminidyn:        %s\ndynamodb-local: %s",
				i, d, lastCall(m[i:i+1]), lastCall(l[i:i+1]))
		}
	}

	return ""
}

// localLostTiedItems reports whether Local's walk of an index ended early in the way e2e/README.md
// describes under #153: a full last page ends on the inclusive end of the sort key range, Local
// returns no LastEvaluatedKey, and items that share that index key with the last item, and
// follow it, were never read. What it accepts: the walk has a key sort condition, Local's
// last page is full (Limit items, or Limit scanned items on a filtered walk), every item Local returned is in the unpaged result, and every missing
// one shares the index range key of Local's last item. It does not check that this key sits
// on the condition's bound (the walk does not record the bound, and begins_with and BETWEEN
// have none to compare), so a loss of tied items elsewhere in the range would also pass.
// minidyn is held to the strict check, as its key makes the walk continue.
//
// Seed 387 at 120 ops reproduces the loss:
//
//	MINIDYN_E2E_FUZZ_SEED=387 MINIDYN_E2E_FUZZ_OPS=120 go run ./tools/run-e2e TestE2E_Fuzz -count=1
//
// #224 tracks checking this behavior against real DynamoDB.
func (w fuzzWalk) localLostTiedItems(unpaged []any, pages [][]any, lastScanned int) bool {
	if w.tieAttr == "" || !w.rangeCond || len(pages) == 0 {
		return false
	}

	// The last page is full: Limit items, or Limit scanned items on a filtered walk.
	last := pages[len(pages)-1]
	if len(last) == 0 {
		return false
	}

	if w.filtered {
		if lastScanned != w.limit {
			return false
		}
	} else if len(last) != w.limit {
		return false
	}

	tied := attrOf(last[len(last)-1], w.tieAttr)

	// Items the walk returned, by identity: all of them must be in the unpaged result.
	remaining := map[string]int{}

	for _, it := range unpaged {
		remaining[itemKey(it)]++
	}

	for _, it := range flatten(pages) {
		if remaining[itemKey(it)] == 0 {
			return false
		}

		remaining[itemKey(it)]--
	}

	lost := 0

	for _, it := range unpaged {
		if remaining[itemKey(it)] == 0 {
			continue
		}

		remaining[itemKey(it)]--
		lost++

		if !cmp.Equal(attrOf(it, w.tieAttr), tied) {
			return false
		}
	}

	return lost > 0
}

// itemKey is the identity of an item: its canonical JSON (map keys are marshaled sorted).
func itemKey(item any) string {
	b, _ := json.Marshal(item)

	return string(b)
}

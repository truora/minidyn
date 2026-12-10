package main

import (
	"fmt"
	"sort"
	"strings"
	"time"
)

// Cases for #224 on pagination: when LastEvaluatedKey is returned, how Limit, filters and the
// 1 MB cut interact, ExclusiveStartKey validation and Limit validation.

func init() {
	register(
		Case{Name: "PageTableLEK", Issue: "#224 LastEvaluatedKey on a table Query: range end vs peek", Run: pageTableLEK},
		Case{Name: "PageFilterLimit", Issue: "#224 FilterExpression and Select COUNT with Limit", Run: pageFilterLimit},
		Case{Name: "PageSizeCut", Issue: "#224 pages cut by the 1 MB limit", Run: pageSizeCut},
		Case{Name: "PageScan", Issue: "#224 Scan Limit, segments", Run: pageScan},
		Case{Name: "PageGSI", Issue: "#224 GSI Query/Scan LastEvaluatedKey at the end, determinism", Run: pageGSI},
		Case{Name: "PageIndexOther", Issue: "#224 hash-only GSI and LSI at the end of the range", Run: pageIndexOther},
		Case{Name: "PageStartKey", Issue: "#224 ExclusiveStartKey edge cases", Run: pageStartKey},
		Case{Name: "PageLimitValues", Issue: "#224 Limit 0, negative, above 1000", Run: pageLimitValues},
	)
}

// ---- helpers ------------------------------------------------------------------------------

type pgQ struct {
	Table, Index, Cond string
	Vals, Names, Start Raw
	Filter, Select     string
	Proj               string
	Limit              *int
	Back               bool
	Scan               bool
	Cons               bool
	Seg, Total         int
}

//go:fix inline
func pgL(n int) *int { return new(n) }

func pgS(kv ...string) Raw {
	args := make([]any, 0, len(kv))

	for i := 0; i+1 < len(kv); i += 2 {
		args = append(args, kv[i], S(kv[i+1]))
	}

	return Obj(args...)
}

func pgBody(q pgQ) Raw {
	kv := []any{"TableName", q.Table}

	if q.Index != "" {
		kv = append(kv, "IndexName", q.Index)
	}

	if q.Cond != "" {
		kv = append(kv, "KeyConditionExpression", q.Cond)
	}

	if q.Filter != "" {
		kv = append(kv, "FilterExpression", q.Filter)
	}

	if q.Proj != "" {
		kv = append(kv, "ProjectionExpression", q.Proj)
	}

	if q.Names != "" {
		kv = append(kv, "ExpressionAttributeNames", q.Names)
	}

	if q.Vals != "" {
		kv = append(kv, "ExpressionAttributeValues", q.Vals)
	}

	if q.Select != "" {
		kv = append(kv, "Select", q.Select)
	}

	if !q.Scan {
		kv = append(kv, "ScanIndexForward", !q.Back)
	}

	if q.Cons {
		kv = append(kv, "ConsistentRead", true)
	}

	if q.Limit != nil {
		kv = append(kv, "Limit", *q.Limit)
	}

	if q.Start != "" {
		kv = append(kv, "ExclusiveStartKey", q.Start)
	}

	if q.Scan && q.Total > 0 {
		kv = append(kv, "Segment", q.Seg, "TotalSegments", q.Total)
	}

	return Obj(kv...)
}

func pgCall(p *Probe, q pgQ) Resp {
	op := "Query"
	if q.Scan {
		op = "Scan"
	}

	return p.Call(op, pgBody(q))
}

func pgAttr(v any) string {
	m, _ := v.(map[string]any)
	for _, x := range m {
		return fmt.Sprint(x)
	}

	return "?"
}

func pgKeys(r Resp) string {
	items, _ := r.JSON["Items"].([]any)
	out := make([]string, 0, len(items))

	for _, it := range items {
		m, _ := it.(map[string]any)
		out = append(out, pgAttr(m["pk"])+"/"+pgAttr(m["sk"]))
	}

	return "[" + strings.Join(out, " ") + "]"
}

func pgLEK(r Resp) string {
	m, ok := r.JSON["LastEvaluatedKey"].(map[string]any)
	if !ok {
		return "none"
	}

	names := make([]string, 0, len(m))
	for k := range m {
		names = append(names, k)
	}

	sort.Strings(names)

	parts := make([]string, 0, len(names))
	for _, k := range names {
		parts = append(parts, k+"="+pgAttr(m[k]))
	}

	return "{" + strings.Join(parts, ",") + "}"
}

func pgRes(r Resp) string {
	if !r.OK() {
		return r.Short()
	}

	items := ""
	if _, ok := r.JSON["Items"]; ok {
		items = " items=" + pgKeys(r)
	}

	return fmt.Sprintf("OK%s Count=%v ScannedCount=%v LEK=%s", items, r.JSON["Count"], r.JSON["ScannedCount"], pgLEK(r))
}

// pgOne sends one request and notes it on one line.
func pgOne(p *Probe, label string, q pgQ) Resp {
	r := pgCall(p, q)
	p.Note("%s: %s", label, pgRes(r))

	return r
}

// pgWalk follows LastEvaluatedKey until a page has none (at most maxPages) and notes one
// line per request. It returns the page lines.
func pgWalk(p *Probe, label string, q pgQ, maxPages int) []string {
	var lines []string

	for i := 1; i <= maxPages; i++ {
		r := pgCall(p, q)
		line := pgRes(r)
		lines = append(lines, line)
		p.Note("%s p%d: %s", label, i, line)

		if !r.OK() {
			return lines
		}

		lek, ok := r.JSON["LastEvaluatedKey"]
		if !ok {
			return lines
		}

		q.Start = jsonValue(lek)
	}

	p.Note("%s: stopped after %d pages", label, maxPages)

	return lines
}

func pgDir(back bool) string {
	if back {
		return "bwd"
	}

	return "fwd"
}

func pgPut(p *Probe, table string, item Raw) {
	p.MustCall("PutItem", Obj("TableName", table, "Item", item))
}

// pgCreate makes a PAY_PER_REQUEST table keyed pk/sk (S), with the attributes and indexes given.
func pgCreate(p *Probe, suffix string, attrs []string, gsis, lsis []Raw) string {
	name := p.TableName(suffix)

	defs := make([]any, 0, len(attrs))
	for _, a := range attrs {
		defs = append(defs, Obj("AttributeName", a, "AttributeType", "S"))
	}

	kv := []any{
		"TableName", name, "BillingMode", "PAY_PER_REQUEST",
		"AttributeDefinitions", Arr(defs...),
		"KeySchema", Arr(Obj("AttributeName", "pk", "KeyType", "HASH"), Obj("AttributeName", "sk", "KeyType", "RANGE")),
	}

	if len(gsis) > 0 {
		g := make([]any, len(gsis))
		for i, x := range gsis {
			g[i] = x
		}

		kv = append(kv, "GlobalSecondaryIndexes", Arr(g...))
	}

	if len(lsis) > 0 {
		l := make([]any, len(lsis))
		for i, x := range lsis {
			l[i] = x
		}

		kv = append(kv, "LocalSecondaryIndexes", Arr(l...))
	}

	p.CreateTable(name, Obj(kv...))

	return name
}

func pgGSI(name, hash, rng string) Raw {
	ks := []any{Obj("AttributeName", hash, "KeyType", "HASH")}
	if rng != "" {
		ks = append(ks, Obj("AttributeName", rng, "KeyType", "RANGE"))
	}

	return Obj("IndexName", name, "KeySchema", Arr(ks...), "Projection", Obj("ProjectionType", "ALL"))
}

func pgLSI(name, rng string) Raw {
	return Obj("IndexName", name,
		"KeySchema", Arr(Obj("AttributeName", "pk", "KeyType", "HASH"), Obj("AttributeName", rng, "KeyType", "RANGE")),
		"Projection", Obj("ProjectionType", "ALL"))
}

// pgWaitIndex polls (not recorded) until a full Scan of the index shows n items, then waits a
// second more.
func pgWaitIndex(p *Probe, table, index string, n int) {
	for range 40 {
		r := pgCall(p, pgQ{Table: table, Index: index, Scan: true})
		if c, _ := r.JSON["Count"].(float64); r.OK() && int(c) == n {
			break
		}

		time.Sleep(2 * time.Second)
	}

	time.Sleep(time.Second)
}

// ---- 1. table Query -----------------------------------------------------------------------

type pgShape struct {
	part, cond string
	extra      []string // more :name, value pairs
	limits     []int
}

func pageTableLEK(p *Probe) {
	t := p.SimpleTable("t", true)

	for _, sk := range []string{"1", "2", "3", "4", "5", "6"} {
		pgPut(p, t, pgS("pk", "a", "sk", sk))
	}

	for _, pk := range []string{"b", "c"} {
		pgPut(p, t, pgS("pk", pk, "sk", "1"))
		pgPut(p, t, pgS("pk", pk, "sk", "2"))
	}

	for _, pk := range []string{"m", "z"} {
		for _, sk := range []string{"x1", "x2", "y1"} {
			pgPut(p, t, pgS("pk", pk, "sk", sk))
		}
	}

	p.Note("data: a/1..6, b/1 b/2, c/1 c/2, m/x1 m/x2 m/y1, z/x1 z/x2 z/y1 (table pk/sk, all S)")

	shapes := []pgShape{
		{"a", "pk = :p", nil, []int{6, 5, 7, 3}},
		{"c", "pk = :p", nil, []int{2, 1, 3}},
		{"a", "pk = :p AND sk BETWEEN :lo AND :hi", []string{":lo", "2", ":hi", "3"}, []int{2, 1, 5}},
		{"a", "pk = :p AND sk BETWEEN :lo AND :hi", []string{":lo", "2", ":hi", "6"}, []int{5, 4}},
		{"a", "pk = :p AND sk < :x", []string{":x", "4"}, []int{3, 2, 10}},
		{"a", "pk = :p AND sk <= :x", []string{":x", "2"}, []int{2, 1, 3}},
		{"a", "pk = :p AND sk > :x", []string{":x", "4"}, []int{2, 3, 1}},
		{"a", "pk = :p AND sk >= :x", []string{":x", "5"}, []int{2, 1}},
		{"a", "pk = :p AND sk >= :x", []string{":x", "1"}, []int{6, 7}},
		{"a", "pk = :p AND sk <= :x", []string{":x", "6"}, []int{6}},
		{"a", "pk = :p AND sk < :x", []string{":x", "7"}, []int{6}},
		{"a", "pk = :p AND sk = :x", []string{":x", "3"}, []int{1, 2}},
		{"m", "pk = :p AND begins_with(sk, :x)", []string{":x", "x"}, []int{2, 1, 3}},
		{"m", "pk = :p AND begins_with(sk, :x)", []string{":x", "y"}, []int{1, 2}},
		{"z", "pk = :p AND begins_with(sk, :x)", []string{":x", "x"}, []int{2, 1}},
		{"z", "pk = :p AND begins_with(sk, :x)", []string{":x", "y"}, []int{1}},
		// empty ranges
		{"a", "pk = :p AND sk > :x", []string{":x", "6"}, []int{2}},
		{"a", "pk = :p AND sk BETWEEN :lo AND :hi", []string{":lo", "7", ":hi", "9"}, []int{2}},
		{"a", "pk = :p AND sk = :x", []string{":x", "9"}, []int{1}},
		{"a", "pk = :p AND sk < :x", []string{":x", "1"}, []int{1}},
		{"a", "pk = :p AND sk BETWEEN :lo AND :hi", []string{":lo", "3", ":hi", "3"}, []int{1}},
		{"nope", "pk = :p", nil, []int{1}},
	}

	for _, s := range shapes {
		vals := pgS(append([]string{":p", s.part}, s.extra...)...)

		for _, back := range []bool{false, true} {
			for _, lim := range s.limits {
				label := fmt.Sprintf("%s [%s %v] L%d %s", s.part, s.cond, s.extra, lim, pgDir(back))
				pgWalk(p, label, pgQ{Table: t, Cond: s.cond, Vals: vals, Limit: new(lim), Back: back}, 8)
			}
		}
	}
}

// ---- 2. filters ---------------------------------------------------------------------------

func pageFilterLimit(p *Probe) {
	t := p.SimpleTable("t", true)

	for i, v := range []string{"1", "1", "1", "0", "0", "0"} {
		pgPut(p, t, Obj("pk", S("a"), "sk", S(fmt.Sprint(i+1)), "v", N(v)))
	}

	for i, v := range []string{"1", "1", "0", "0", "1", "1"} {
		pgPut(p, t, Obj("pk", S("f"), "sk", S(fmt.Sprint(i+1)), "v", N(v)))
	}

	p.Note("data: a/1..6 v=1,1,1,0,0,0; f/1..6 v=1,1,0,0,1,1")

	one := func(part string) Raw { return Obj(":p", S(part), ":one", N("1")) }
	none := func(part string) Raw { return Obj(":p", S(part), ":x", N("99")) }

	for _, back := range []bool{false, true} {
		for _, lim := range []int{3, 2, 1, 6, 7} {
			for _, part := range []string{"a", "f"} {
				pgWalk(p, fmt.Sprintf("%s filter v=1 L%d %s", part, lim, pgDir(back)),
					pgQ{Table: t, Cond: "pk = :p", Filter: "v = :one", Vals: one(part), Limit: new(lim), Back: back}, 8)
			}
		}

		for _, lim := range []int{2, 6, 7} {
			pgWalk(p, fmt.Sprintf("f filter v=99 (nothing passes) L%d %s", lim, pgDir(back)),
				pgQ{Table: t, Cond: "pk = :p", Filter: "v = :x", Vals: none("f"), Limit: new(lim), Back: back}, 8)
		}

		for _, lim := range []int{2, 3, 6, 7} {
			for _, part := range []string{"a", "f"} {
				pgWalk(p, fmt.Sprintf("%s Select COUNT L%d %s", part, lim, pgDir(back)),
					pgQ{Table: t, Cond: "pk = :p", Select: "COUNT", Vals: pgS(":p", part), Limit: new(lim), Back: back}, 8)
				pgWalk(p, fmt.Sprintf("%s Select COUNT filter v=1 L%d %s", part, lim, pgDir(back)),
					pgQ{Table: t, Cond: "pk = :p", Select: "COUNT", Filter: "v = :one", Vals: one(part), Limit: new(lim), Back: back}, 8)
			}
		}
	}

	pgWalk(p, "a Select COUNT no limit", pgQ{Table: t, Cond: "pk = :p", Select: "COUNT", Vals: pgS(":p", "a")}, 4)

	// A range condition with a filter, Limit reached on the last in-range item.
	pgWalk(p, "f sk<=4 filter v=1 L4 fwd", pgQ{
		Table: t, Cond: "pk = :p AND sk <= :h", Filter: "v = :one",
		Vals: Obj(":p", S("f"), ":h", S("4"), ":one", N("1")), Limit: new(4),
	}, 4)
	pgWalk(p, "a sk BETWEEN 3 AND 4 filter v=1 L2 fwd", pgQ{
		Table: t, Cond: "pk = :p AND sk BETWEEN :lo AND :hi", Filter: "v = :one",
		Vals: Obj(":p", S("a"), ":lo", S("3"), ":hi", S("4"), ":one", N("1")), Limit: new(2),
	}, 4)
}

// ---- 3. 1 MB cut --------------------------------------------------------------------------

func pageSizeCut(p *Probe) {
	t := p.SimpleTable("t", true)
	pad := strings.Repeat("a", 350000)

	put := func(pk string, n int) {
		for i := 1; i <= n; i++ {
			pgPut(p, t, Obj("pk", S(pk), "sk", S(fmt.Sprint(i)), "pad", S(pad)))
		}
	}

	put("a", 6)
	put("d", 3)
	put("e", 2)
	p.Note("data: a/1..6, d/1..3, e/1..2, each item ~350000 bytes of pad (table pk/sk)")

	names := Obj("#p", "pk", "#s", "sk")

	for _, part := range []string{"a", "d", "e"} {
		for _, back := range []bool{false, true} {
			pgWalk(p, fmt.Sprintf("%s no Limit %s", part, pgDir(back)),
				pgQ{Table: t, Cond: "pk = :p", Vals: pgS(":p", part), Back: back}, 8)
			pgWalk(p, fmt.Sprintf("%s Projection pk,sk %s", part, pgDir(back)),
				pgQ{Table: t, Cond: "pk = :p", Vals: pgS(":p", part), Back: back, Proj: "#p, #s", Names: names}, 8)
			pgWalk(p, fmt.Sprintf("%s Select COUNT %s", part, pgDir(back)),
				pgQ{Table: t, Cond: "pk = :p", Vals: pgS(":p", part), Back: back, Select: "COUNT"}, 8)
		}
	}

	pgWalk(p, "a L5 fwd", pgQ{Table: t, Cond: "pk = :p", Vals: pgS(":p", "a"), Limit: new(5)}, 8)
	pgWalk(p, "a L2 fwd", pgQ{Table: t, Cond: "pk = :p", Vals: pgS(":p", "a"), Limit: new(2)}, 8)
	pgWalk(p, "d L3 fwd", pgQ{Table: t, Cond: "pk = :p", Vals: pgS(":p", "d"), Limit: new(3)}, 8)
	pgWalk(p, "a sk BETWEEN 1 AND 3 no Limit", pgQ{
		Table: t, Cond: "pk = :p AND sk BETWEEN :lo AND :hi",
		Vals: pgS(":p", "a", ":lo", "1", ":hi", "3"),
	}, 8)
	pgWalk(p, "a sk<=3 no Limit", pgQ{Table: t, Cond: "pk = :p AND sk <= :h", Vals: pgS(":p", "a", ":h", "3")}, 8)
	pgWalk(p, "d sk BETWEEN 1 AND 3 no Limit", pgQ{
		Table: t, Cond: "pk = :p AND sk BETWEEN :lo AND :hi",
		Vals: pgS(":p", "d", ":lo", "1", ":hi", "3"),
	}, 8)
	pgWalk(p, "d sk<=3 no Limit", pgQ{Table: t, Cond: "pk = :p AND sk <= :h", Vals: pgS(":p", "d", ":h", "3")}, 8)
	pgWalk(p, "a filter pad=\"zz\" (nothing passes) no Limit", pgQ{
		Table: t, Cond: "pk = :p", Filter: "#d = :z",
		Names: Obj("#d", "pad"), Vals: pgS(":p", "a", ":z", "zz"),
	}, 8)
	pgWalk(p, "Scan no Limit", pgQ{Table: t, Scan: true}, 10)
	pgWalk(p, "Scan Projection pk,sk", pgQ{Table: t, Scan: true, Proj: "#p, #s", Names: names}, 10)
	pgWalk(p, "Scan filter pad=zz", pgQ{Table: t, Scan: true, Filter: "#d = :z", Names: Obj("#d", "pad"), Vals: pgS(":z", "zz")}, 10)
}

// ---- 4. Scan ------------------------------------------------------------------------------

func pageScan(p *Probe) {
	t := p.SimpleTable("t", true)

	items := [][2]string{{"a", "1"}, {"a", "2"}, {"b", "1"}, {"c", "1"}, {"d", "1"}, {"e", "1"}}
	for _, it := range items {
		pgPut(p, t, pgS("pk", it[0], "sk", it[1]))
	}

	p.Note("data: a/1 a/2 b/1 c/1 d/1 e/1 (6 items)")

	for _, lim := range []int{6, 5, 7, 3, 1} {
		pgWalk(p, fmt.Sprintf("Scan L%d", lim), pgQ{Table: t, Scan: true, Limit: new(lim)}, 10)
	}

	for _, seg := range []int{0, 1} {
		pgWalk(p, fmt.Sprintf("Scan Segment %d/2 no Limit", seg), pgQ{Table: t, Scan: true, Seg: seg, Total: 2}, 10)
		pgWalk(p, fmt.Sprintf("Scan Segment %d/2 L1", seg), pgQ{Table: t, Scan: true, Seg: seg, Total: 2, Limit: new(1)}, 10)
		pgWalk(p, fmt.Sprintf("Scan Segment %d/2 L2", seg), pgQ{Table: t, Scan: true, Seg: seg, Total: 2, Limit: new(2)}, 10)
	}

	one := p.SimpleTable("one", true)
	pgPut(p, one, pgS("pk", "a", "sk", "1"))

	for _, lim := range []int{1, 2} {
		pgWalk(p, fmt.Sprintf("1-item table Scan L%d", lim), pgQ{Table: one, Scan: true, Limit: new(lim)}, 4)
	}

	pgWalk(p, "1-item table Query pk=a L1", pgQ{Table: one, Cond: "pk = :p", Vals: pgS(":p", "a"), Limit: new(1)}, 4)

	empty := p.SimpleTable("empty", true)
	pgWalk(p, "empty table Scan L1", pgQ{Table: empty, Scan: true, Limit: new(1)}, 4)
}

// ---- 5. GSI -------------------------------------------------------------------------------

func pageGSI(p *Probe) {
	type tbl struct {
		label string
		items [][3]string // pk, sk, g
	}

	g1 := [][3]string{{"c", "1", "g1"}, {"c", "x.y", "g1"}, {"b", "y", "g1"}, {"c", "y", "g1"}}
	tables := []tbl{
		{"A(g1 only)", g1},
		{"B(g0,g1,g2)", append(append([][3]string{{"f", "5", "g0"}}, g1...), [3]string{"d", "1", "g2"}, [3]string{"d", "y", "g2"})},
		{"C(g0,g1+a/z,g2)", append(append([][3]string{{"f", "5", "g0"}}, g1...),
			[3]string{"a", "z", "g1"}, [3]string{"d", "1", "g2"}, [3]string{"d", "y", "g2"})},
	}

	type shape struct {
		label, cond string
		vals        Raw
	}

	g := func(extra ...string) Raw { return pgS(append([]string{":g", "g1"}, extra...)...) }
	shapes := []shape{
		{"sk <= y", "g = :g AND sk <= :a", g(":a", "y")},
		{"sk < y", "g = :g AND sk < :a", g(":a", "y")},
		{"sk = y", "g = :g AND sk = :a", g(":a", "y")},
		{"sk BETWEEN 1 AND y", "g = :g AND sk BETWEEN :a AND :b", g(":a", "1", ":b", "y")},
		{"begins_with x", "g = :g AND begins_with(sk, :a)", g(":a", "x")},
		{"sk >= 1", "g = :g AND sk >= :a", g(":a", "1")},
		{"sk > 1", "g = :g AND sk > :a", g(":a", "1")},
		{"g only", "g = :g", g()},
	}

	var determinism []string

	for ti, tb := range tables {
		t := pgCreate(p, "t"+fmt.Sprint(ti), []string{"pk", "sk", "g"}, []Raw{pgGSI("by-g", "g", "sk")}, nil)

		for _, it := range tb.items {
			pgPut(p, t, pgS("pk", it[0], "sk", it[1], "g", it[2]))
		}

		pgWaitIndex(p, t, "by-g", len(tb.items))
		p.Note("table %s: index by-g order g1 = 1(c) x.y(c) y(b) y(c)%s", tb.label, map[bool]string{true: ", then a/z", false: ""}[ti == 2])

		for _, s := range shapes {
			for _, back := range []bool{false, true} {
				for _, lim := range []int{3, 2, 1} {
					pgWalk(p, fmt.Sprintf("%s [%s] L%d %s", tb.label, s.label, lim, pgDir(back)),
						pgQ{Table: t, Index: "by-g", Cond: s.cond, Vals: s.vals, Limit: new(lim), Back: back}, 8)
				}
			}
		}

		if ti != 1 {
			continue
		}

		// index Scan at its end
		for _, lim := range []int{len(tb.items), len(tb.items) - 1, 3, 2, 1} {
			pgWalk(p, fmt.Sprintf("%s Scan index by-g L%d", tb.label, lim), pgQ{Table: t, Index: "by-g", Scan: true, Limit: new(lim)}, 10)
		}

		// determinism: walk twice
		for run := 1; run <= 2; run++ {
			a := pgWalk(p, fmt.Sprintf("determinism run%d g=g1 L1 fwd", run), pgQ{Table: t, Index: "by-g", Cond: "g = :g", Vals: g(), Limit: new(1)}, 8)
			b := pgWalk(p, fmt.Sprintf("determinism run%d Scan by-g L2", run), pgQ{Table: t, Index: "by-g", Scan: true, Limit: new(2)}, 8)
			determinism = append(determinism, strings.Join(a, "|"), strings.Join(b, "|"))
		}

		same := determinism[0] == determinism[2] && determinism[1] == determinism[3]
		p.Note("determinism: pages identical across the two runs = %v", same)
	}
}

// ---- 5b. hash-only GSI and LSI ------------------------------------------------------------

func pageIndexOther(p *Probe) {
	t := pgCreate(p, "t", []string{"pk", "sk", "h", "l"}, []Raw{pgGSI("by-h", "h", "")}, []Raw{pgLSI("by-l", "l")})

	for _, it := range [][4]string{{"a", "1", "h1", "l1"}, {"a", "2", "h1", "l2"}, {"a", "3", "h1", "l3"}, {"b", "1", "h2", "l1"}} {
		pgPut(p, t, pgS("pk", it[0], "sk", it[1], "h", it[2], "l", it[3]))
	}

	pgWaitIndex(p, t, "by-h", 4)
	p.Note("data: a/1 h1 l1, a/2 h1 l2, a/3 h1 l3, b/1 h2 l1")

	for _, back := range []bool{false, true} {
		for _, lim := range []int{3, 2, 1} {
			d := pgDir(back)
			pgWalk(p, fmt.Sprintf("LSI by-l pk=a only L%d %s", lim, d),
				pgQ{Table: t, Index: "by-l", Cond: "pk = :p", Vals: pgS(":p", "a"), Limit: new(lim), Back: back}, 8)
			pgWalk(p, fmt.Sprintf("LSI by-l l<=l3 L%d %s", lim, d),
				pgQ{Table: t, Index: "by-l", Cond: "pk = :p AND l <= :x", Vals: pgS(":p", "a", ":x", "l3"), Limit: new(lim), Back: back}, 8)
			pgWalk(p, fmt.Sprintf("LSI by-l l<l3 L%d %s", lim, d),
				pgQ{Table: t, Index: "by-l", Cond: "pk = :p AND l < :x", Vals: pgS(":p", "a", ":x", "l3"), Limit: new(lim), Back: back}, 8)
			pgWalk(p, fmt.Sprintf("LSI by-l l BETWEEN l1 AND l3 L%d %s", lim, d),
				pgQ{Table: t, Index: "by-l", Cond: "pk = :p AND l BETWEEN :x AND :y", Vals: pgS(":p", "a", ":x", "l1", ":y", "l3"), Limit: new(lim), Back: back}, 8)
			pgWalk(p, fmt.Sprintf("LSI by-l l=l3 L%d %s", lim, d),
				pgQ{Table: t, Index: "by-l", Cond: "pk = :p AND l = :x", Vals: pgS(":p", "a", ":x", "l3"), Limit: new(lim), Back: back}, 8)
			pgWalk(p, fmt.Sprintf("LSI by-l begins_with(l,l) L%d %s", lim, d),
				pgQ{Table: t, Index: "by-l", Cond: "pk = :p AND begins_with(l, :x)", Vals: pgS(":p", "a", ":x", "l"), Limit: new(lim), Back: back}, 8)
			pgWalk(p, fmt.Sprintf("GSI by-h h=h1 L%d %s", lim, d),
				pgQ{Table: t, Index: "by-h", Cond: "h = :h", Vals: pgS(":h", "h1"), Limit: new(lim), Back: back}, 8)
		}
	}

	pgWalk(p, "GSI by-h h=h2 L1", pgQ{Table: t, Index: "by-h", Cond: "h = :h", Vals: pgS(":h", "h2"), Limit: new(1)}, 4)

	for _, lim := range []int{4, 3, 1} {
		pgWalk(p, fmt.Sprintf("Scan LSI by-l L%d", lim), pgQ{Table: t, Index: "by-l", Scan: true, Limit: new(lim)}, 8)
		pgWalk(p, fmt.Sprintf("Scan GSI by-h L%d", lim), pgQ{Table: t, Index: "by-h", Scan: true, Limit: new(lim)}, 8)
	}
}

// ---- 6. ExclusiveStartKey -----------------------------------------------------------------

func pageStartKey(p *Probe) {
	t := pgCreate(p, "t", []string{"pk", "sk", "g", "r"}, []Raw{pgGSI("by-g", "g", "r")}, nil)

	for _, it := range [][4]string{{"a", "1", "g1", "r1"}, {"a", "2", "g1", "r2"}, {"a", "3", "g1", "r3"}, {"b", "1", "g2", "r1"}} {
		pgPut(p, t, pgS("pk", it[0], "sk", it[1], "g", it[2], "r", it[3]))
	}

	pgWaitIndex(p, t, "by-g", 4)
	p.Note("data: a/1 g1 r1, a/2 g1 r2, a/3 g1 r3, b/1 g2 r1")

	between := pgQ{Table: t, Cond: "pk = :p AND sk BETWEEN :lo AND :hi", Vals: pgS(":p", "a", ":lo", "1", ":hi", "3"), Limit: new(2)}
	pkOnly := pgQ{Table: t, Cond: "pk = :p", Vals: pgS(":p", "a"), Limit: new(2)}

	starts := []struct {
		label string
		key   Raw
	}{
		{"existing a/2 (baseline)", pgS("pk", "a", "sk", "2")},
		{"missing a/15 inside the range", pgS("pk", "a", "sk", "15")},
		{"missing a/0 below the range", pgS("pk", "a", "sk", "0")},
		{"missing a/9 above the range", pgS("pk", "a", "sk", "9")},
		{"other partition b/1", pgS("pk", "b", "sk", "1")},
		{"other partition zz/1 (no such partition)", pgS("pk", "zz", "sk", "1")},
		{"extra non-key attribute x", pgS("pk", "a", "sk", "2", "x", "1")},
		{"empty map", Raw(`{}`)},
		{"missing sk", pgS("pk", "a")},
		{"missing pk", pgS("sk", "2")},
		{"pk of type N", Obj("pk", N("1"), "sk", S("2"))},
		{"sk of type N", Obj("pk", S("a"), "sk", N("2"))},
	}

	for _, s := range starts {
		q := between
		q.Start = s.key
		pgOne(p, "Query BETWEEN 1 AND 3 L2, start key "+s.label, q)

		q = pkOnly
		q.Start = s.key
		pgOne(p, "Query pk=a L2, start key "+s.label, q)
	}

	gsiQ := pgQ{Table: t, Index: "by-g", Cond: "g = :g", Vals: pgS(":g", "g1"), Limit: new(1)}
	gsiStarts := []struct {
		label string
		key   Raw
	}{
		{"all keys, matching a/1 (baseline)", pgS("g", "g1", "r", "r1", "pk", "a", "sk", "1")},
		{"index keys only", pgS("g", "g1", "r", "r1")},
		{"table keys only", pgS("pk", "a", "sk", "1")},
		{"index range key does not match the item (r9)", pgS("g", "g1", "r", "r9", "pk", "a", "sk", "1")},
		{"index hash key does not match the item (g2)", pgS("g", "g2", "r", "r1", "pk", "a", "sk", "1")},
		{"table key of an item that does not exist (a/9)", pgS("g", "g1", "r", "r1", "pk", "a", "sk", "9")},
		{"table key of another item (a/3) with a/1's index keys", pgS("g", "g1", "r", "r1", "pk", "a", "sk", "3")},
		{"extra attribute x", pgS("g", "g1", "r", "r1", "pk", "a", "sk", "1", "x", "1")},
		{"missing r", pgS("g", "g1", "pk", "a", "sk", "1")},
		{"missing g", pgS("r", "r1", "pk", "a", "sk", "1")},
		{"missing sk", pgS("g", "g1", "r", "r1", "pk", "a")},
		{"other index partition g2/r1/b/1", pgS("g", "g2", "r", "r1", "pk", "b", "sk", "1")},
		{"empty map", Raw(`{}`)},
	}

	for _, s := range gsiStarts {
		for _, back := range []bool{false, true} {
			q := gsiQ
			q.Start = s.key
			q.Back = back
			pgOne(p, fmt.Sprintf("GSI Query g=g1 L1 %s, start key %s", pgDir(back), s.label), q)
		}

		pgOne(p, "GSI Scan L1, start key "+s.label, pgQ{Table: t, Index: "by-g", Scan: true, Limit: new(1), Start: s.key})
	}

	// Scan on the table
	for _, s := range []struct {
		label string
		key   Raw
	}{
		{"existing a/2", pgS("pk", "a", "sk", "2")},
		{"missing a/15", pgS("pk", "a", "sk", "15")},
		{"missing zz/9", pgS("pk", "zz", "sk", "9")},
		{"empty map", Raw(`{}`)},
		{"missing sk", pgS("pk", "a")},
		{"extra attribute", pgS("pk", "a", "sk", "2", "x", "1")},
	} {
		pgOne(p, "Scan L2, start key "+s.label, pgQ{Table: t, Scan: true, Limit: new(2), Start: s.key})
	}

	// Segments: a start key from the other segment
	segItems := make([][]any, 2)

	for seg := range 2 {
		r := pgOne(p, fmt.Sprintf("Scan Segment %d/2 no Limit (which items it holds)", seg), pgQ{Table: t, Scan: true, Seg: seg, Total: 2})
		segItems[seg], _ = r.JSON["Items"].([]any)
	}

	for seg := range 2 {
		other := segItems[1-seg]
		if len(other) == 0 {
			p.Note("Segment %d/2: the other segment is empty, no cross-segment start key", seg)

			continue
		}

		m, _ := other[0].(map[string]any)
		key := Obj("pk", jsonValue(m["pk"]), "sk", jsonValue(m["sk"]))
		pgOne(p, fmt.Sprintf("Scan Segment %d/2 L1, start key %s/%s from segment %d", seg, pgAttr(m["pk"]), pgAttr(m["sk"]), 1-seg),
			pgQ{Table: t, Scan: true, Seg: seg, Total: 2, Limit: new(1), Start: key})
	}

	// Deleted item
	p.MustCall("DeleteItem", Obj("TableName", t, "Key", pgS("pk", "a", "sk", "2")))
	pgWaitIndex(p, t, "by-g", 3)
	p.Note("deleted a/2")

	del := pgS("pk", "a", "sk", "2")
	delIdx := pgS("g", "g1", "r", "r2", "pk", "a", "sk", "2")

	for _, back := range []bool{false, true} {
		q := between
		q.Start = del
		q.Back = back
		pgOne(p, "Query BETWEEN 1 AND 3 L2 "+pgDir(back)+", start key deleted a/2", q)

		q = gsiQ
		q.Start = delIdx
		q.Back = back
		pgOne(p, "GSI Query g=g1 L1 "+pgDir(back)+", start key deleted a/2 (all keys)", q)
	}

	pgOne(p, "Scan L2, start key deleted a/2", pgQ{Table: t, Scan: true, Limit: new(2), Start: del})
	pgOne(p, "GSI Scan L1, start key deleted a/2 (all keys)", pgQ{Table: t, Index: "by-g", Scan: true, Limit: new(1), Start: delIdx})
}

// ---- 7. Limit values ----------------------------------------------------------------------

func pageLimitValues(p *Probe) {
	t := p.SimpleTable("t", true)

	for _, sk := range []string{"1", "2", "3"} {
		pgPut(p, t, pgS("pk", "a", "sk", sk))
	}

	p.Note("data: a/1 a/2 a/3")

	for _, lim := range []int{0, -1, -100, 1, 1000, 1001, 100000, 2147483647} {
		pgOne(p, fmt.Sprintf("Query pk=a Limit %d", lim), pgQ{Table: t, Cond: "pk = :p", Vals: pgS(":p", "a"), Limit: new(lim)})
		pgOne(p, fmt.Sprintf("Scan Limit %d", lim), pgQ{Table: t, Scan: true, Limit: new(lim)})
	}

	for _, body := range []string{
		`{"TableName":%q,"KeyConditionExpression":"pk = :p","ExpressionAttributeValues":{":p":{"S":"a"}},"Limit":1.5}`,
		`{"TableName":%q,"KeyConditionExpression":"pk = :p","ExpressionAttributeValues":{":p":{"S":"a"}},"Limit":"2"}`,
		`{"TableName":%q,"KeyConditionExpression":"pk = :p","ExpressionAttributeValues":{":p":{"S":"a"}},"Limit":null}`,
		`{"TableName":%q,"KeyConditionExpression":"pk = :p","ExpressionAttributeValues":{":p":{"S":"a"}},"Limit":4294967296}`,
	} {
		r := p.Call("Query", fmt.Sprintf(body, t))
		_, limit, _ := strings.Cut(body, `"Limit":`)
		p.Note("Query raw Limit %s -> %s", strings.TrimSuffix(limit, "}"), pgRes(r))
	}
}

// ---- 9. repeatability ---------------------------------------------------------------------

func init() {
	register(Case{Name: "PageLEKRepeat", Issue: "#224 is LastEvaluatedKey at the range end stable across repeats", Run: pageLEKRepeat})
}

// pgSig walks the pages (every call recorded) and returns them as one string.
func pgSig(p *Probe, q pgQ) string {
	var parts []string

	for range 8 {
		r := pgCall(p, q)
		parts = append(parts, pgRes(r))

		lek, ok := r.JSON["LastEvaluatedKey"]
		if !r.OK() || !ok {
			break
		}

		q.Start = jsonValue(lek)
	}

	return strings.Join(parts, " || ")
}

func pgRepeat(p *Probe, label string, q pgQ, n int) {
	tally := map[string]int{}

	for range n {
		tally[pgSig(p, q)]++
	}

	keys := make([]string, 0, len(tally))
	for k := range tally {
		keys = append(keys, k)
	}

	sort.Strings(keys)

	for _, k := range keys {
		p.Note("%s: %dx of %d: %s", label, tally[k], n, k)
	}
}

func pageLEKRepeat(p *Probe) {
	t := pgCreate(p, "t", []string{"pk", "sk", "g"}, []Raw{pgGSI("by-g", "g", "sk")}, nil)

	for _, sk := range []string{"1", "2", "3", "4", "5", "6"} {
		pgPut(p, t, pgS("pk", "a", "sk", sk, "g", "g0"))
	}

	for _, it := range [][2]string{{"c", "1"}, {"c", "x.y"}, {"b", "y"}, {"c", "y"}} {
		pgPut(p, t, pgS("pk", it[0], "sk", it[1], "g", "g1"))
	}

	pgWaitIndex(p, t, "by-g", 10)
	time.Sleep(5 * time.Second)

	const n = 40

	shapes := []struct {
		label, cond string
		vals        Raw
		limit       int
		back        bool
		index       string
	}{
		{"a pk L6", "pk = :p", pgS(":p", "a"), 6, false, ""},
		{"a pk L3", "pk = :p", pgS(":p", "a"), 3, false, ""},
		{"a sk>4 L2", "pk = :p AND sk > :x", pgS(":p", "a", ":x", "4"), 2, false, ""},
		{"a sk>=1 L6", "pk = :p AND sk >= :x", pgS(":p", "a", ":x", "1"), 6, false, ""},
		{"a sk>=5 L1", "pk = :p AND sk >= :x", pgS(":p", "a", ":x", "5"), 1, false, ""},
		{"a sk BETWEEN 2 AND 6 L5", "pk = :p AND sk BETWEEN :x AND :y", pgS(":p", "a", ":x", "2", ":y", "6"), 5, false, ""},
		{"a sk<=2 L2", "pk = :p AND sk <= :x", pgS(":p", "a", ":x", "2"), 2, false, ""},
		{"a sk<4 L3", "pk = :p AND sk < :x", pgS(":p", "a", ":x", "4"), 3, false, ""},
		{"a sk=3 L1", "pk = :p AND sk = :x", pgS(":p", "a", ":x", "3"), 1, false, ""},
		{"a pk L3 bwd", "pk = :p", pgS(":p", "a"), 3, true, ""},
		{"a sk<4 L3 bwd", "pk = :p AND sk < :x", pgS(":p", "a", ":x", "4"), 3, true, ""},
		{"a sk<=2 L2 bwd", "pk = :p AND sk <= :x", pgS(":p", "a", ":x", "2"), 2, true, ""},
		{"a sk>=5 L2 bwd", "pk = :p AND sk >= :x", pgS(":p", "a", ":x", "5"), 2, true, ""},
		{"a sk>4 L2 bwd", "pk = :p AND sk > :x", pgS(":p", "a", ":x", "4"), 2, true, ""},
		{"a BETWEEN 1 AND 6 L6 fwd", "pk = :p AND sk BETWEEN :x AND :y", pgS(":p", "a", ":x", "1", ":y", "6"), 6, false, ""},
		{"a BETWEEN 1 AND 6 L6 bwd", "pk = :p AND sk BETWEEN :x AND :y", pgS(":p", "a", ":x", "1", ":y", "6"), 6, true, ""},
		{"a sk<7 L6 fwd", "pk = :p AND sk < :x", pgS(":p", "a", ":x", "7"), 6, false, ""},
		{"a sk<=9 L6 fwd", "pk = :p AND sk <= :x", pgS(":p", "a", ":x", "9"), 6, false, ""},
		{"a sk>=0 L6 bwd", "pk = :p AND sk >= :x", pgS(":p", "a", ":x", "0"), 6, true, ""},
		{"a BETWEEN 0 AND 9 L6 fwd", "pk = :p AND sk BETWEEN :x AND :y", pgS(":p", "a", ":x", "0", ":y", "9"), 6, false, ""},
		{"a sk<=6 L6 fwd", "pk = :p AND sk <= :x", pgS(":p", "a", ":x", "6"), 6, false, ""},
		{"GSI g1 sk<=y L2", "g = :g AND sk <= :x", pgS(":g", "g1", ":x", "y"), 2, false, "by-g"},
		{"GSI g1 sk=y L2", "g = :g AND sk = :x", pgS(":g", "g1", ":x", "y"), 2, false, "by-g"},
		{"GSI g1 BETWEEN 1 AND y L2", "g = :g AND sk BETWEEN :x AND :y", pgS(":g", "g1", ":x", "1", ":y", "y"), 2, false, "by-g"},
		{"GSI g1 only L2", "g = :g", pgS(":g", "g1"), 2, false, "by-g"},
		{"GSI g1 only L4", "g = :g", pgS(":g", "g1"), 4, false, "by-g"},
	}

	for _, s := range shapes {
		pgRepeat(p, s.label+" eventual", pgQ{Table: t, Index: s.index, Cond: s.cond, Vals: s.vals, Limit: new(s.limit), Back: s.back}, n)
		pgRepeat(p, s.label+" consistent", pgQ{Table: t, Index: s.index, Cond: s.cond, Vals: s.vals, Limit: new(s.limit), Back: s.back, Cons: s.index == ""}, n)
	}
}

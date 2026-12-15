package main

import (
	"encoding/base64"
	"fmt"
	"strings"
	"time"
)

// Round 2 cases for #224 on pagination (group "page"). Round 1 saw LastEvaluatedKey (LEK)
// vary at the end of a Query without recording its repeats. Every walk here goes through
// r2pRepeat (n walks, every call recorded, the tally noted), or p.Repeat.
//
// Competing rules the table probes separate (each shape is run 20 eventual + 20 consistent):
//
//	R-peek  : LEK only if another item exists in the key range (what a peek would say).
//	R-always: LEK whenever Limit items were returned (the page is "full").
//	R-end   : LEK unless the range end was SEEN: last key == inclusive bound, or the next
//	          item of the partition lies past the bound. Running off the end of the
//	          partition does not count as seeing the end. (round 1: consistent reads.)
//	R-mix   : like R-end for the leader, and R-peek for other replicas (round 1: eventual
//	          reads give R-end in some runs and R-peek in the others).
//
// Predictions on a page that ends at the last item of the partition with the bound not
// reached: R-peek none, R-always LEK, R-end LEK, R-mix LEK in some runs. On a page ending on
// an inclusive bound: R-peek none, R-always LEK, R-end none, R-mix none. On a page ending
// before an item that lies outside the range: R-peek none, R-always LEK, R-end none.
// "Neighbouring partitions" separates R-end from a rule that looks at the next partition.

func init() {
	register(
		Case{Name: "R2PageTableSAlone", Issue: "#224 LEK rule, S sort key, partition alone", Run: func(p *Probe) { r2pTableCase(p, r2pSortS, false, true) }},
		Case{Name: "R2PageTableSNeigh", Issue: "#224 LEK rule, S sort key, neighbouring partitions", Run: func(p *Probe) { r2pTableCase(p, r2pSortS, true, true) }},
		Case{Name: "R2PageTableN", Issue: "#224 LEK rule, N sort key", Run: func(p *Probe) { r2pTableCase(p, r2pSortN, true, false) }},
		Case{Name: "R2PageTableB", Issue: "#224 LEK rule, B sort key", Run: func(p *Probe) { r2pTableCase(p, r2pSortB, true, true) }},
		Case{Name: "R2PageIndexGSI", Issue: "#224 LEK rule on a GSI", Run: func(p *Probe) { r2pIndexCase(p, false) }},
		Case{Name: "R2PageIndexLSI", Issue: "#224 LEK rule on an LSI", Run: func(p *Probe) { r2pIndexCase(p, true) }},
		Case{Name: "R2PageHandout", Issue: "#224 a LEK handed out at the partition end or at a bound, used as start key", Run: r2pHandout},
		Case{Name: "R2PageSizeCut", Issue: "#224 pages cut by 1 MB, repeats", Run: r2pSizeCut},
		Case{Name: "R2PageStartKeyTexts", Issue: "#224 ExclusiveStartKey error texts, repeats", Run: r2pStartKeyTexts},
		Case{Name: "R2PageScan", Issue: "#224 Scan Limit == count, 1-item table, segments, repeats", Run: r2pScan},
	)
}

// ---- helpers ------------------------------------------------------------------------------

// r2pSK says how a sort key of one type is built from a logical text ("1".."9", "x1").
type r2pSK struct {
	name string
	val  func(logical string) Raw
}

var (
	r2pSortS = r2pSK{"S", S}
	r2pSortN = r2pSK{"N", N}
	r2pSortB = r2pSK{"B", func(s string) Raw {
		if len(s) == 1 && s[0] >= '0' && s[0] <= '9' {
			return B([]byte{s[0] - '0'})
		}

		return B([]byte(s))
	}}
)

// r2pVal prints one attribute value: the S or N text, or a B value as hex.
func r2pVal(v any) string {
	m, _ := v.(map[string]any)

	if b, ok := m["B"].(string); ok {
		raw, err := base64.StdEncoding.DecodeString(b)
		if err != nil {
			return "B?" + b
		}

		if len(raw) == 1 && raw[0] < 10 {
			return fmt.Sprintf("x%02x", raw[0])
		}

		return string(raw)
	}

	for _, x := range m {
		return fmt.Sprint(x)
	}

	return "?"
}

func r2pKeyOf(m map[string]any) string {
	pk, sk := r2pVal(m["pk"]), r2pVal(m["sk"])
	if pk == "a" {
		return sk
	}

	return pk + "/" + sk
}

// r2pPage prints one page: its item keys (or n=Count for Select COUNT) and ">" the LEK.
func r2pPage(r Resp) string {
	if !r.OK() {
		return r.Short()
	}

	var sb strings.Builder

	if items, ok := r.JSON["Items"].([]any); ok {
		parts := make([]string, 0, len(items))

		for _, it := range items {
			m, _ := it.(map[string]any)
			parts = append(parts, r2pKeyOf(m))
		}

		sb.WriteString("[" + strings.Join(parts, " ") + "]")
	} else {
		fmt.Fprintf(&sb, "n=%v", r.JSON["Count"])
	}

	if m, ok := r.JSON["LastEvaluatedKey"].(map[string]any); ok {
		sb.WriteString(">" + r2pKeyOf(m))
	} else {
		sb.WriteString(">-")
	}

	return sb.String()
}

// r2pWalk follows LEK (at most maxPages pages, every call recorded) and returns the pages as
// one string, and whether the walk ended on an empty page that a LEK led to.
func r2pWalk(p *Probe, q pgQ, maxPages int) (string, bool) {
	var pages []string

	var lastCount float64

	for range maxPages {
		r := pgCall(p, q)
		pages = append(pages, r2pPage(r))

		if !r.OK() {
			return strings.Join(pages, " | "), false
		}

		lastCount, _ = r.JSON["Count"].(float64)

		lek, ok := r.JSON["LastEvaluatedKey"]
		if !ok {
			return strings.Join(pages, " | "), len(pages) > 1 && lastCount == 0
		}

		q.Start = jsonValue(lek)
	}

	pages = append(pages, "(stopped, LEK still returned)")

	return strings.Join(pages, " | "), false
}

func r2pMode(cons bool) string {
	if cons {
		return "consistent"
	}

	return "eventual"
}

// r2pRepeat walks q n times and notes how many walks gave each page sequence, how many ended
// on an empty page after a LEK, and in which runs (1 = empty page after a LEK).
func r2pRepeat(p *Probe, label string, q pgQ, n int) map[string]int {
	tally := map[string]int{}
	order := []string{}
	bits := make([]byte, 0, n)
	empties := 0

	for range n {
		sig, empty := r2pWalk(p, q, 6)
		if tally[sig] == 0 {
			order = append(order, sig)
		}

		tally[sig]++

		if empty {
			empties++

			bits = append(bits, '1')
		} else {
			bits = append(bits, '0')
		}
	}

	for _, k := range order {
		p.Note("%s: %dx of %d: %s", label, tally[k], n, k)
	}

	p.Note("%s: walks ending on an empty page after a LEK: %d of %d, by run: %s", label, empties, n, bits)

	return tally
}

// r2pTable creates a pay-per-request table pk (S) / sk (sk type), with GSI by-g (g, r) and/or
// LSI by-l (pk, l), all attributes S.
func r2pTable(p *Probe, suffix string, sk r2pSK, gsi, lsi bool) string {
	name := p.TableName(suffix)
	attrs := []any{
		Obj("AttributeName", "pk", "AttributeType", "S"),
		Obj("AttributeName", "sk", "AttributeType", sk.name),
	}
	kv := []any{
		"TableName", name, "BillingMode", "PAY_PER_REQUEST",
		"KeySchema", Arr(Obj("AttributeName", "pk", "KeyType", "HASH"), Obj("AttributeName", "sk", "KeyType", "RANGE")),
	}

	var idx []string

	if gsi {
		attrs = append(attrs, Obj("AttributeName", "g", "AttributeType", "S"), Obj("AttributeName", "r", "AttributeType", "S"))
		kv = append(kv, "GlobalSecondaryIndexes", Arr(pgGSI("by-g", "g", "r")))
		idx = append(idx, "by-g")
	}

	if lsi {
		attrs = append(attrs, Obj("AttributeName", "l", "AttributeType", "S"))
		kv = append(kv, "LocalSecondaryIndexes", Arr(pgLSI("by-l", "l")))
		idx = append(idx, "by-l")
	}

	kv = append(kv, "AttributeDefinitions", Arr(attrs...))
	p.CreateTable(name, Obj(kv...), idx...)

	return name
}

type r2pPart struct {
	pk  string
	sks []string
}

// r2pLoad writes the items (checked) of a table keyed pk/sk.
func r2pLoad(p *Probe, t string, sk r2pSK, parts []r2pPart) int {
	n := 0

	for _, pt := range parts {
		for _, s := range pt.sks {
			pgPut(p, t, Obj("pk", S(pt.pk), "sk", sk.val(s)))

			n++
		}
	}

	return n
}

// r2pSettle waits until a Scan of table or index shows n items, a few seconds more so the
// replicas catch up, and then insists on n from a final Scan.
func r2pSettle(p *Probe, t, index string, n int) {
	pgWaitIndex(p, t, index, n)
	time.Sleep(5 * time.Second)

	r := pgCall(p, pgQ{Table: t, Index: index, Scan: true})
	if c, _ := r.JSON["Count"].(float64); !r.OK() || int(c) != n {
		p.Fatalf("table %s index %q: want %d items, Scan says %s", t, index, n, pgRes(r))
	}
}

func r2pNums(from, to int) []string {
	var out []string

	for i := from; i <= to; i++ {
		out = append(out, fmt.Sprint(i))
	}

	return out
}

// r2pShape is one Query shape; {H} and {R} stand for the hash and range attribute names.
type r2pShape struct {
	label, part, cond string
	vals              []string // :name, logical value pairs
	limit             int
	back              bool
}

type r2pIdx struct{ index, hash, rng string }

func r2pNumShapes(part string) []r2pShape {
	const (
		all = "{H} = :p"
		le  = "{H} = :p AND {R} <= :x"
		ge  = "{H} = :p AND {R} >= :x"
		lt  = "{H} = :p AND {R} < :x"
		gt  = "{H} = :p AND {R} > :x"
		eq  = "{H} = :p AND {R} = :x"
		bt  = "{H} = :p AND {R} BETWEEN :x AND :y"
	)

	sh := func(label, cond string, limit int, back bool, vals ...string) r2pShape {
		return r2pShape{label: label, part: part, cond: cond, vals: vals, limit: limit, back: back}
	}

	return []r2pShape{
		// the page ends at the last item of the partition, no bound
		sh("pk-only L6 fwd", all, 6, false),
		sh("pk-only L6 bwd", all, 6, true),
		// 2 pages: the second ends at the partition end
		sh("pk-only L3 fwd", all, 3, false),
		sh("pk-only L3 bwd", all, 3, true),
		// inclusive bound equal to the last item, which is also the partition end
		sh("<=6 L6 fwd", le, 6, false, ":x", "6"),
		sh(">=1 L6 bwd", ge, 6, true, ":x", "1"),
		// range bound is the first item, going the other way: partition end, bound not reached
		sh("<=6 L6 bwd", le, 6, true, ":x", "6"),
		sh(">=1 L6 fwd", ge, 6, false, ":x", "1"),
		// inclusive bound with a next item outside the range
		sh("<=2 L2 fwd", le, 2, false, ":x", "2"),
		sh(">=5 L2 bwd", ge, 2, true, ":x", "5"),
		// the other way: ends at the partition end
		sh("<=2 L2 bwd", le, 2, true, ":x", "2"),
		sh(">=5 L2 fwd", ge, 2, false, ":x", "5"),
		sh("BETWEEN 2 AND 6 L5 fwd", bt, 5, false, ":x", "2", ":y", "6"),
		sh("BETWEEN 2 AND 6 L5 bwd", bt, 5, true, ":x", "2", ":y", "6"),
		sh("BETWEEN 1 AND 6 L6 fwd", bt, 6, false, ":x", "1", ":y", "6"),
		sh("BETWEEN 1 AND 6 L6 bwd", bt, 6, true, ":x", "1", ":y", "6"),
		sh("BETWEEN 2 AND 3 L2 fwd", bt, 2, false, ":x", "2", ":y", "3"),
		sh("BETWEEN 2 AND 3 L2 bwd", bt, 2, true, ":x", "2", ":y", "3"),
		sh("=3 L1 fwd", eq, 1, false, ":x", "3"),
		sh("=3 L1 bwd", eq, 1, true, ":x", "3"),
		// exclusive bound, no item past it
		sh("<7 L6 fwd", lt, 6, false, ":x", "7"),
		sh(">0 L6 bwd", gt, 6, true, ":x", "0"),
		sh("<7 L6 bwd", lt, 6, true, ":x", "7"),
		sh(">0 L6 fwd", gt, 6, false, ":x", "0"),
		// next item exists outside the range
		sh("<4 L3 fwd", lt, 3, false, ":x", "4"),
		sh("<4 L3 bwd", lt, 3, true, ":x", "4"),
		sh(">4 L2 fwd", gt, 2, false, ":x", "4"),
		sh(">4 L2 bwd", gt, 2, true, ":x", "4"),
		// bound not reached
		sh("<=9 L6 fwd", le, 6, false, ":x", "9"),
		sh(">=0 L6 bwd", ge, 6, true, ":x", "0"),
		sh("<=9 L6 bwd", le, 6, true, ":x", "9"),
		sh(">=0 L6 fwd", ge, 6, false, ":x", "0"),
	}
}

// r2pPrefixShapes is for a partition whose items are x1, x2, y1.
func r2pPrefixShapes(part string) []r2pShape {
	const bw = "{H} = :p AND begins_with({R}, :x)"

	sh := func(label string, limit int, back bool, v string) r2pShape {
		return r2pShape{label: label, part: part, cond: bw, vals: []string{":x", v}, limit: limit, back: back}
	}

	return []r2pShape{
		sh("begins_with x L2 fwd (next item y1 is outside the prefix)", 2, false, "x"),
		sh("begins_with x L2 bwd (page ends at x1, the partition start)", 2, true, "x"),
		sh("begins_with y L1 fwd (y1 is the partition end)", 1, false, "y"),
		sh("begins_with y L1 bwd (next item x2 is outside the prefix)", 1, true, "y"),
		sh("begins_with x L1 fwd (walk: x1, then x2 with y1 outside)", 1, false, "x"),
	}
}

func r2pRunShapes(p *Probe, t string, idx r2pIdx, sk r2pSK, shapes []r2pShape, modes []bool, n int) {
	rep := strings.NewReplacer("{H}", idx.hash, "{R}", idx.rng)

	for _, s := range shapes {
		kv := []any{":p", S(s.part)}
		for i := 0; i+1 < len(s.vals); i += 2 {
			kv = append(kv, s.vals[i], sk.val(s.vals[i+1]))
		}

		q := pgQ{Table: t, Index: idx.index, Cond: rep.Replace(s.cond), Vals: Obj(kv...), Limit: new(s.limit), Back: s.back}

		for _, cons := range modes {
			q.Cons = cons
			r2pRepeat(p, fmt.Sprintf("%s %s", s.label, r2pMode(cons)), q, n)
		}
	}
}

// ---- 1. table Query -----------------------------------------------------------------------

func r2pTableCase(p *Probe, sk r2pSK, neighbors, prefix bool) {
	idx := r2pIdx{hash: "pk", rng: "sk"}
	both := []bool{false, true}

	parts := []r2pPart{{"a", r2pNums(1, 6)}}
	if neighbors {
		parts = append(parts, r2pPart{"b", []string{"1", "2"}}, r2pPart{"c", []string{"1", "2"}})
	}

	t := r2pTable(p, "t", sk, false, false)
	n := r2pLoad(p, t, sk, parts)
	r2pSettle(p, t, "", n)
	p.Note("sort key type %s; neighbours=%v; data: a/1..6%s", sk.name, neighbors, map[bool]string{true: ", b/1 b/2, c/1 c/2", false: " only"}[neighbors])
	r2pRunShapes(p, t, idx, sk, r2pNumShapes("a"), both, 20)

	if !prefix {
		return
	}

	pparts := []r2pPart{{"m", []string{"x1", "x2", "y1"}}}
	if neighbors {
		pparts = append(pparts, r2pPart{"b", []string{"1", "2"}}, r2pPart{"c", []string{"1", "2"}})
	}

	t2 := r2pTable(p, "bw", sk, false, false)
	n = r2pLoad(p, t2, sk, pparts)
	r2pSettle(p, t2, "", n)
	p.Note("begins_with table: sort key type %s; neighbours=%v; data: m/x1 m/x2 m/y1%s", sk.name, neighbors,
		map[bool]string{true: ", b/1 b/2, c/1 c/2", false: " only"}[neighbors])
	r2pRunShapes(p, t2, idx, sk, r2pPrefixShapes("m"), both, 20)
}

// ---- 2. indexes ---------------------------------------------------------------------------

// r2pLoadIdx writes a/1..6 with g=g1, r=l=1..6, and neighbours b/1 b/2 with g=g2.
func r2pLoadIdx(p *Probe, t string) int {
	n := 0

	for _, i := range r2pNums(1, 6) {
		pgPut(p, t, pgS("pk", "a", "sk", i, "g", "g1", "r", i, "l", i))

		n++
	}

	for _, i := range []string{"1", "2"} {
		pgPut(p, t, pgS("pk", "b", "sk", i, "g", "g2", "r", i, "l", i))

		n++
	}

	return n
}

func r2pIndexCase(p *Probe, lsi bool) {
	t := r2pTable(p, "t", r2pSortS, !lsi, lsi)
	n := r2pLoadIdx(p, t)

	if lsi {
		r2pSettle(p, t, "by-l", n)
		p.Note("LSI by-l (pk, l): a/1..6 with l=1..6, b/1 b/2")
		r2pRunShapes(p, t, r2pIdx{index: "by-l", hash: "pk", rng: "l"}, r2pSortS, r2pNumShapes("a"), []bool{false, true}, 20)

		return
	}

	r2pSettle(p, t, "by-g", n)
	p.Note("GSI by-g (g, r): g1 holds a/1..6 with r=1..6 (no ties), g2 holds b/1 b/2")
	r2pRunShapes(p, t, r2pIdx{index: "by-g", hash: "g", rng: "r"}, r2pSortS, r2pNumShapes("g1"), []bool{false}, 20)
}

// ---- 3. a key the service hands out -------------------------------------------------------

// r2pHandoutRun sends q up to maxAttempts times (until want LEKs came back), and sends every LEK
// back as ExclusiveStartKey, noting what that second request answers.
func r2pHandoutRun(p *Probe, label string, q pgQ, want, maxAttempts int) {
	tally := map[string]int{}
	got, attempts := 0, 0
	first := map[string]int{}

	for got < want && attempts < maxAttempts {
		attempts++

		r := pgCall(p, q)
		if !r.OK() {
			p.Fatalf("%s: %s", label, r.Short())
		}

		lek, ok := r.JSON["LastEvaluatedKey"]
		if !ok {
			first["no LEK"]++

			continue
		}

		got++
		first["LEK "+r2pPage(r)]++

		q2 := q
		q2.Start = jsonValue(lek)
		tally[r2pPage(pgCall(p, q2))]++
	}

	for k, v := range first {
		p.Note("%s: first page %dx of %d: %s", label, v, attempts, k)
	}

	for k, v := range tally {
		p.Note("%s: page after the handed-out key %dx of %d: %s", label, v, got, k)
	}

	if got == 0 {
		p.Note("%s: no LEK in %d attempts", label, attempts)
	}
}

func r2pHandout(p *Probe) {
	t := r2pTable(p, "t", r2pSortS, true, false)
	n := r2pLoadIdx(p, t)
	r2pSettle(p, t, "by-g", n)
	p.Note("data: a/1..6 (g=g1, r=1..6), b/1 b/2 (g=g2); table pk/sk, GSI by-g (g, r)")

	tbl := func(cond string, vals Raw, limit int, back bool, start Raw) pgQ {
		return pgQ{Table: t, Cond: cond, Vals: vals, Limit: new(limit), Back: back, Start: start}
	}

	a := pgS(":p", "a")

	// Part A: LEK on a page that ends at the partition end, then used as ExclusiveStartKey.
	srcs := []struct {
		label string
		q     pgQ
		cons  bool
	}{
		{"table pk-only L6 fwd", tbl("pk = :p", a, 6, false, ""), true},
		{"table pk-only L6 bwd", tbl("pk = :p", a, 6, true, ""), true},
		{"table sk<=9 L6 fwd", tbl("pk = :p AND sk <= :x", pgS(":p", "a", ":x", "9"), 6, false, ""), true},
		{"table sk<7 L6 fwd", tbl("pk = :p AND sk < :x", pgS(":p", "a", ":x", "7"), 6, false, ""), true},
		{"table sk>=0 L6 bwd", tbl("pk = :p AND sk >= :x", pgS(":p", "a", ":x", "0"), 6, true, ""), true},
		{"table BETWEEN 0 AND 9 L6 fwd", tbl("pk = :p AND sk BETWEEN :x AND :y", pgS(":p", "a", ":x", "0", ":y", "9"), 6, false, ""), true},
		{"table pk-only L3 fwd starting after a/3 (page 2 ends at the partition end)", tbl("pk = :p", a, 3, false, pgS("pk", "a", "sk", "3")), true},
		{"table pk-only L3 bwd starting after a/4 (page ends at the partition start)", tbl("pk = :p", a, 3, true, pgS("pk", "a", "sk", "4")), true},
		{"GSI g1 pk-only L6 fwd", pgQ{Table: t, Index: "by-g", Cond: "g = :g", Vals: pgS(":g", "g1"), Limit: new(6)}, false},
		{"GSI g1 pk-only L6 bwd", pgQ{Table: t, Index: "by-g", Cond: "g = :g", Vals: pgS(":g", "g1"), Limit: new(6), Back: true}, false},
	}

	for _, s := range srcs {
		q := s.q
		r2pHandoutRun(p, s.label+" eventual", q, 10, 150)

		if s.cons {
			q.Cons = true
			r2pHandoutRun(p, s.label+" consistent", q, 10, 10)
		}
	}

	// Part B: does a page ending exactly on an inclusive bound ever carry a LEK?
	hunts := []struct {
		label string
		q     pgQ
	}{
		{"sk<=6 L6 fwd", tbl("pk = :p AND sk <= :x", pgS(":p", "a", ":x", "6"), 6, false, "")},
		{"sk>=1 L6 bwd", tbl("pk = :p AND sk >= :x", pgS(":p", "a", ":x", "1"), 6, true, "")},
		{"BETWEEN 1 AND 6 L6 fwd", tbl("pk = :p AND sk BETWEEN :x AND :y", pgS(":p", "a", ":x", "1", ":y", "6"), 6, false, "")},
		{"BETWEEN 1 AND 6 L6 bwd", tbl("pk = :p AND sk BETWEEN :x AND :y", pgS(":p", "a", ":x", "1", ":y", "6"), 6, true, "")},
		{"BETWEEN 2 AND 6 L5 fwd", tbl("pk = :p AND sk BETWEEN :x AND :y", pgS(":p", "a", ":x", "2", ":y", "6"), 5, false, "")},
		{"BETWEEN 2 AND 6 L5 bwd (ends on the lower bound, a/1 outside)", tbl("pk = :p AND sk BETWEEN :x AND :y", pgS(":p", "a", ":x", "2", ":y", "6"), 5, true, "")},
		{"sk=3 L1", tbl("pk = :p AND sk = :x", pgS(":p", "a", ":x", "3"), 1, false, "")},
		{"sk<=2 L2 fwd (a/3 outside)", tbl("pk = :p AND sk <= :x", pgS(":p", "a", ":x", "2"), 2, false, "")},
		{"sk>=5 L2 bwd (a/4 outside)", tbl("pk = :p AND sk >= :x", pgS(":p", "a", ":x", "5"), 2, true, "")},
		{"GSI g1 r<=6 L6 fwd", pgQ{Table: t, Index: "by-g", Cond: "g = :g AND r <= :x", Vals: pgS(":g", "g1", ":x", "6"), Limit: new(6)}},
		{"GSI g1 r BETWEEN 2 AND 6 L5 fwd", pgQ{Table: t, Index: "by-g", Cond: "g = :g AND r BETWEEN :x AND :y", Vals: pgS(":g", "g1", ":x", "2", ":y", "6"), Limit: new(5)}},
	}

	for _, h := range hunts {
		q := h.q
		r2pHandoutRun(p, h.label+" eventual", q, 1000, 60)

		if q.Index == "" {
			q.Cons = true
			r2pHandoutRun(p, h.label+" consistent", q, 1000, 20)
		}
	}

	// Part C: a start key that equals the bound, built by hand, 10 repeats each.
	key := func(sk string) Raw { return pgS("pk", "a", "sk", sk) }

	manual := []struct {
		label string
		q     pgQ
	}{
		{"inclusive: sk<=6 L6 fwd, start a/6", tbl("pk = :p AND sk <= :x", pgS(":p", "a", ":x", "6"), 6, false, key("6"))},
		{"inclusive: sk<=3 L3 fwd, start a/3 (a/4..a/6 outside)", tbl("pk = :p AND sk <= :x", pgS(":p", "a", ":x", "3"), 3, false, key("3"))},
		{"inclusive: BETWEEN 2 AND 6 L5 fwd, start a/6", tbl("pk = :p AND sk BETWEEN :x AND :y", pgS(":p", "a", ":x", "2", ":y", "6"), 5, false, key("6"))},
		{"inclusive: BETWEEN 2 AND 6 L5 bwd, start a/2", tbl("pk = :p AND sk BETWEEN :x AND :y", pgS(":p", "a", ":x", "2", ":y", "6"), 5, true, key("2"))},
		{"inclusive: sk>=2 L5 bwd, start a/2", tbl("pk = :p AND sk >= :x", pgS(":p", "a", ":x", "2"), 5, true, key("2"))},
		{"inclusive: sk=3 L1, start a/3", tbl("pk = :p AND sk = :x", pgS(":p", "a", ":x", "3"), 1, false, key("3"))},
		{"exclusive: sk<6 L5 fwd, start a/6 (the bound)", tbl("pk = :p AND sk < :x", pgS(":p", "a", ":x", "6"), 5, false, key("6"))},
		{"exclusive: sk>1 L5 bwd, start a/1 (the bound)", tbl("pk = :p AND sk > :x", pgS(":p", "a", ":x", "1"), 5, true, key("1"))},
		{"exclusive: sk<7 L6 fwd, start a/7 (no such item, the bound)", tbl("pk = :p AND sk < :x", pgS(":p", "a", ":x", "7"), 6, false, key("7"))},
		{"BETWEEN 2 AND 6 L5 fwd, start a/7 (past the upper bound)", tbl("pk = :p AND sk BETWEEN :x AND :y", pgS(":p", "a", ":x", "2", ":y", "6"), 5, false, key("7"))},
		{"BETWEEN 2 AND 6 L5 fwd, start a/1 (before the lower bound)", tbl("pk = :p AND sk BETWEEN :x AND :y", pgS(":p", "a", ":x", "2", ":y", "6"), 5, false, key("1"))},
		{"control: pk-only L6 fwd, start a/6 (the last item)", tbl("pk = :p", a, 6, false, key("6"))},
	}

	for _, m := range manual {
		p.Repeat(10, 0, m.label, "Query", pgBody(m.q), r2pPage)
	}
}

// ---- 4. size-cut pages --------------------------------------------------------------------

func r2pSizeCut(p *Probe) {
	t := r2pTable(p, "t", r2pSortS, false, false)
	pad := strings.Repeat("a", 350000)

	put := func(pk string, n int) {
		for i := 1; i <= n; i++ {
			pgPut(p, t, Obj("pk", S(pk), "sk", S(fmt.Sprint(i)), "pad", S(pad)))
		}
	}

	put("a", 6)
	put("d", 3)
	put("e", 2)
	// A Scan pages at 1 MB, so r2pSettle cannot count here; wait for the replicas instead.
	time.Sleep(10 * time.Second)
	p.Note("data: a/1..6, d/1..3, e/1..2, each item about 350000 bytes of pad (3 items are just over 1 MB, 2 just under)")

	names := Obj("#p", "pk", "#s", "sk")

	type cut struct {
		label, cond string
		vals        Raw
		back        bool
		proj, count bool
		limit       int
	}

	pk := func(part string) (string, Raw) { return "pk = :p", pgS(":p", part) }
	rng := func(part, cond string, kv ...string) (string, Raw) {
		return "pk = :p AND " + cond, pgS(append([]string{":p", part}, kv...)...)
	}

	var cuts []cut

	add := func(label string, c string, v Raw, back, proj, count bool, limit int) {
		cuts = append(cuts, cut{label, c, v, back, proj, count, limit})
	}

	for _, part := range []string{"a", "d", "e"} {
		for _, back := range []bool{false, true} {
			c, v := pk(part)
			add(part+" "+pgDir(back), c, v, back, false, false, 0)
		}
	}

	for _, part := range []string{"a", "d"} {
		for _, back := range []bool{false, true} {
			c, v := pk(part)
			add(part+" Projection pk,sk "+pgDir(back), c, v, back, true, false, 0)
			add(part+" Select COUNT "+pgDir(back), c, v, back, false, true, 0)
		}
	}

	c, v := pk("e")
	add("e Select COUNT fwd", c, v, false, false, true, 0)

	c, v = rng("d", "sk <= :x", ":x", "3")
	add("d sk<=3 fwd (cut on the last item of the range = the bound = the partition end)", c, v, false, false, false, 0)
	add("d sk<=3 Projection fwd", c, v, false, true, false, 0)
	add("d sk<=3 Select COUNT fwd", c, v, false, false, true, 0)

	c, v = rng("d", "sk BETWEEN :x AND :y", ":x", "1", ":y", "3")
	add("d BETWEEN 1 AND 3 fwd", c, v, false, false, false, 0)
	add("d BETWEEN 1 AND 3 bwd", c, v, true, false, false, 0)

	c, v = rng("d", "sk >= :x", ":x", "1")
	add("d sk>=1 bwd", c, v, true, false, false, 0)

	c, v = rng("a", "sk <= :x", ":x", "3")
	add("a sk<=3 fwd (cut on the last item of the range, a/4 exists outside)", c, v, false, false, false, 0)

	c, v = rng("a", "sk BETWEEN :x AND :y", ":x", "1", ":y", "3")
	add("a BETWEEN 1 AND 3 fwd", c, v, false, false, false, 0)

	c, v = rng("a", "sk >= :x", ":x", "4")
	add("a sk>=4 bwd (cut on a/4, the last item of the range, a/3 outside)", c, v, true, false, false, 0)
	add("a sk>=4 fwd (a/4..a/6, cut on a/6 = the partition end)", c, v, false, false, false, 0)

	c, v = rng("a", "sk BETWEEN :x AND :y", ":x", "4", ":y", "6")
	add("a BETWEEN 4 AND 6 bwd", c, v, true, false, false, 0)
	add("a BETWEEN 4 AND 6 fwd", c, v, false, false, false, 0)

	c, v = pk("a")
	add("a L3 fwd (Limit and the size cut on the same item)", c, v, false, false, false, 3)

	c, v = pk("d")
	add("d L3 fwd (Limit and the size cut on the same item, partition end)", c, v, false, false, false, 3)

	for _, ct := range cuts {
		q := pgQ{Table: t, Cond: ct.cond, Vals: ct.vals, Back: ct.back}
		if ct.proj {
			q.Proj, q.Names = "#p, #s", names
		}

		if ct.count {
			q.Select = "COUNT"
		}

		if ct.limit > 0 {
			q.Limit = new(ct.limit)
		}

		for _, cons := range []bool{false, true} {
			q.Cons = cons
			r2pRepeat(p, ct.label+" "+r2pMode(cons), q, 5)
		}
	}
}

// ---- 5. ExclusiveStartKey texts -----------------------------------------------------------

func r2pStartKeyTexts(p *Probe) {
	t := pgCreate(p, "t", []string{"pk", "sk", "g", "r"}, []Raw{pgGSI("by-g", "g", "r")}, nil)

	for _, it := range [][4]string{{"a", "1", "g1", "r1"}, {"a", "2", "g1", "r2"}, {"a", "3", "g1", "r3"}, {"b", "1", "g2", "r1"}} {
		pgPut(p, t, pgS("pk", it[0], "sk", it[1], "g", it[2], "r", it[3]))
	}

	pgWaitIndex(p, t, "by-g", 4)
	time.Sleep(5 * time.Second)
	p.Note("data: a/1 g1 r1, a/2 g1 r2, a/3 g1 r3, b/1 g2 r1")

	// Which rule decides "at most one row" vs "outside query boundaries"? A start key of
	// another partition, on every shape of key condition. Predictions: if the text depends
	// only on BETWEEN, the other shapes say "outside query boundaries"; if it depends on any
	// range condition, every shape with a range says "at most one row".
	conds := []struct {
		label, cond string
		vals        Raw
	}{
		{"BETWEEN 1 AND 3", "pk = :p AND sk BETWEEN :lo AND :hi", pgS(":p", "a", ":lo", "1", ":hi", "3")},
		{"sk = 2", "pk = :p AND sk = :x", pgS(":p", "a", ":x", "2")},
		{"sk <= 3", "pk = :p AND sk <= :x", pgS(":p", "a", ":x", "3")},
		{"sk >= 1", "pk = :p AND sk >= :x", pgS(":p", "a", ":x", "1")},
		{"sk < 3", "pk = :p AND sk < :x", pgS(":p", "a", ":x", "3")},
		{"sk > 0", "pk = :p AND sk > :x", pgS(":p", "a", ":x", "0")},
		{"begins_with(sk, 1)", "pk = :p AND begins_with(sk, :x)", pgS(":p", "a", ":x", "1")},
		{"pk only", "pk = :p", pgS(":p", "a")},
	}

	for _, c := range conds {
		for _, k := range []struct {
			label string
			key   Raw
		}{{"other partition b/1", pgS("pk", "b", "sk", "1")}, {"other partition zz/1 (none)", pgS("pk", "zz", "sk", "1")}} {
			q := pgQ{Table: t, Cond: c.cond, Vals: c.vals, Limit: new(2), Start: k.key}
			p.Repeat(3, 0, fmt.Sprintf("Query [%s] L2 start key %s", c.label, k.label), "Query", pgBody(q), r2pPage)
		}
	}

	invalid := []struct {
		label string
		key   Raw
	}{
		{"extra attribute x", pgS("pk", "a", "sk", "2", "x", "1")},
		{"pk of type N", Obj("pk", N("1"), "sk", S("2"))},
		{"sk of type N", Obj("pk", S("a"), "sk", N("2"))},
		{"missing sk", pgS("pk", "a")},
		{"missing pk", pgS("sk", "2")},
		{"empty map", Raw(`{}`)},
	}

	for _, k := range invalid {
		for _, c := range conds[:1] {
			q := pgQ{Table: t, Cond: c.cond, Vals: c.vals, Limit: new(2), Start: k.key}
			p.Repeat(3, 0, fmt.Sprintf("Query [%s] L2 start key %s", c.label, k.label), "Query", pgBody(q), r2pPage)
		}

		q := pgQ{Table: t, Cond: "pk = :p", Vals: pgS(":p", "a"), Limit: new(2), Start: k.key}
		p.Repeat(3, 0, "Query [pk only] L2 start key "+k.label, "Query", pgBody(q), r2pPage)

		p.Repeat(3, 0, "Scan L2 start key "+k.label, "Scan", pgBody(pgQ{Table: t, Scan: true, Limit: new(2), Start: k.key}), r2pPage)
	}

	gsiStarts := []struct {
		label string
		key   Raw
	}{
		{"all keys, matching a/1 (baseline)", pgS("g", "g1", "r", "r1", "pk", "a", "sk", "1")},
		{"index keys only", pgS("g", "g1", "r", "r1")},
		{"table keys only", pgS("pk", "a", "sk", "1")},
		{"index hash key does not match the item (g2)", pgS("g", "g2", "r", "r1", "pk", "a", "sk", "1")},
		{"other index partition g2/r1/b/1", pgS("g", "g2", "r", "r1", "pk", "b", "sk", "1")},
		{"extra attribute x", pgS("g", "g1", "r", "r1", "pk", "a", "sk", "1", "x", "1")},
		{"missing r", pgS("g", "g1", "pk", "a", "sk", "1")},
		{"missing g", pgS("r", "r1", "pk", "a", "sk", "1")},
		{"missing sk", pgS("g", "g1", "r", "r1", "pk", "a")},
		{"empty map", Raw(`{}`)},
	}

	for _, k := range gsiStarts {
		q := pgQ{Table: t, Index: "by-g", Cond: "g = :g", Vals: pgS(":g", "g1"), Limit: new(1), Start: k.key}
		p.Repeat(3, 0, "GSI Query g=g1 L1 fwd start key "+k.label, "Query", pgBody(q), r2pPage)
		p.Repeat(3, 0, "GSI Scan L1 start key "+k.label, "Scan", pgBody(pgQ{Table: t, Index: "by-g", Scan: true, Limit: new(1), Start: k.key}), r2pPage)
	}

	// Scan segment mismatch: a start key from the other segment (found here, every call recorded).
	segItems := make([][]any, 2)

	for seg := range 2 {
		r := pgOne(p, fmt.Sprintf("Scan Segment %d/2 (which items it holds)", seg), pgQ{Table: t, Scan: true, Seg: seg, Total: 2})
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
		q := pgQ{Table: t, Scan: true, Seg: seg, Total: 2, Limit: new(1), Start: key}
		p.Repeat(3, 0, fmt.Sprintf("Scan Segment %d/2 L1 start key %s from segment %d", seg, r2pKeyOf(m), 1-seg), "Scan", pgBody(q), r2pPage)

		// control: a key of the same segment is accepted
		if mine := segItems[seg]; len(mine) > 0 {
			mm, _ := mine[0].(map[string]any)
			q.Start = Obj("pk", jsonValue(mm["pk"]), "sk", jsonValue(mm["sk"]))
			p.Repeat(3, 0, fmt.Sprintf("control: Scan Segment %d/2 L1 start key %s from the same segment", seg, r2pKeyOf(mm)), "Scan", pgBody(q), r2pPage)
		}
	}
}

// ---- 6. Scan ------------------------------------------------------------------------------

func r2pScan(p *Probe) {
	both := []bool{false, true}

	t := r2pTable(p, "t", r2pSortS, false, false)
	n := r2pLoad(p, t, r2pSortS, []r2pPart{{"a", []string{"1", "2"}}, {"b", []string{"1"}}, {"c", []string{"1"}}, {"d", []string{"1"}}, {"e", []string{"1"}}})
	r2pSettle(p, t, "", n)
	p.Note("data: a/1 a/2 b/1 c/1 d/1 e/1 (6 items)")

	// Limit equal to the item count. Rules: R-peek would answer no LEK for L6; R-always a LEK.
	// L5 (more items remain) and L7 (Limit above the count) are the controls.
	for _, lim := range []int{6, 5, 7} {
		for _, cons := range both {
			r2pRepeat(p, fmt.Sprintf("Scan L%d %s", lim, r2pMode(cons)), pgQ{Table: t, Scan: true, Limit: new(lim), Cons: cons}, 20)
		}
	}

	one := r2pTable(p, "one", r2pSortS, false, false)
	r2pLoad(p, one, r2pSortS, []r2pPart{{"a", []string{"1"}}})
	r2pSettle(p, one, "", 1)
	p.Note("1-item table: a/1")

	for _, cons := range both {
		r2pRepeat(p, "1-item Scan L1 "+r2pMode(cons), pgQ{Table: one, Scan: true, Limit: new(1), Cons: cons}, 20)
		r2pRepeat(p, "1-item Query pk=a L1 "+r2pMode(cons), pgQ{Table: one, Cond: "pk = :p", Vals: pgS(":p", "a"), Limit: new(1), Cons: cons}, 20)
	}

	r2pRepeat(p, "1-item Scan L2 eventual", pgQ{Table: one, Scan: true, Limit: new(2)}, 20)

	empty := r2pTable(p, "empty", r2pSortS, false, false)
	r2pRepeat(p, "empty table Scan L1 eventual", pgQ{Table: empty, Scan: true, Limit: new(1)}, 20)

	// Segments, 5 repeats. A second table with the same items shows whether the split follows
	// the keys only (same split in both tables) or the table.
	t2 := r2pTable(p, "t2", r2pSortS, false, false)
	r2pLoad(p, t2, r2pSortS, []r2pPart{{"a", []string{"1", "2"}}, {"b", []string{"1"}}, {"c", []string{"1"}}, {"d", []string{"1"}}, {"e", []string{"1"}}})
	r2pSettle(p, t2, "", 6)

	for ti, tbl := range []string{t, t2} {
		for _, total := range []int{2, 3, 4} {
			for seg := range total {
				q := pgQ{Table: tbl, Scan: true, Seg: seg, Total: total}
				r2pRepeat(p, fmt.Sprintf("table%d Segment %d/%d no Limit eventual", ti+1, seg, total), q, 5)

				if total == 2 {
					q.Cons = true
					r2pRepeat(p, fmt.Sprintf("table%d Segment %d/%d no Limit consistent", ti+1, seg, total), q, 5)
					q.Cons = false

					for _, lim := range []int{1, 2} {
						q.Limit = new(lim)
						r2pRepeat(p, fmt.Sprintf("table%d Segment %d/%d L%d eventual", ti+1, seg, total, lim), q, 5)
					}
				}
			}
		}
	}
}

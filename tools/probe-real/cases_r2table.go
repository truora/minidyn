package main

import (
	"fmt"
	"sort"
	"strings"
	"time"
	"unicode/utf16"
)

// Round 2, group "table". Helpers reuse tbl* from cases_table.go; new ones are prefixed r2t.

// r2tJavaHash is String.hashCode.
func r2tJavaHash(s string) int32 {
	var h int32

	for _, c := range utf16.Encode([]rune(s)) {
		h = 31*h + int32(c)
	}

	return h
}

// r2tBucket is HashMap's bucket: (h ^ (h >>> 16)) & (cap-1).
func r2tBucket(s string, capacity int) int {
	u := uint32(r2tJavaHash(s))

	return int((u ^ (u >> 16)) & uint32(capacity-1))
}

// r2tFinalCap is the table size of a java.util.HashMap (default 16, load factor .75) after
// inserting n keys.
func r2tFinalCap(n int) int {
	c := 16
	for n > c*3/4 {
		c *= 2
	}

	return c
}

// r2tHashOrder is the iteration order of a Java HashMap of capacity cap given the insertion
// order: bucket ascending, insertion order inside a bucket (resizes keep relative order).
func r2tHashOrder(insertion []string, capacity int) []string {
	out := append([]string(nil), insertion...)
	sort.SliceStable(out, func(i, j int) bool { return r2tBucket(out[i], capacity) < r2tBucket(out[j], capacity) })

	return out
}

func r2tBuckets(names []string, capacity int) string {
	parts := make([]string, len(names))
	for i, n := range names {
		parts[i] = fmt.Sprintf("%s=%d(h=%d)", n, r2tBucket(n, capacity), r2tJavaHash(n))
	}

	return strings.Join(parts, " ")
}

// r2tNotePrediction notes the Java HashMap order for names inserted in the given order.
func r2tNotePrediction(p *Probe, label string, names []string) {
	c := r2tFinalCap(len(names))
	p.Note("%s: declared %s", label, strings.Join(names, " "))
	p.Note("%s: buckets (cap %d): %s", label, c, r2tBuckets(names, c))
	p.Note("%s: Java HashMap order cap %d: %s", label, c, strings.Join(r2tHashOrder(names, c), " "))

	if c != 16 {
		p.Note("%s: (for comparison) HashMap order cap 16: %s", label, strings.Join(r2tHashOrder(names, 16), " "))
	}
}

// r2tNames lists the index names of a description section ("GlobalSecondaryIndexes" or
// "LocalSecondaryIndexes") in the order given.
func r2tNames(desc map[string]any, key string) []string {
	var out []string

	items, _ := desc[key].([]any)
	for _, it := range items {
		m, _ := it.(map[string]any)
		out = append(out, fmt.Sprint(m["IndexName"]))
	}

	return out
}

func r2tEq(a, b []string) bool { return strings.Join(a, ",") == strings.Join(b, ",") }

func r2tVerdict(obs, pred []string) string {
	if r2tEq(obs, pred) {
		return "MATCHES HashMap prediction"
	}

	return "DIFFERS from HashMap prediction " + strings.Join(pred, " ")
}

// r2tIdxBody builds a CreateTable body: table pk/sk, GSIs on gk, LSIs on r0..rN.
func r2tIdxBody(name string, gsis, lsis []string) string {
	attrs := []string{"pk", "sk", "gk"}
	gs := make([]string, len(gsis))

	for i, n := range gsis {
		gs[i] = tblGSI(n, tblKeys("gk:HASH"), "")
	}

	ls := make([]string, len(lsis))

	for i, n := range lsis {
		a := fmt.Sprintf("r%d", i)
		attrs = append(attrs, a)
		ls[i] = fmt.Sprintf(`{"IndexName":%q,"KeySchema":%s,"Projection":{"ProjectionType":"ALL"}}`, n, tblKeys("pk:HASH", a+":RANGE"))
	}

	body := fmt.Sprintf(`{"TableName":%q,"BillingMode":"PAY_PER_REQUEST","AttributeDefinitions":%s,"KeySchema":%s`,
		name, tblAttrs(attrs...), tblKeys("pk:HASH", "sk:RANGE"))

	if len(gs) > 0 {
		body += `,"GlobalSecondaryIndexes":` + tblList(gs...)
	}

	if len(ls) > 0 {
		body += `,"LocalSecondaryIndexes":` + tblList(ls...)
	}

	return body + "}"
}

// r2tReport describes a table and notes its index order against the prediction.
func r2tReport(p *Probe, label, name string, gsiPred, lsiPred []string) {
	t := tblDesc(tblDescribe(p, name), "Table")
	g, l := r2tNames(t, "GlobalSecondaryIndexes"), r2tNames(t, "LocalSecondaryIndexes")

	msg := fmt.Sprintf("%s: %s | status %v | GSI %s", label, tblIndexOrder(t), t["TableStatus"], r2tVerdict(g, gsiPred))
	if lsiPred != nil {
		msg += " | LSI " + r2tVerdict(l, lsiPred)
	}

	p.Note("%s", msg)
}

var (
	r2tGSIDecl = []string{"zeta", "alpha", "mid", "beta", "omega", "delta"}
	r2tLSIDecl = []string{"zloc", "aloc", "mloc", "bloc", "oloc"}
)

func init() { //nolint:gocognit // probe scripts, read top to bottom
	register(
		Case{Name: "R2TableIndexOrderThreeTables", Issue: "#454: index order, 3 identical tables at CREATING/ACTIVE/+1min/+10min", Slow: true, Run: r2tIndexOrderThree},
		Case{Name: "R2TableIndexOrderSwappedPairs", Issue: "#454: colliding pairs declared in both orders", Slow: true, Run: r2tIndexOrderSwapped},
		Case{Name: "R2TableIndexOrderResize", Issue: "#454: 18 GSIs force a HashMap resize", Slow: true, Run: r2tIndexOrderResize},
		Case{Name: "R2TableIndexOrderUpdate", Issue: "#454: order of GSIs added by UpdateTable", Slow: true, Run: r2tIndexOrderUpdate},
		Case{Name: "R2TableAttrDefsUnused", Issue: "#212: CreateTable with an unused attribute definition", Slow: true, Run: r2tAttrUnused},
		Case{Name: "R2TableAttrDefsSortOrder", Issue: "#212: attribute definition order, byte vs case-insensitive names", Slow: true, Run: r2tAttrSort},
		Case{Name: "R2TableOnDemandCreateOneSide", Issue: "OnDemandThroughput on CreateTable with one side, +0 and +30s", Slow: true, Run: r2tODCreate},
		Case{Name: "R2TableOnDemandUpdate", Issue: "OnDemandThroughput on UpdateTable: one side and -1, +0 and +30s", Slow: true, Run: r2tODUpdate},
		Case{Name: "R2TableOnDemandIndexCapacityOrder", Issue: "#398: capacity error vs other errors, with controls", Slow: true, Run: r2tCapOrder},
		Case{Name: "R2TableARNRegionAccount", Issue: "#348/#385: table ARN region, partition, account, index and stream ARNs", Slow: true, Run: r2tARN},
		Case{Name: "R2TableKeyTypeValues", Issue: "#417: KeyType empty, FOO, lowercase range", Slow: true, Run: r2tKeyType},
	)
}

// Q1a. Three tables with the same definition.
//
// Rules separated: (H) the described order is a function of the names only (Java HashMap
// iteration, insertion order inside a bucket); (R) it is random per table or per time; (D)
// it follows the declared order. If the 3 tables agree at every time and equal the HashMap
// prediction, H holds; differences between tables mean R; equality with the declared order
// means D. CREATING-time orders are noted per table.
func r2tIndexOrderThree(p *Probe) {
	gp := r2tHashOrder(r2tGSIDecl, r2tFinalCap(len(r2tGSIDecl)))
	lp := r2tHashOrder(r2tLSIDecl, r2tFinalCap(len(r2tLSIDecl)))

	r2tNotePrediction(p, "GSI", r2tGSIDecl)
	r2tNotePrediction(p, "LSI", r2tLSIDecl)

	var names []string

	for _, s := range []string{"a", "b", "c"} {
		n := p.TableName(s)
		names = append(names, n)
		p.TrackTable(n)

		r := p.MustCall("CreateTable", r2tIdxBody(n, r2tGSIDecl, r2tLSIDecl))
		p.Note("table %s CreateTable response: %s", s, tblIndexOrder(tblDesc(r, "TableDescription")))
		r2tReport(p, "table "+s+" CREATING (describe right after create)", n, gp, lp)
	}

	for i, n := range names {
		p.WaitActive(n)
		r2tReport(p, fmt.Sprintf("table %c ACTIVE", 'a'+i), n, gp, lp)
	}

	base := time.Now()

	for _, step := range []time.Duration{time.Minute, 10 * time.Minute} {
		time.Sleep(time.Until(base.Add(step)))

		for i, n := range names {
			r2tReport(p, fmt.Sprintf("table %c at ACTIVE+%s", 'a'+i, step), n, gp, lp)
		}
	}
}

// Q1b. Colliding pairs in both orders.
//
// Round 1 had LSIs bloc and mloc in the same bucket (declared mloc, bloc; described
// bloc, mloc) and, for GSIs, omega and beta. Rules: (I) insertion order decides inside a
// bucket, so the swapped tables must show the swapped pair in the swapped order; (S) a fixed
// secondary order (alphabetical or other) wins inside a bucket, so the pair keeps the same
// order whatever is declared. Table "orig" (round-1 declaration) is the control; two swapped
// tables repeat the swapped declaration.
func r2tIndexOrderSwapped(p *Probe) {
	swappedG := []string{"zeta", "alpha", "mid", "omega", "beta", "delta"}
	swappedL := []string{"zloc", "aloc", "bloc", "mloc", "oloc"}

	type tbl struct {
		label string
		g, l  []string
	}

	var names []string

	tabs := []tbl{{"orig", r2tGSIDecl, r2tLSIDecl}, {"swapped1", swappedG, swappedL}, {"swapped2", swappedG, swappedL}}

	for _, t := range tabs {
		r2tNotePrediction(p, t.label+" GSI", t.g)
		r2tNotePrediction(p, t.label+" LSI", t.l)
	}

	for _, t := range tabs {
		n := p.TableName(t.label)
		names = append(names, n)
		p.TrackTable(n)

		r := p.MustCall("CreateTable", r2tIdxBody(n, t.g, t.l))
		p.Note("%s CreateTable response: %s", t.label, tblIndexOrder(tblDesc(r, "TableDescription")))
	}

	for i, t := range tabs {
		p.WaitActive(names[i])

		for k := range 3 {
			r2tReport(p, fmt.Sprintf("%s ACTIVE describe %d", t.label, k+1),
				names[i], r2tHashOrder(t.g, 16), r2tHashOrder(t.l, 16))
		}
	}
}

// Q1c. 18 GSIs (quota: 20 per table by default; it is not readable through the API, so an
// error on CreateTable is recorded). 18 > 12 resizes a Java HashMap 16 -> 32 (threshold 24 is
// not passed). Rules: (H32) order is HashMap iteration at capacity 32, (H16) the order of a
// fixed 16-bucket table, (D) declared. The probe prints both predictions; the verdict is
// only informative if they differ. Two tables.
func r2tIndexOrderResize(p *Probe) {
	decl := []string{"zeta", "alpha", "mid", "beta", "omega", "delta", "gamma", "kappa", "sigma", "theta", "lambda", "epsilon", "iota", "eta", "rho", "tau", "upsilon", "phi"}
	pred := r2tHashOrder(decl, r2tFinalCap(len(decl)))

	r2tNotePrediction(p, "18 GSIs", decl)
	p.Note("predictions at cap 16 and 32 differ: %v", !r2tEq(r2tHashOrder(decl, 16), r2tHashOrder(decl, 32)))

	var names []string

	for _, s := range []string{"a", "b"} {
		n := p.TableName(s)
		names = append(names, n)
		p.TrackTable(n)

		r := p.MustCall("CreateTable", r2tIdxBody(n, decl, nil))
		p.Note("table %s CreateTable response: %s", s, tblIndexOrder(tblDesc(r, "TableDescription")))
		r2tReport(p, "table "+s+" CREATING", n, pred, nil)
	}

	for i, n := range names {
		p.WaitActive(n)

		for k := range 2 {
			r2tReport(p, fmt.Sprintf("table %c ACTIVE describe %d", 'a'+i, k+1), n, pred, nil)
		}
	}
}

// Q1d. GSIs added by UpdateTable. Start with zeta, alpha; add omega, beta, mid, delta one by
// one. Rules: (H) the whole description is HashMap order of the names in insertion order;
// (A) the new index is appended after the others; (D) another stable order. After each add the
// probe records the UpdateTable response, the description while CREATING and at ACTIVE, and
// notes which of H or A fits.
func r2tIndexOrderUpdate(p *Probe) {
	name := p.TableName("")
	have := []string{"zeta", "alpha"}

	p.CreateTable(name, r2tIdxBody(name, have, nil), have...)
	r2tReport(p, "initial ACTIVE", name, r2tHashOrder(have, 16), nil)

	for _, add := range []string{"omega", "beta", "mid", "delta"} {
		prevOrder := r2tNames(tblDesc(tblDescribe(p, name), "Table"), "GlobalSecondaryIndexes")

		have = append(have, add)
		hm := r2tHashOrder(have, 16)

		appended := append(append([]string(nil), prevOrder...), add)

		p.Note("adding %s: HashMap(insertion order %s) predicts %s; append rule predicts %s",
			add, strings.Join(have, ","), strings.Join(hm, " "), strings.Join(appended, " "))

		r := p.MustCall("UpdateTable", fmt.Sprintf(`{"TableName":%q,"AttributeDefinitions":%s,"GlobalSecondaryIndexUpdates":[{"Create":%s}]}`,
			name, tblAttrs("pk", "gk"), tblGSI(add, tblKeys("gk:HASH"), "")))
		p.Note("add %s UpdateTable response: %s", add, tblIndexOrder(tblDesc(r, "TableDescription")))
		r2tReport(p, "add "+add+" CREATING", name, hm, nil)
		p.WaitActive(name, add)
		r2tReport(p, "add "+add+" ACTIVE", name, hm, nil)
		r2tReport(p, "add "+add+" ACTIVE again", name, hm, nil)
		p.Note("add %s: append rule would give %s", add, strings.Join(appended, " "))
	}
}

// Q2a. Unused attribute definition on CreateTable. Rules: (Rej) refused, as DynamoDB Local
// does; (Drop) accepted and the unused name is not described. Control: the same request
// without the unused name must be 200, otherwise the table body is the problem. Three
// attempts, each on a new name.
func r2tAttrUnused(p *Probe) {
	for i := range 3 {
		c := p.TableName(fmt.Sprintf("ctl%d", i))
		r := tblCreate(p, c, fmt.Sprintf(`{"TableName":%q,"BillingMode":"PAY_PER_REQUEST","AttributeDefinitions":%s,"KeySchema":%s}`,
			c, tblAttrs("pk"), tblKeys("pk:HASH")))
		p.Note("attempt %d control (pk only) -> %s", i+1, r.Short())

		n := p.TableName(fmt.Sprintf("unused%d", i))
		r = tblCreate(p, n, fmt.Sprintf(`{"TableName":%q,"BillingMode":"PAY_PER_REQUEST","AttributeDefinitions":%s,"KeySchema":%s}`,
			n, tblAttrs("pk", "unused"), tblKeys("pk:HASH")))
		note := fmt.Sprintf("attempt %d unused definition 'unused' -> %s", i+1, r.Short())

		if r.OK() {
			note += " | response attrs: " + tblAttrOrder(tblDesc(r, "TableDescription")) +
				" | describe attrs: " + tblAttrOrder(tblDesc(tblDescribe(p, n), "Table"))
		}

		p.Note("%s", note)
	}

	// Also with an unused definition next to a GSI.
	n := p.TableName("unusedgsi")
	r := tblCreate(p, n, fmt.Sprintf(`{"TableName":%q,"BillingMode":"PAY_PER_REQUEST","AttributeDefinitions":%s,"KeySchema":%s,"GlobalSecondaryIndexes":%s}`,
		n, tblAttrs("pk", "gk", "unused"), tblKeys("pk:HASH"), tblList(tblGSI("by-gk", tblKeys("gk:HASH"), ""))))
	note := "unused definition with a GSI on gk -> " + r.Short()

	if r.OK() {
		note += " | describe attrs: " + tblAttrOrder(tblDesc(tblDescribe(p, n), "Table"))
	}

	p.Note("%s", note)
}

// Q2b. Names that sort differently: byte order B < _x < a; case-insensitive _x < a < B.
// Table pk "a", sk "B", GSI hash "_x". Declared a,B,_x (table 1) and a,_x,B (table 2), which
// equal neither sort. Rules: (Byte) B,_x,a; (CI) _x,a,B; (Decl) the declared order.
func r2tAttrSort(p *Probe) {
	for i, decl := range [][]string{{"a", "B", "_x"}, {"a", "_x", "B"}} {
		n := p.TableName(fmt.Sprintf("t%d", i+1))
		p.TrackTable(n)

		r := p.MustCall("CreateTable", fmt.Sprintf(`{"TableName":%q,"BillingMode":"PAY_PER_REQUEST","AttributeDefinitions":%s,"KeySchema":%s,"GlobalSecondaryIndexes":%s}`,
			n, tblAttrs(decl...), tblKeys("a:HASH", "B:RANGE"), tblList(tblGSI("ix-x", tblKeys("_x:HASH"), ""))))
		p.Note("table %d declared %s | CreateTable response: %s", i+1, strings.Join(decl, ","), tblAttrOrder(tblDesc(r, "TableDescription")))
		p.Note("table %d describe right after create: %s", i+1, tblAttrOrder(tblDesc(tblDescribe(p, n), "Table")))
		p.WaitActive(n)

		for k := range 2 {
			p.Note("table %d describe ACTIVE %d: %s (byte order would be B,_x,a; case-insensitive _x,a,B)", i+1, k+1, tblAttrOrder(tblDesc(tblDescribe(p, n), "Table")))
		}
	}
}

func r2tODText(d map[string]any) string {
	v, ok := d["OnDemandThroughput"]
	if !ok {
		return "OnDemandThroughput absent"
	}

	return "OnDemandThroughput " + Pretty(v)
}

// r2tODWatch describes at +0 and +30 s and notes both.
func r2tODWatch(p *Probe, label, name string) {
	p.Note("%s: DescribeTable +0: %s", label, r2tODText(tblDesc(tblDescribe(p, name), "Table")))
	time.Sleep(30 * time.Second)
	p.Note("%s: DescribeTable +30s: %s", label, r2tODText(tblDesc(tblDescribe(p, name), "Table")))
}

// Q3a. CreateTable with one side. The CreateTable response, then DescribeTable at +0 and
// +30 s. Rules: the response echoes the missing side as -1 (or not) / describe omits it.
// Two tables per shape.
func r2tODCreate(p *Probe) {
	for _, c := range []struct{ label, odt string }{
		{"read only 5", `{"MaxReadRequestUnits":5}`},
		{"write only 5", `{"MaxWriteRequestUnits":5}`},
	} {
		for i := range 2 {
			n := p.TableName("c")
			p.TrackTable(n)

			r := p.MustCall("CreateTable", fmt.Sprintf(`{"TableName":%q,"BillingMode":"PAY_PER_REQUEST","AttributeDefinitions":%s,"KeySchema":%s,"OnDemandThroughput":%s}`,
				n, tblAttrs("id"), tblKeys("id:HASH"), c.odt))
			l := fmt.Sprintf("CreateTable %s (table %d)", c.label, i+1)
			p.Note("%s response: %s", l, r2tODText(tblDesc(r, "TableDescription")))
			r2tODWatch(p, l, n)
		}
	}
}

// Q3b. UpdateTable with one side and with -1, on tables created with 5/5. For each: the
// UpdateTable response, DescribeTable at +0 and +30 s. Two tables per shape.
func r2tODUpdate(p *Probe) {
	for _, c := range []struct{ label, odt string }{
		{"read only 9", `{"MaxReadRequestUnits":9}`},
		{"write only 9", `{"MaxWriteRequestUnits":9}`},
		{"read 7, write -1", `{"MaxReadRequestUnits":7,"MaxWriteRequestUnits":-1}`},
		{"read -1, write 7", `{"MaxReadRequestUnits":-1,"MaxWriteRequestUnits":7}`},
		{"read -1, write -1", `{"MaxReadRequestUnits":-1,"MaxWriteRequestUnits":-1}`},
	} {
		for i := range 2 {
			n := p.TableName("u")
			p.CreateTable(n, fmt.Sprintf(`{"TableName":%q,"BillingMode":"PAY_PER_REQUEST","AttributeDefinitions":%s,"KeySchema":%s,"OnDemandThroughput":{"MaxReadRequestUnits":5,"MaxWriteRequestUnits":5}}`,
				n, tblAttrs("id"), tblKeys("id:HASH")))

			l := fmt.Sprintf("UpdateTable %s (table %d)", c.label, i+1)
			p.Note("%s: before: %s", l, r2tODText(tblDesc(tblDescribe(p, n), "Table")))

			r := p.Call("UpdateTable", fmt.Sprintf(`{"TableName":%q,"OnDemandThroughput":%s}`, n, c.odt))
			p.Note("%s -> %s | response: %s", l, r.Short(), r2tODText(tblDesc(r, "TableDescription")))

			if r.OK() {
				r2tODWatch(p, l, n)
				p.WaitActive(n)
			}
		}
	}
}

// Q4. The capacity error (ProvisionedThroughput on a GSI of a PAY_PER_REQUEST table) against
// other errors. For each pair: CONTROL is the same request without ProvisionedThroughput, to
// show the other error exists on its own (a control that answers 200 makes the pair
// uninformative, and is noted so); PAIR adds PT 1/1. Rules: (CapFirst) the pair answers the
// capacity error; (OtherFirst) the pair answers the other error. 1 call plus 5 repeats when
// the first call fails (so no table is created by a repeat).
func r2tCapTry(p *Probe, label, body string) {
	r := p.Call("CreateTable", body)
	if r.OK() {
		p.Note("%s: first call 200 (table created, not repeated)", label)

		return
	}

	p.Note("%s: first call -> %s", label, r.Short())
	p.Repeat(5, 0, label+" repeats", "CreateTable", body, nil)
}

func r2tCapOrder(p *Probe) {
	keys := tblKeys("id:HASH", "sk:RANGE")
	a3 := tblAttrs("id", "sk", "gk")
	a4 := tblAttrs("id", "sk", "gk", "lk")
	pt := tblPT(1, 1)

	type pair struct {
		label string
		attrs string
		gsis  func(pt string) string
		extra string
	}

	one := func(name, k string) func(string) string {
		return func(pt string) string { return tblList(tblGSI(name, tblKeys(k), pt)) }
	}

	pairs := []pair{
		{"bad index name 'ab'", a3, one("ab", "gk:HASH"), ""},
		{"key attribute 'w' undefined", a3, one("by-w", "w:HASH"), ""},
		{"unused attribute lk", a4, one("by-gk", "gk:HASH"), ""},
		{"table OnDemandThroughput 0/0", a3, one("by-gk", "gk:HASH"), `,"OnDemandThroughput":{"MaxReadRequestUnits":0,"MaxWriteRequestUnits":0}`},
		{"GSI without Projection", a3, func(pt string) string {
			s := fmt.Sprintf(`{"IndexName":"by-gk","KeySchema":%s`, tblKeys("gk:HASH"))
			if pt != "" {
				s += `,"ProvisionedThroughput":` + pt
			}

			return "[" + s + "}]"
		}, ""},
		{"GSI without KeySchema", a3, func(pt string) string {
			s := `{"IndexName":"by-gk","Projection":{"ProjectionType":"ALL"}`
			if pt != "" {
				s += `,"ProvisionedThroughput":` + pt
			}

			return "[" + s + "}]"
		}, ""},
		{"duplicate index name by-gk twice", a3, func(pt string) string {
			return tblList(tblGSI("by-gk", tblKeys("gk:HASH"), pt), tblGSI("by-gk", tblKeys("gk:HASH"), pt))
		}, ""},
		{"GSI key schema gk HASH and gk RANGE", a3, func(pt string) string {
			return tblList(tblGSI("by-gk", tblKeys("gk:HASH", "gk:RANGE"), pt))
		}, ""},
		{"Projection INCLUDE without NonKeyAttributes", a3, func(pt string) string {
			s := fmt.Sprintf(`{"IndexName":"by-gk","KeySchema":%s,"Projection":{"ProjectionType":"INCLUDE"}`, tblKeys("gk:HASH"))
			if pt != "" {
				s += `,"ProvisionedThroughput":` + pt
			}

			return "[" + s + "}]"
		}, ""},
		{"gk defined twice in AttributeDefinitions", tblAttrs("id", "sk", "gk", "gk"), one("by-gk", "gk:HASH"), ""},
	}

	for _, pr := range pairs {
		gsis := pr.gsis

		for _, mode := range []struct{ tag, pt string }{{"CONTROL (no PT)", ""}, {"PAIR (PT 1/1)", pt}} {
			n := p.TableName("c")
			p.TrackTable(n)

			r2tCapTry(p, pr.label+" "+mode.tag, fmt.Sprintf(`{"TableName":%q,"BillingMode":"PAY_PER_REQUEST","AttributeDefinitions":%s,"KeySchema":%s,"GlobalSecondaryIndexes":%s%s}`,
				n, pr.attrs, keys, gsis(mode.pt), pr.extra))
		}
	}

	// UpdateTable on an on-demand table with GSI "existing".
	n := p.TableName("u")
	p.CreateTable(n, fmt.Sprintf(`{"TableName":%q,"BillingMode":"PAY_PER_REQUEST","AttributeDefinitions":%s,"KeySchema":%s,"GlobalSecondaryIndexes":%s}`,
		n, tblAttrs("id", "gk"), tblKeys("id:HASH"), tblList(tblGSI("existing", tblKeys("gk:HASH"), ""))), "existing")

	for _, up := range []struct{ label, name, key string }{
		{"UpdateTable bad index name 'ab'", "ab", "gk:HASH"},
		{"UpdateTable key attribute 'w' undefined", "by-w", "w:HASH"},
		{"UpdateTable duplicate index name 'existing'", "existing", "gk:HASH"},
	} {
		for _, mode := range []struct{ tag, pt string }{{"CONTROL (no PT)", ""}, {"PAIR (PT 1/1)", pt}} {
			body := fmt.Sprintf(`{"TableName":%q,"AttributeDefinitions":%s,"GlobalSecondaryIndexUpdates":[{"Create":%s}]}`,
				n, tblAttrs("id", "gk"), tblGSI(up.name, tblKeys(up.key), mode.pt))
			label := up.label + " " + mode.tag

			r := p.Call("UpdateTable", body)
			if r.OK() {
				p.Note("%s: first call 200 (index created, not repeated)", label)
				p.WaitActive(n, up.name)

				continue
			}

			p.Note("%s: first call -> %s", label, r.Short())
			p.Repeat(5, 0, label+" repeats", "UpdateTable", body, nil)
		}
	}
}

// Q5. ARNs as TableName in GetItem and a TransactGetItems item. Own ARN is the control (must
// be 200). Each variant 3 times per operation, answers tallied by exact text.
func r2tARN(p *Probe) {
	name := p.TableName("t")
	p.CreateTable(name, fmt.Sprintf(`{"TableName":%q,"BillingMode":"PAY_PER_REQUEST","AttributeDefinitions":%s,"KeySchema":%s,"GlobalSecondaryIndexes":%s,"StreamSpecification":{"StreamEnabled":true,"StreamViewType":"KEYS_ONLY"}}`,
		name, tblAttrs("pk", "gk"), tblKeys("pk:HASH"), tblList(tblGSI("ix1", tblKeys("gk:HASH"), ""))), "ix1")

	desc := p.Describe(name)
	arn := p.TableARN(name)
	streamARN, _ := desc["LatestStreamArn"].(string)
	p.Note("table ARN %s; LatestStreamArn %q", arn, streamARN)

	parts := strings.Split(arn, ":")
	if len(parts) != 6 {
		p.Fatalf("unexpected ARN %s", arn)
	}

	region, account, res := parts[3], parts[4], parts[5]
	mk := func(partition, r, a, rest string) string {
		return fmt.Sprintf("arn:%s:dynamodb:%s:%s:%s", partition, r, a, rest)
	}

	p.MustCall("PutItem", Obj("TableName", name, "Item", Obj("pk", S("a"))))

	if streamARN == "" {
		streamARN = mk("aws", region, account, res+"/stream/2026-12-10T00:00:00.000")
		p.Note("no LatestStreamArn; using constructed %s", streamARN)
	}

	fakeStream := mk("aws", region, account, res+"/stream/2026-12-10T00:00:00.000")

	variants := []struct{ label, ref string }{
		{"CONTROL own ARN", arn},
		{"region eu-west-1", mk("aws", "eu-west-1", account, res)},
		{"region ap-southeast-2", mk("aws", "ap-southeast-2", account, res)},
		{"bad region xx-nowhere-9", mk("aws", "xx-nowhere-9", account, res)},
		{"partition aws-cn, region cn-north-1", mk("aws-cn", "cn-north-1", account, res)},
		{"partition aws-cn, own region", mk("aws-cn", region, account, res)},
		{"partition aws-us-gov, region us-gov-west-1", mk("aws-us-gov", "us-gov-west-1", account, res)},
		{"partition aws-us-gov, own region", mk("aws-us-gov", region, account, res)},
		{"index ARN (index exists)", mk("aws", region, account, res+"/index/ix1")},
		{"stream ARN (the table's)", streamARN},
		{"stream ARN (constructed timestamp)", fakeStream},
		{"account 123456789012", mk("aws", region, "123456789012", res)},
		{"account 999999999999", mk("aws", region, "999999999999", res)},
	}

	summarize := func(r Resp) string {
		if r.OK() {
			return "200 " + clip(r.Raw)
		}

		return r.Short()
	}

	for _, v := range variants {
		p.Repeat(3, 0, v.label+" GetItem", "GetItem", Obj("TableName", v.ref, "Key", Obj("pk", S("a"))), summarize)
		p.Repeat(3, 0, v.label+" TransactGetItems", "TransactGetItems",
			Obj("TransactItems", Arr(Obj("Get", Obj("TableName", v.ref, "Key", Obj("pk", S("a")))))), summarize)
	}
}

// Q6. KeyType "", FOO and lowercase "range" in the table key schema (and range in a GSI).
// Rule: the enum error is stable (same text, same status) on every request; "range" is not
// accepted as RANGE. FOO is repeated 3 times more.
func r2tKeyType(p *Probe) {
	attrs := tblAttrs("id", "r")

	body := func(n, kt string) string {
		return fmt.Sprintf(`{"TableName":%q,"BillingMode":"PAY_PER_REQUEST","AttributeDefinitions":%s,"KeySchema":%s}`,
			n, attrs, tblKeys("id:HASH", "r:"+kt))
	}

	for _, kt := range []string{"", "FOO", "range"} {
		n := p.TableName("k")
		r := tblCreate(p, n, body(n, kt))
		p.Note("table range KeyType %q -> %s", kt, r.Short())
	}

	n := p.TableName("rep")
	p.TrackTable(n)
	p.Repeat(3, 0, `table range KeyType "FOO" repeat`, "CreateTable", body(n, "FOO"), nil)

	n = p.TableName("g")
	r := tblCreate(p, n, fmt.Sprintf(`{"TableName":%q,"BillingMode":"PAY_PER_REQUEST","AttributeDefinitions":%s,"KeySchema":%s,"GlobalSecondaryIndexes":%s}`,
		n, tblAttrs("id", "g", "r"), tblKeys("id:HASH"), tblList(tblGSI("gsi", tblKeys("g:HASH", "r:range"), ""))))
	p.Note(`GSI range KeyType "range" -> %s`, r.Short())
}

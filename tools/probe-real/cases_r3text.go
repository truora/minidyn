package main

import (
	"fmt"
	"strings"
)

// Round 3, group "text": the three places of #341 where one mistake in a request decides a text
// the developer reads. Local's text follows a Java hash order in each; these cases record what
// real DynamoDB answers, 10 times each (20 where a random answer is expected).

func init() {
	register(
		Case{Name: "R3TextAttributeType", Issue: "#368/#341 attribute_type with a path as the type name, 10 repeats", Run: r3AttributeType},
		Case{Name: "R3TextOverlap", Issue: "#164/#435/#341 which paths an overlap of three or more paths names, 10 repeats", Run: r3Overlap},
		Case{Name: "R3TextPlaceholderKeys", Issue: "#242/#296/#341 several unused, invalid or undefined placeholder keys, 10 to 20 repeats", Run: r3PlaceholderKeys},
	)
}

const r3Failing = "attribute_exists(zzz)"

// r3Sum is the error, or "200" and the start of the body.
func r3Sum(r Resp) string {
	if !r.OK() {
		return r.Short()
	}

	s := r.Raw
	if len(s) > 160 {
		s = s[:160] + "..."
	}

	return "200 " + s
}

// r3Req is one request of a case: the operation and the optional parts of its body.
type r3Req struct {
	op     string
	table  string
	text   string // the expression under test
	names  Raw    // ExpressionAttributeNames, "" for none
	values Raw    // ExpressionAttributeValues, "" for none
}

// body builds the request: text is the filter of a Scan or Query, the condition of a PutItem or
// DeleteItem, the projection of a GetItem, and the update of an UpdateItem (whose condition
// always fails, so nothing is written).
func (q r3Req) body() Raw {
	kv := []any{"TableName", q.table}
	key := Obj("pk", S("a"), "sk", S("1"))

	switch q.op {
	case "Scan":
		kv = append(kv, "FilterExpression", q.text)
	case "ScanProjection":
		kv = append(kv, "ProjectionExpression", q.text)
	case "Query":
		kv = append(kv, "KeyConditionExpression", "pk = :p", "FilterExpression", q.text)
	case "QueryProjection":
		kv = append(kv, "KeyConditionExpression", "pk = :p", "ProjectionExpression", q.text)
	case "PutItem":
		kv = append(kv, "Item", Obj("pk", S("a"), "sk", S("1"), "a", S("x"), "b", S("S")), "ConditionExpression", q.text)
	case "DeleteItem":
		kv = append(kv, "Key", key, "ConditionExpression", q.text)
	case "GetItem":
		kv = append(kv, "Key", key, "ProjectionExpression", q.text)
	case "UpdateItem":
		kv = append(kv, "Key", key, "UpdateExpression", q.text, "ConditionExpression", r3Failing)
	case "UpdateItemCondition":
		kv = append(kv, "Key", key, "UpdateExpression", "SET z = :z", "ConditionExpression", q.text)
	default:
		panic("r3Req: unknown op " + q.op)
	}

	if q.names != "" {
		kv = append(kv, "ExpressionAttributeNames", q.names)
	}

	if q.values != "" {
		kv = append(kv, "ExpressionAttributeValues", q.values)
	}

	return Obj(kv...)
}

// target is the DynamoDB operation of the request.
func (q r3Req) target() string {
	switch q.op {
	case "ScanProjection":
		return "Scan"
	case "QueryProjection":
		return "Query"
	case "UpdateItemCondition":
		return "UpdateItem"
	default:
		return q.op
	}
}

// r3Send repeats the request n times and notes the tally.
func r3Send(p *Probe, n int, label string, q r3Req) {
	p.Repeat(n, 0, fmt.Sprintf("%s %s", q.op, label), q.target(), q.body(), r3Sum)
}

// r3Pairs builds an object of the given keys, in that wire order, each with the value of mk.
func r3Pairs(keys []string, mk func(string) any) []any {
	kv := make([]any, 0, len(keys)*2)
	for _, k := range keys {
		kv = append(kv, k, mk(k))
	}

	return kv
}

// r3Reversed is a reversed copy.
func r3Reversed(keys []string) []string {
	out := make([]string, len(keys))
	for i, k := range keys {
		out[len(keys)-1-i] = k
	}

	return out
}

// ---- #368: attribute_type(a, b) ---------------------------------------------------------------

// Local answers "... operand type: {...}" with a Java hash set of type names whose order changes
// between runs. Rules to separate on real DynamoDB: (A) a fixed text; (B) a set whose order
// varies; (C) the path is read and its value used as the type (the item's b is "S", a valid
// type name, and a is a string, so (C) would answer true).
func r3AttributeType(p *Probe) {
	t := p.SimpleTable("", true)
	p.MustCall("PutItem", Obj("TableName", t, "Item", Obj("pk", S("a"), "sk", S("1"), "a", S("x"), "b", S("S"))))

	type text struct {
		label, expr string
		names       Raw
		values      []any
	}

	texts := []text{
		{"[control] type in a value :t = S (true on the item)", "attribute_type(a, :t)", "", []any{":t", S("S")}},
		{"[control] unknown type name :t = X", "attribute_type(a, :t)", "", []any{":t", S("X")}},
		{"[control] type operand of type N", "attribute_type(a, :t)", "", []any{":t", N("1")}},
		{"path b as the type", "attribute_type(a, b)", "", nil},
		{"alias #b as the type", "attribute_type(a, #b)", Obj("#b", "b"), nil},
		{"nested path b.c as the type", "attribute_type(a, b.c)", "", nil},
		{"list element b[0] as the type", "attribute_type(a, b[0])", "", nil},
		{"the same path twice", "attribute_type(a, a)", "", nil},
		{"missing attribute zz as the type", "attribute_type(a, zz)", "", nil},
		{"under NOT", "NOT attribute_type(a, b)", "", nil},
		{"two of them", "attribute_type(a, b) AND attribute_type(b, a)", "", nil},
		{"with an undefined value in another term", "attribute_type(a, b) AND c = :zz", "", nil},
	}

	for _, op := range []string{"Scan", "Query", "PutItem", "UpdateItemCondition", "DeleteItem"} {
		p.Note("=== %s", op)

		for _, x := range texts {
			vals := append([]any{}, x.values...)

			if op == "Query" {
				vals = append(vals, ":p", S("a"))
			}

			if op == "UpdateItemCondition" {
				vals = append(vals, ":z", S("z"))
			}

			q := r3Req{op: op, table: t, text: x.expr, names: x.names}
			if len(vals) > 0 {
				q.values = Obj(vals...)
			}

			// the true control would delete the item the other texts read
			if op == "DeleteItem" && strings.HasPrefix(x.label, "[control] type in a value") {
				continue
			}

			r3Send(p, 10, x.label+" ["+x.expr+"]", q)
		}
	}
}

// ---- #164, #435: overlapping paths ------------------------------------------------------------

// With three or more paths Local names a "path two" of its own hash order, sometimes a path that
// does not overlap ("SET a = :w, b = :w, a = :w" names [b]); minidyn names the first overlapping
// pair of its walk. Rules to separate on real DynamoDB: (A) the overlapping pair, in text order;
// (B) the overlapping pair, in another fixed order; (C) a path that does not overlap; (D) an
// answer that varies between identical requests.
func r3Overlap(p *Probe) {
	t := p.SimpleTable("", true)
	p.MustCall("PutItem", Obj("TableName", t, "Item", Obj(
		"pk", S("a"), "sk", S("1"), "a", Obj("M", Obj("b", Obj("M", Obj("c", N("1"))))), "l", Obj("L", Arr(N("1"), N("2"))))))

	updates := []struct{ label, expr string }{
		{"[control] two paths", "SET a = :w, a = :w"},
		{"[control] two paths, one inside the other", "SET a.b = :w, a = :w"},
		{"[control] three paths, no overlap (condition fails)", "SET x = :w, y = :w, z = :w"},
		{"a, b, a", "SET a = :w, b = :w, a = :w"},
		{"a, a, a", "SET a = :w, a = :w, a = :w"},
		{"b, a, a", "SET b = :w, a = :w, a = :w"},
		{"a, a, b", "SET a = :w, a = :w, b = :w"},
		{"a, b, c, a", "SET a = :w, b = :w, c = :w, a = :w"},
		{"a, b, a, b (two pairs)", "SET a = :w, b = :w, a = :w, b = :w"},
		{"b, a, b, a (two pairs)", "SET b = :w, a = :w, b = :w, a = :w"},
		{"a, b, b, a (two pairs, nested)", "SET a = :w, b = :w, b = :w, a = :w"},
		{"a.b, c, a", "SET a.b = :w, c = :w, a = :w"},
		{"a, c, a.b", "SET a = :w, c = :w, a.b = :w"},
		{"c, a.b, a.b.c", "SET c = :w, a.b = :w, a.b.c = :w"},
		{"a.b.c, a.b, a (three nested)", "SET a.b.c = :w, a.b = :w, a = :w"},
		{"a, a.b, a.b.c (three nested)", "SET a = :w, a.b = :w, a.b.c = :w"},
		{"SET a, b REMOVE a", "SET a = :w, b = :w REMOVE a"},
		{"SET a, b REMOVE c, a", "SET a = :w, b = :w REMOVE c, a"},
		{"REMOVE a, b, a", "REMOVE a, b, a"},
		{"REMOVE b, a, a.b", "REMOVE b, a, a.b"},
		{"six names, the first repeated last", "SET zeta = :w, alpha = :w, mid = :w, beta = :w, omega = :w, zeta = :w"},
		{"six names, the third repeated last", "SET zeta = :w, alpha = :w, mid = :w, beta = :w, omega = :w, mid = :w"},
		{"a target read by another action", "SET a = :w, b = a, b = :w"},
		{"l[0], b, l[0]", "SET l[0] = :w, b = :w, l[0] = :w"},
		{"conflict among three: a[0], b, a.b", "SET a[0] = :w, b = :w, a.b = :w"},
		{"conflict and overlap: a[0], a.b, a", "SET a[0] = :w, a.b = :w, a = :w"},
	}

	p.Note("=== UpdateItem")

	for _, u := range updates {
		q := r3Req{op: "UpdateItem", table: t, text: u.expr}
		if strings.Contains(u.expr, ":w") {
			q.values = Obj(":w", N("1"))
		}

		r3Send(p, 10, u.label+" ["+u.expr+"]", q)
	}

	p.Note("--- with an alias")
	r3Send(p, 10, "#n, x, #n [SET #n = :w, x = :w, #n = :w]",
		r3Req{op: "UpdateItem", table: t, text: "SET #n = :w, x = :w, #n = :w", names: Obj("#n", "a"), values: Obj(":w", N("1"))})
	r3Send(p, 10, "#n, x, a (alias and literal of one name) [SET #n = :w, x = :w, a = :w]",
		r3Req{op: "UpdateItem", table: t, text: "SET #n = :w, x = :w, a = :w", names: Obj("#n", "a"), values: Obj(":w", N("1"))})

	projections := []struct{ label, expr string }{
		{"[control] two paths", "a, a"},
		{"[control] two paths, one inside the other", "a.b, a"},
		{"[control] three paths, no overlap", "a, l, pk"},
		{"a, b, a", "a, b, a"},
		{"a, a, a", "a, a, a"},
		{"b, a, a", "b, a, a"},
		{"a, a, b", "a, a, b"},
		{"a, b, c, a", "a, b, c, a"},
		{"a, b, a, b (two pairs)", "a, b, a, b"},
		{"b, a, b, a (two pairs)", "b, a, b, a"},
		{"a, b, b, a (two pairs, nested)", "a, b, b, a"},
		{"a.b, c, a", "a.b, c, a"},
		{"a, c, a.b", "a, c, a.b"},
		{"a.b.c, a.b, a (three nested)", "a.b.c, a.b, a"},
		{"six names, the first repeated last", "zeta, alpha, mid, beta, omega, zeta"},
		{"six names, the third repeated last", "zeta, alpha, mid, beta, omega, mid"},
		{"conflict among three: a[0], b, a.b", "a[0], b, a.b"},
	}

	for _, op := range []string{"GetItem", "QueryProjection", "ScanProjection"} {
		p.Note("=== %s", op)

		for _, x := range projections {
			q := r3Req{op: op, table: t, text: x.expr}
			if op == "QueryProjection" {
				q.values = Obj(":p", S("a"))
			}

			r3Send(p, 10, x.label+" ["+x.expr+"]", q)
		}
	}
}

// ---- #242, #296: placeholder keys -------------------------------------------------------------

// Rules to separate on real DynamoDB for several unused keys: (A) all are listed; (B) only one
// is. And for the order of the listed or chosen key: (C) the wire order; (D) sorted; (E) a hash
// order (stable, neither of them); (F) varies between identical requests. The six names are those
// of the index order case, whose Java HashMap order is zeta, alpha, delta, mid, beta, omega.
func r3PlaceholderKeys(p *Probe) { //nolint:gocognit // one probe script, read top to bottom
	t := p.SimpleTable("", true)
	p.MustCall("PutItem", Obj("TableName", t, "Item", Obj("pk", S("a"), "sk", S("1"), "a", S("x"))))

	six := []string{"zeta", "alpha", "mid", "beta", "omega", "delta"}
	orders := []struct {
		label string
		keys  []string
	}{
		{"declared zeta..delta", six},
		{"reversed", r3Reversed(six)},
		{"sorted", []string{"alpha", "beta", "delta", "mid", "omega", "zeta"}},
	}

	names := func(keys []string, extra ...any) Raw {
		return Obj(append(r3Pairs(keys, func(k string) any { return "attr_" + strings.TrimPrefix(k, "#") }), extra...)...)
	}
	values := func(keys []string, extra ...any) Raw {
		return Obj(append(r3Pairs(keys, func(string) any { return S("x") }), extra...)...)
	}
	prefixed := func(prefix string, keys []string) []string {
		out := make([]string, len(keys))
		for i, k := range keys {
			out[i] = prefix + k
		}

		return out
	}

	ops := []struct{ op, text string }{
		{"Scan", "a = :v"},
		{"Query", "a = :v"},
		{"UpdateItem", "SET n = :v"},
	}

	base := func(op string) []any {
		if op == "Query" {
			return []any{":v", S("x"), ":p", S("a")}
		}

		return []any{":v", S("x")}
	}

	for _, o := range ops {
		p.Note("=== %s [%s]", o.op, o.text)
		req := func(n, v Raw) r3Req { return r3Req{op: o.op, table: t, text: o.text, names: n, values: v} }

		r3Send(p, 10, "[control] no problem", req("", Obj(base(o.op)...)))
		r3Send(p, 10, "[control] one unused name #zeta", req(Obj("#zeta", "z"), Obj(base(o.op)...)))
		r3Send(p, 10, "[control] one unused value :zeta", req("", Obj(append(base(o.op), ":zeta", S("x"))...)))

		for _, ord := range orders {
			r3Send(p, 10, "six unused names, "+ord.label, req(names(prefixed("#", ord.keys)), Obj(base(o.op)...)))
			r3Send(p, 10, "six unused values, "+ord.label, req("", values(prefixed(":", ord.keys), base(o.op)...)))
		}

		r3Send(p, 10, "two unused names #b, #a", req(Obj("#b", "x", "#a", "y"), Obj(base(o.op)...)))
		r3Send(p, 10, "two unused names #a, #b", req(Obj("#a", "x", "#b", "y"), Obj(base(o.op)...)))
		r3Send(p, 10, "unused name #u and unused value :u", req(Obj("#u", "x"), Obj(append(base(o.op), ":u", S("x"))...)))

		p.Note("--- keys that are not placeholders")
		r3Send(p, 10, "[control] one name key without #: bad", req(Obj("bad", "x"), Obj(base(o.op)...)))
		r3Send(p, 10, "[control] one value key without a colon: bad", req("", Obj(append(base(o.op), "bad", S("x"))...)))
		r3Send(p, 10, "name keys bad, worse", req(Obj("bad", "x", "worse", "y"), Obj(base(o.op)...)))
		r3Send(p, 10, "name keys worse, bad", req(Obj("worse", "y", "bad", "x"), Obj(base(o.op)...)))
		r3Send(p, 10, "value keys bad, worse", req("", Obj(append(base(o.op), "bad", S("x"), "worse", S("y"))...)))
		r3Send(p, 10, "value keys worse, bad", req("", Obj(append(base(o.op), "worse", S("y"), "bad", S("x"))...)))
		r3Send(p, 10, "six name keys without #, declared", req(names(six), Obj(base(o.op)...)))
		r3Send(p, 10, "six name keys without #, reversed", req(names(r3Reversed(six)), Obj(base(o.op)...)))
		r3Send(p, 10, "name key bad and value key bad", req(Obj("bad", "x"), Obj(append(base(o.op), "bad", S("x"))...)))
		r3Send(p, 10, "name key bad and unused name #u", req(Obj("bad", "x", "#u", "y"), Obj(base(o.op)...)))
		r3Send(p, 10, "unused name #u and name key bad", req(Obj("#u", "y", "bad", "x"), Obj(base(o.op)...)))
		r3Send(p, 10, "name key # alone", req(Obj("#", "x"), Obj(base(o.op)...)))
		r3Send(p, 10, "name key #a-b", req(Obj("#a-b", "x"), Obj(base(o.op)...)))
	}

	p.Note("=== undefined names and values in one text")

	undefined := []struct{ op, text string }{
		{"Scan", "#zeta = :v AND #alpha = :v"},
		{"Scan", "#alpha = :v AND #zeta = :v"},
		{"Scan", "a = :zeta AND b = :alpha"},
		{"Scan", "a = :alpha AND b = :zeta"},
		{"Scan", "#zeta = :zeta"},
		{"UpdateItem", "SET #zeta = :v, #alpha = :v"},
		{"UpdateItem", "SET #alpha = :v, #zeta = :v"},
		{"UpdateItem", "SET a = :zeta, b = :alpha"},
		{"UpdateItem", "SET a = :alpha, b = :zeta"},
	}

	for _, u := range undefined {
		q := r3Req{op: u.op, table: t, text: u.text}
		if strings.Contains(u.text, ":v") {
			q.values = Obj(":v", S("x"))
		}

		r3Send(p, 10, "["+u.text+"]", q)
	}

	// #296: two invalid numbers, one used by the update and one by the condition. The texts differ
	// (abc, abd) so the answer shows which one was reported.
	p.Note("=== #296: two invalid numbers in one values map, 20 repeats")

	two := func(first, second string) Raw {
		bad := map[string]Raw{":bad": N("abc"), ":cbad": N("abd")}

		return Obj(first, bad[first], second, bad[second])
	}

	for _, ord := range [][2]string{{":bad", ":cbad"}, {":cbad", ":bad"}} {
		label := fmt.Sprintf("wire order %s, %s", ord[0], ord[1])
		key := Obj("pk", S("a"), "sk", S("1"))

		p.Repeat(20, 0, "UpdateItem SET n = :bad, condition m = :cbad; "+label, "UpdateItem", Obj(
			"TableName", t, "Key", key, "UpdateExpression", "SET n = :bad", "ConditionExpression", "m = :cbad",
			"ExpressionAttributeValues", two(ord[0], ord[1])), r3Sum)
		p.Repeat(20, 0, "Scan filter a = :bad AND b = :cbad; "+label, "Scan", Obj(
			"TableName", t, "FilterExpression", "a = :bad AND b = :cbad",
			"ExpressionAttributeValues", two(ord[0], ord[1])), r3Sum)
	}

	p.Repeat(20, 0, "[control] only :bad", "Scan", Obj(
		"TableName", t, "FilterExpression", "a = :bad", "ExpressionAttributeValues", Obj(":bad", N("abc"))), r3Sum)
	p.Repeat(20, 0, "[control] only :cbad", "Scan", Obj(
		"TableName", t, "FilterExpression", "a = :cbad", "ExpressionAttributeValues", Obj(":cbad", N("abd"))), r3Sum)
}

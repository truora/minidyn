package main

import (
	"encoding/json"
	"fmt"
	"sort"
	"strings"
	"time"
)

// Round 2, group "write": questions 1-7 of the write brief for #224. Helpers of round 1
// (itemCreate, itemNote, clipTo, withVals, Obj and friends, szA) are reused.

func init() {
	register(
		Case{Name: "R2WriteUpdatedValues", Issue: "#218: shape of UPDATED_OLD / UPDATED_NEW on nested writes", Run: r2wUpdatedValues},
		Case{Name: "R2WriteNestedKeyItems", Issue: "#316: nested key paths on a table with items", Run: r2wNestedKeyItems},
		Case{Name: "R2WriteLegacy", Issue: "#156/#397: legacy parameters against their expression equivalents, on fresh items", Run: r2wLegacy},
		Case{Name: "R2WriteKeyWireOrder", Issue: "#305/#396: wire order of a key's invalid attributes, N partition key, 20 repeats", Run: r2wKeyWireOrder},
		Case{Name: "R2WriteNullBS", Issue: "#281: null member of a Binary Set against other attributes' problems, 10 repeats", Run: r2wNullBS},
		Case{Name: "R2WriteBackfillViolators", Issue: "#274: leaving the backfill-violator state", Slow: true, Run: r2wBackfillViolators},
		Case{Name: "R2WritePutIndexKey", Issue: "#274: index key violations through PutItem and TransactWriteItems Put", Run: r2wPutIndexKey},
	)
}

// r2wSummary is a comparable text of an answer: the error, or the body without capacity
// info and with Items in a fixed order.
func r2wSummary(r Resp) string {
	if !r.OK() {
		return r.Short()
	}

	m := map[string]any{}

	for k, v := range r.JSON {
		if k == "ConsumedCapacity" {
			continue
		}

		m[k] = v
	}

	if items, ok := m["Items"].([]any); ok {
		texts := make([]string, len(items))

		for i, it := range items {
			b, _ := json.Marshal(it)
			texts[i] = string(b)
		}

		sort.Strings(texts)
		m["Items"] = texts
	}

	b, _ := json.Marshal(m)

	return "200 " + string(b)
}

func r2wPKs(r Resp) []string {
	items, _ := r.JSON["Items"].([]any)
	out := []string{}

	for _, it := range items {
		m, _ := it.(map[string]any)
		pk, _ := m["pk"].(map[string]any)
		s, _ := pk["S"].(string)
		out = append(out, s)
	}

	sort.Strings(out)

	return out
}

// ---------------------------------------------------------------- 1

// r2wUpdatedValues: what UPDATED_OLD / UPDATED_NEW return for nested writes.
// Rules separated: (A) only the written leaf, wrapped in its top-level attribute (round 1);
// (B) the whole top-level attribute; (C) a leaf-only projection with list indexes compacted.
// ALL_NEW is the reference for the full item, so a (B) answer equals ALL_NEW's attribute.
// Order claims (list element order for l[2]/l[0]) get 10 repeats of an idempotent write.
func r2wUpdatedValues(p *Probe) {
	t := p.SimpleTable("", false)
	base := `{"pk":{"S":"a"},"n":{"N":"1"},"l":{"L":[{"N":"10"},{"N":"20"},{"N":"30"}]},` +
		`"m":{"M":{"a":{"M":{"b":{"N":"1"},"c":{"N":"2"}}},"d":{"N":"5"}}},"m2":{"M":{"d":{"N":"5"}}},` +
		`"s":{"NS":["1","2","3"]},"ss":{"SS":["a","b"]}}`
	key := `{"pk":{"S":"a"}}`

	p.Note("base item: %s", base)

	upd := func(expr, names, vals, rv string) Resp {
		body := fmt.Sprintf(`{"TableName":%q,"Key":%s,"UpdateExpression":%q,"ReturnValues":%q`, t, key, expr, rv)
		if names != "" {
			body += `,"ExpressionAttributeNames":` + names
		}

		return p.Call("UpdateItem", withVals(body, vals))
	}
	reset := func() { p.MustCall("PutItem", fmt.Sprintf(`{"TableName":%q,"Item":%s}`, t, base)) }

	n9 := `{"N":"9"}`
	cases := []struct{ expr, names, vals string }{
		{"SET l[2] = :a, l[0] = :b", "", `{":a":{"N":"99"},":b":{"N":"77"}}`},
		{"SET l[0] = :b, l[2] = :a", "", `{":a":{"N":"99"},":b":{"N":"77"}}`},
		{"SET m.a.b = :v", "", `{":v":` + n9 + `}`},
		{"SET l[10] = :v", "", `{":v":` + n9 + `}`},
		{"SET l = list_append(l, :v)", "", `{":v":{"L":[{"N":"40"},{"N":"50"}]}}`},
		{"REMOVE l[1]", "", ""},
		{"REMOVE l[0], l[2]", "", ""},
		{"SET m2.a = :v", "", `{":v":` + n9 + `}`},
		{"SET #a.#b = :v", `{"#a":"m","#b":"d"}`, `{":v":` + n9 + `}`},
		{"SET m.a.b = :v, m.a.c = :w", "", `{":v":` + n9 + `,":w":{"N":"8"}}`},
		{"SET m.a.b = :v, m.d = :w", "", `{":v":` + n9 + `,":w":{"N":"8"}}`},
		{"ADD s :ss", "", `{":ss":{"NS":["3","4"]}}`},
		{"DELETE s :ss", "", `{":ss":{"NS":["2","4"]}}`},
		{"ADD ss :sv", "", `{":sv":{"SS":["b","c"]}}`},
		{"DELETE ss :sv", "", `{":sv":{"SS":["b","c"]}}`},
		{"SET m.d = :same", "", `{":same":{"N":"5"}}`},
		{"SET n = :same", "", `{":same":{"N":"1"}}`},
		{"SET l[1] = :same", "", `{":same":{"N":"20"}}`},
		{"SET m.d = :same, m.a.b = :v", "", `{":same":{"N":"5"},":v":` + n9 + `}`},
		{"SET n = :v", "", `{":v":` + n9 + `}`},
	}

	for _, c := range cases {
		for _, rv := range []string{"UPDATED_OLD", "UPDATED_NEW", "ALL_NEW"} {
			reset()
			itemNote(p, fmt.Sprintf("%s %s [%s]", c.expr, c.names, rv), upd(c.expr, c.names, c.vals, rv))
		}
	}

	// order of the returned list elements: 10 repeats of an idempotent write, both orders of the
	// expression, so a fixed rule (index order) separates from expression order or randomness.
	for _, c := range cases[:2] {
		reset()
		p.Repeat(10, 0, "order "+c.expr+" UPDATED_NEW", "UpdateItem",
			withVals(fmt.Sprintf(`{"TableName":%q,"Key":%s,"UpdateExpression":%q,"ReturnValues":"UPDATED_NEW"`, t, key, c.expr), c.vals),
			r2wSummary)
	}
}

// ---------------------------------------------------------------- 2

func r2wWaitIndexCount(p *Probe, t, index string, want int) {
	for range 60 {
		r := p.Call("Scan", Obj("TableName", t, "IndexName", index))
		if r.OK() {
			if items, _ := r.JSON["Items"].([]any); len(items) == want {
				return
			}
		}

		time.Sleep(2 * time.Second)
	}

	p.Fatalf("index %s never showed %d items", index, want)
}

// r2wNestedKeyItems: round 1 probed an empty table. Here two items exist in the base table
// and in every index, and each shape has a control (a nested path on a non-key attribute,
// which must return the items, and a plain scalar condition on a key), so a 200 with
// ScannedCount 0 cannot be mistaken for "nothing was evaluated".
func r2wNestedKeyItems(p *Probe) {
	t := itemCreate(p, "ix", nil, "pk", "sk", []itemIx{
		{name: "ix1", hash: "h1", rng: "r1"},
		{name: "ix2", hash: "h2"},
		{name: "lsx", hash: "pk", rng: "l1", local: true},
	})

	for _, it := range []string{
		`{"pk":{"S":"p"},"sk":{"S":"1"},"h1":{"S":"p"},"r1":{"S":"r"},"h2":{"S":"p"},"l1":{"S":"l"},"x":{"M":{"x":{"S":"x"}}}}`,
		`{"pk":{"S":"q"},"sk":{"S":"1"},"h1":{"S":"p"},"r1":{"S":"s"},"h2":{"S":"q"},"l1":{"S":"m"},"x":{"M":{"x":{"S":"x"}}}}`,
	} {
		p.MustCall("PutItem", fmt.Sprintf(`{"TableName":%q,"Item":%s}`, t, it))
	}

	r2wWaitIndexCount(p, t, "ix1", 2)
	r2wWaitIndexCount(p, t, "ix2", 2)
	r2wWaitIndexCount(p, t, "lsx", 2)

	vals := func(filter string, extra string) string {
		var parts []string

		if strings.Contains(filter, ":v") {
			parts = append(parts, `":v":{"S":"x"}`)
		}

		if strings.Contains(filter, ":w") {
			parts = append(parts, `":w":{"S":"p"}`)
		}

		if extra != "" {
			parts = append(parts, strings.TrimPrefix(extra, ","))
		}

		return "{" + strings.Join(parts, ",") + "}"
	}
	scan := func(index, filter string) {
		body := fmt.Sprintf(`{"TableName":%q,"FilterExpression":%q,"ExpressionAttributeValues":%s`, t, filter, vals(filter, ""))
		label := "Scan base"

		if index != "" {
			body += fmt.Sprintf(`,"IndexName":%q`, index)
			label = "Scan " + index
		}

		r := p.Call("Scan", body+"}")
		itemNote(p, label+" filter ["+filter+"] (items in base=2)", r)
	}
	query := func(index, kce, filter string) {
		body := fmt.Sprintf(`{"TableName":%q,"KeyConditionExpression":%q,"FilterExpression":%q,"ExpressionAttributeValues":%s`,
			t, kce, filter, vals(filter, `,":p":{"S":"p"}`))
		label := "Query base"

		if index != "" {
			body += fmt.Sprintf(`,"IndexName":%q`, index)
			label = "Query " + index
		}

		itemNote(p, label+" ("+kce+") filter ["+filter+"]", p.Call("Query", body+"}"))
	}

	nested := []string{"h1.x = :v", "r1.x = :v", "h2.x = :v", "l1.x = :v", "pk.x = :v", "sk.x = :v", "h1.x = :v AND h2.x = :v", "h2.x = :v AND h1.x = :v"}
	controls := []string{"x.x = :v", "h1 = :w", "x.x = :v AND h1 = :w"}

	p.Note("=== base Scan")

	for _, f := range append(append([]string{"h1[0] = :v"}, nested...), controls...) {
		scan("", f)
	}

	for _, ix := range []string{"ix1", "ix2", "lsx"} {
		p.Note("=== Scan IndexName=%s", ix)

		for _, f := range append(append([]string{}, nested...), controls...) {
			scan(ix, f)
		}
	}

	p.Note("=== Query")

	for _, c := range []struct {
		index, kce string
		filters    []string
	}{
		{"", "pk = :p", []string{"h1.x = :v", "sk.x = :v", "pk.x = :v", "h1.x = :v AND sk.x = :v", "x.x = :v"}},
		{"ix1", "h1 = :p", []string{"h1.x = :v", "r1.x = :v", "pk.x = :v", "sk.x = :v", "h2.x = :v", "l1.x = :v", "x.x = :v"}},
		{"ix2", "h2 = :p", []string{"h2.x = :v", "h1.x = :v", "pk.x = :v", "sk.x = :v", "x.x = :v"}},
		{"lsx", "pk = :p", []string{"l1.x = :v", "pk.x = :v", "sk.x = :v", "h1.x = :v", "x.x = :v"}},
	} {
		for _, f := range c.filters {
			query(c.index, c.kce, f)
		}
	}
}

// ---------------------------------------------------------------- 3

// r2wLegacy: each legacy parameter against its expression twin, run on freshly reset items
// (a/1 Bulbasaur, a/2 Charmander) so no earlier probe can empty the result. Every pair is run
// legacy then expression, each preceded by a reset; the note says SAME or DIFFER and shows
// both summaries. For writes the item is read back (GetItem, consistent) so the effect
// is compared too. A "no" case of each pair separates "accepted and ignored" from "evaluated".
//
//nolint:gocognit // one probe script, read top to bottom
func r2wLegacy(p *Probe) {
	t := p.SimpleTable("", true)
	k1 := `{"pk":{"S":"a"},"sk":{"S":"1"}}`
	k9 := `{"pk":{"S":"a"},"sk":{"S":"9"}}`

	reset := func() {
		p.MustCall("PutItem", fmt.Sprintf(`{"TableName":%q,"Item":{"pk":{"S":"a"},"sk":{"S":"1"},"name":{"S":"Bulbasaur"},"type":{"S":"grass"},"n":{"N":"5"}}}`, t))
		p.MustCall("PutItem", fmt.Sprintf(`{"TableName":%q,"Item":{"pk":{"S":"a"},"sk":{"S":"2"},"name":{"S":"Charmander"},"type":{"S":"fire"},"n":{"N":"7"}}}`, t))
		p.MustCall("DeleteItem", fmt.Sprintf(`{"TableName":%q,"Key":%s}`, t, k9))
	}

	type op struct{ op, body string }

	pair := func(label string, legacy, expr op, stateKey string) {
		run := func(o op) string {
			reset()

			s := r2wSummary(p.Call(o.op, o.body))
			if stateKey != "" {
				s += " || item after: " + r2wSummary(p.Call("GetItem", fmt.Sprintf(`{"TableName":%q,"Key":%s,"ConsistentRead":true}`, t, stateKey)))
			}

			return s
		}
		ls, es := run(legacy), run(expr)

		verdict := "SAME"
		if ls != es {
			verdict = "DIFFER"
		}

		p.Note("%s: %s\n   legacy: %s\n   expr:   %s", label, verdict, clipTo(ls, 900), clipTo(es, 900))
	}

	eq := func(v string) string {
		return fmt.Sprintf(`{"ComparisonOperator":"EQ","AttributeValueList":[{"S":%q}]}`, v)
	}
	put := fmt.Sprintf(`{"TableName":%q,"Item":{"pk":{"S":"a"},"sk":{"S":"1"},"name":{"S":"Changed"}}`, t)
	// nm declares the aliases an expression uses (name and type are reserved words).
	nm := func(expr string) string {
		var parts []string

		if strings.Contains(expr, "#n") {
			parts = append(parts, `"#n":"name"`)
		}

		if strings.Contains(expr, "#t") {
			parts = append(parts, `"#t":"type"`)
		}

		if len(parts) == 0 {
			return ""
		}

		return `,"ExpressionAttributeNames":{` + strings.Join(parts, ",") + "}"
	}

	p.Note("=== Expected (PutItem, DeleteItem); item a/1 read back")

	for _, c := range []struct{ name, exp, cond, vals string }{
		{"match name = Bulbasaur", `{"name":{"Value":{"S":"Bulbasaur"}}}`, "#n = :v", `{":v":{"S":"Bulbasaur"}}`},
		{"no match name = Squirtle", `{"name":{"Value":{"S":"Squirtle"}}}`, "#n = :v", `{":v":{"S":"Squirtle"}}`},
		{"match EQ operator", `{"name":{"ComparisonOperator":"EQ","AttributeValueList":[{"S":"Bulbasaur"}]}}`, "#n = :v", `{":v":{"S":"Bulbasaur"}}`},
		{"no match NE operator on the value", `{"name":{"ComparisonOperator":"NE","AttributeValueList":[{"S":"Bulbasaur"}]}}`, "#n <> :v", `{":v":{"S":"Bulbasaur"}}`},
		{"match Exists false on zz", `{"zz":{"Exists":false}}`, "attribute_not_exists(zz)", ""},
		{"no match Exists false on name", `{"name":{"Exists":false}}`, "attribute_not_exists(#n)", ""},
	} {
		pair("PutItem Expected "+c.name,
			op{"PutItem", put + `,"Expected":` + c.exp + "}"},
			op{"PutItem", withVals(put+`,"ConditionExpression":`+fmt.Sprintf("%q", c.cond)+nm(c.cond), c.vals)}, k1)
		pair("DeleteItem Expected "+c.name,
			op{"DeleteItem", fmt.Sprintf(`{"TableName":%q,"Key":%s,"Expected":%s}`, t, k1, c.exp)},
			op{"DeleteItem", withVals(fmt.Sprintf(`{"TableName":%q,"Key":%s,"ConditionExpression":%q`, t, k1, c.cond)+nm(c.cond), c.vals)}, k1)
	}

	p.Note("=== QueryFilter (with KeyConditions)")

	for _, c := range []struct{ name, filter, expr, vals, cop string }{
		{"match name EQ Bulbasaur", `{"name":` + eq("Bulbasaur") + `}`, "#n = :v", `{":v":{"S":"Bulbasaur"}}`, ""},
		{"no match name EQ Squirtle", `{"name":` + eq("Squirtle") + `}`, "#n = :v", `{":v":{"S":"Squirtle"}}`, ""},
		{"OR two conditions (both items)", `{"name":` + eq("Bulbasaur") + `,"type":` + eq("fire") + `}`, "#n = :v OR #t = :w", `{":v":{"S":"Bulbasaur"},":w":{"S":"fire"}}`, "OR"},
		{"AND two conditions (none)", `{"name":` + eq("Bulbasaur") + `,"type":` + eq("fire") + `}`, "#n = :v AND #t = :w", `{":v":{"S":"Bulbasaur"},":w":{"S":"fire"}}`, "AND"},
	} {
		legacy := fmt.Sprintf(`{"TableName":%q,"KeyConditions":{"pk":%s},"QueryFilter":%s`, t, eq("a"), c.filter)
		if c.cop != "" {
			legacy += `,"ConditionalOperator":"` + c.cop + `"`
		}

		exprBody := fmt.Sprintf(`{"TableName":%q,"KeyConditionExpression":"pk = :p","FilterExpression":%q`, t, c.expr) + nm(c.expr)
		pair("Query QueryFilter "+c.name, op{"Query", legacy + "}"},
			op{"Query", exprBody + `,"ExpressionAttributeValues":` + strings.TrimSuffix(c.vals, "}") + `,":p":{"S":"a"}}}`}, "")
	}

	p.Note("=== ScanFilter")

	for _, c := range []struct{ name, filter, expr, vals, cop string }{
		{"match name EQ Bulbasaur", `{"name":` + eq("Bulbasaur") + `}`, "#n = :v", `{":v":{"S":"Bulbasaur"}}`, ""},
		{"no match name EQ Squirtle", `{"name":` + eq("Squirtle") + `}`, "#n = :v", `{":v":{"S":"Squirtle"}}`, ""},
		{"GT on n (a/2 only)", `{"n":{"ComparisonOperator":"GT","AttributeValueList":[{"N":"6"}]}}`, "n > :v", `{":v":{"N":"6"}}`, ""},
		{"OR two conditions (both items)", `{"name":` + eq("Bulbasaur") + `,"type":` + eq("fire") + `}`, "#n = :v OR #t = :w", `{":v":{"S":"Bulbasaur"},":w":{"S":"fire"}}`, "OR"},
		{"AND two conditions (none)", `{"name":` + eq("Bulbasaur") + `,"type":` + eq("fire") + `}`, "#n = :v AND #t = :w", `{":v":{"S":"Bulbasaur"},":w":{"S":"fire"}}`, "AND"},
	} {
		legacy := fmt.Sprintf(`{"TableName":%q,"ScanFilter":%s`, t, c.filter)
		if c.cop != "" {
			legacy += `,"ConditionalOperator":"` + c.cop + `"`
		}

		exprBody := fmt.Sprintf(`{"TableName":%q,"FilterExpression":%q%s,"ExpressionAttributeValues":%s}`, t, c.expr, nm(c.expr), c.vals)
		pair("Scan ScanFilter "+c.name, op{"Scan", legacy + "}"}, op{"Scan", exprBody}, "")
	}

	p.Note("=== KeyConditions")

	cond := func(operator string, vs ...string) string {
		parts := make([]string, len(vs))
		for i, v := range vs {
			parts[i] = fmt.Sprintf(`{"S":%q}`, v)
		}

		return fmt.Sprintf(`{"ComparisonOperator":%q,"AttributeValueList":[%s]}`, operator, strings.Join(parts, ","))
	}

	for _, c := range []struct{ name, kc, kce, vals string }{
		{"pk EQ a, sk EQ 1 (match)", `{"pk":` + eq("a") + `,"sk":` + eq("1") + `}`, "pk = :p AND sk = :s", `{":p":{"S":"a"},":s":{"S":"1"}}`},
		{"pk EQ a, sk EQ 9 (no match)", `{"pk":` + eq("a") + `,"sk":` + eq("9") + `}`, "pk = :p AND sk = :s", `{":p":{"S":"a"},":s":{"S":"9"}}`},
		{"pk EQ zz (no match)", `{"pk":` + eq("zz") + `}`, "pk = :p", `{":p":{"S":"zz"}}`},
		{"pk EQ a (both)", `{"pk":` + eq("a") + `}`, "pk = :p", `{":p":{"S":"a"}}`},
		{"pk EQ a, sk GT 1 (a/2)", `{"pk":` + eq("a") + `,"sk":` + cond("GT", "1") + `}`, "pk = :p AND sk > :s", `{":p":{"S":"a"},":s":{"S":"1"}}`},
		{"pk EQ a, sk BEGINS_WITH 2 (a/2)", `{"pk":` + eq("a") + `,"sk":` + cond("BEGINS_WITH", "2") + `}`, "pk = :p AND begins_with(sk, :s)", `{":p":{"S":"a"},":s":{"S":"2"}}`},
	} {
		pair("Query KeyConditions "+c.name,
			op{"Query", fmt.Sprintf(`{"TableName":%q,"KeyConditions":%s}`, t, c.kc)},
			op{"Query", fmt.Sprintf(`{"TableName":%q,"KeyConditionExpression":%q,"ExpressionAttributeValues":%s}`, t, c.kce, c.vals)}, "")
	}

	p.Note("=== AttributeUpdates (UpdateItem, ReturnValues ALL_NEW); item read back")

	upBody := func(key, extra string) string {
		return fmt.Sprintf(`{"TableName":%q,"Key":%s,"ReturnValues":"ALL_NEW"%s`, t, key, extra)
	}

	for _, c := range []struct{ name, key, legacy, expr, vals string }{
		{
			"PUT name, Expected matches", k1,
			`,"AttributeUpdates":{"name":{"Action":"PUT","Value":{"S":"Ivysaur"}}},"Expected":{"name":{"Value":{"S":"Bulbasaur"}}}}`,
			`,"UpdateExpression":"SET #n = :v","ConditionExpression":"#n = :o","ExpressionAttributeNames":{"#n":"name"}`, `{":v":{"S":"Ivysaur"},":o":{"S":"Bulbasaur"}}`,
		},
		{
			"PUT name, Expected does not match", k1,
			`,"AttributeUpdates":{"name":{"Action":"PUT","Value":{"S":"Ivysaur"}}},"Expected":{"name":{"Value":{"S":"Squirtle"}}}}`,
			`,"UpdateExpression":"SET #n = :v","ConditionExpression":"#n = :o","ExpressionAttributeNames":{"#n":"name"}`, `{":v":{"S":"Ivysaur"},":o":{"S":"Squirtle"}}`,
		},
		{
			"PUT name, no condition (match)", k1,
			`,"AttributeUpdates":{"name":{"Action":"PUT","Value":{"S":"Ivysaur"}}}}`,
			`,"UpdateExpression":"SET #n = :v","ExpressionAttributeNames":{"#n":"name"}`, `{":v":{"S":"Ivysaur"}}`,
		},
		{
			"ADD n 1 (existing number)", k1,
			`,"AttributeUpdates":{"n":{"Action":"ADD","Value":{"N":"1"}}}}`,
			`,"UpdateExpression":"ADD n :v"`, `{":v":{"N":"1"}}`,
		},
		{
			"DELETE type (no value: removes the attribute)", k1,
			`,"AttributeUpdates":{"type":{"Action":"DELETE"}}}`,
			`,"UpdateExpression":"REMOVE #t","ExpressionAttributeNames":{"#t":"type"}`, "",
		},
		{
			"PUT on a missing item (upsert)", k9,
			`,"AttributeUpdates":{"name":{"Action":"PUT","Value":{"S":"New"}}}}`,
			`,"UpdateExpression":"SET #n = :v","ExpressionAttributeNames":{"#n":"name"}`, `{":v":{"S":"New"}}`,
		},
		{
			"Expected Exists false on a missing item", k9,
			`,"AttributeUpdates":{"name":{"Action":"PUT","Value":{"S":"New"}}},"Expected":{"pk":{"Exists":false}}}`,
			`,"UpdateExpression":"SET #n = :v","ConditionExpression":"attribute_not_exists(pk)","ExpressionAttributeNames":{"#n":"name"}`, `{":v":{"S":"New"}}`,
		},
	} {
		pair("UpdateItem AttributeUpdates "+c.name,
			op{"UpdateItem", upBody(c.key, c.legacy)},
			op{"UpdateItem", withVals(upBody(c.key, c.expr), c.vals)}, c.key)
	}
}

// ---------------------------------------------------------------- 4

// r2wKeyWireOrder: #305 / #396 with a table whose partition key is N, so a bad number in the
// pk is a real key problem (round 1's "bad number in pk first" had pk = {"S":"a"}).
// Rules: (W) the wire order of the key's attributes decides which problem is reported;
// (T) a type of problem decides (e.g. number parsing before empty-set checks, or key schema
// before both), whatever the order; (R) random. Each pair of problems is sent in both wire
// orders, 20 repeats per order, to GetItem and BatchGetItem; controls send one problem
// alone. Wire order W predicts different answers for the two orders; T predicts the same.
func r2wKeyWireOrder(p *Probe) {
	tn := itemCreate(p, "n", map[string]string{"pk": "N", "sk": "N"}, "pk", "sk", nil)
	ts := p.SimpleTable("s", true)

	p.MustCall("PutItem", fmt.Sprintf(`{"TableName":%q,"Item":{"pk":{"N":"1"},"sk":{"N":"1"}}}`, tn))
	p.MustCall("PutItem", fmt.Sprintf(`{"TableName":%q,"Item":{"pk":{"S":"a"},"sk":{"S":"1"}}}`, ts))

	sum := func(r Resp) string { return clipTo(r.Short(), 170) }
	rep := func(table, label, key string) {
		p.Repeat(20, 0, "BatchGetItem "+label+" "+key, "BatchGetItem",
			fmt.Sprintf(`{"RequestItems":{%q:{"Keys":[%s]}}}`, table, key), sum)
		p.Repeat(20, 0, "GetItem "+label+" "+key, "GetItem",
			fmt.Sprintf(`{"TableName":%q,"Key":%s}`, table, key), sum)
	}

	bad, es, wrongS, wrongN := `{"N":"abc"}`, `{"SS":[]}`, `{"S":"a"}`, `{"N":"1"}`

	p.Note("=== #305: table pk N, sk N")

	for _, pr := range []struct{ name, pk, sk string }{
		{"BadNumberPk/EmptySetSk", bad, es},
		{"EmptySetPk/BadNumberSk", es, bad},
		{"WrongTypePk(S)/EmptySetSk", wrongS, es},
		{"WrongTypePk(S)/BadNumberSk", wrongS, bad},
		{"EmptySetPk/WrongTypeSk(S)", es, wrongS},
		{"BadNumberPk/WrongTypeSk(S)", bad, wrongS},
	} {
		rep(tn, pr.name+" pk-first", `{"pk":`+pr.pk+`,"sk":`+pr.sk+`}`)
		rep(tn, pr.name+" sk-first", `{"sk":`+pr.sk+`,"pk":`+pr.pk+`}`)
	}

	for _, c := range []struct{ name, key string }{
		{"control: only bad number in pk", `{"pk":` + bad + `,"sk":` + wrongN + `}`},
		{"control: only bad number in sk", `{"pk":` + wrongN + `,"sk":` + bad + `}`},
		{"control: only empty set in sk", `{"pk":` + wrongN + `,"sk":` + es + `}`},
		{"control: only empty set in pk", `{"pk":` + es + `,"sk":` + wrongN + `}`},
		{"control: only wrong type S in pk", `{"pk":` + wrongS + `,"sk":` + wrongN + `}`},
		{"control: only wrong type S in sk", `{"pk":` + wrongN + `,"sk":` + wrongS + `}`},
		{"control: valid key", `{"pk":` + wrongN + `,"sk":` + wrongN + `}`},
	} {
		rep(tn, c.name, c.key)
	}

	p.Note("=== #396: table pk S, sk S; empty attribute name and bad number in the Key map")

	const (
		emptyName = `"":{"S":"x"}`
		badNumber = `"n":{"N":"abc"}`
		keyPart   = `"pk":{"S":"a"},"sk":{"S":"1"}`
	)

	for _, c := range []struct{ name, key string }{
		{"EmptyName,BadNumber,key", `{` + emptyName + `,` + badNumber + `,` + keyPart + `}`},
		{"BadNumber,EmptyName,key", `{` + badNumber + `,` + emptyName + `,` + keyPart + `}`},
		{"key,BadNumber,EmptyName", `{` + keyPart + `,` + badNumber + `,` + emptyName + `}`},
		{"key,EmptyName,BadNumber", `{` + keyPart + `,` + emptyName + `,` + badNumber + `}`},
		{"control: only empty name", `{` + emptyName + `,` + keyPart + `}`},
		{"control: only bad number", `{` + badNumber + `,` + keyPart + `}`},
	} {
		rep(ts, c.name, c.key)
	}
}

// ---------------------------------------------------------------- 5

// r2wNullBS: a null member of a Binary Set against other problems of the same request.
// Rules: (W) wire order of attributes decides; (N) the null BS always wins (checked at
// deserialization); (O) the other problem always wins. A pair sent in both orders separates:
// W predicts different answers per order, N and O the same one each. 10 repeats each; every
// problem is also sent alone as the control that the problem fires at all.
func r2wNullBS(p *Probe) {
	t := itemCreate(p, "", map[string]string{"sk": "N"}, "pk", "sk", nil)

	sum := func(r Resp) string { return clipTo(r.Short(), 170) }
	nullBS, badN, emptySS, emptyBS := `{"BS":[null]}`, `{"N":"abc"}`, `{"SS":[]}`, `{"BS":[]}`
	head := `{"pk":{"S":"a"},"sk":{"N":"2"},`

	put := func(label string, attrs ...string) {
		p.Repeat(10, 0, "PutItem "+label, "PutItem",
			fmt.Sprintf(`{"TableName":%q,"Item":%s%s}}`, t, head, strings.Join(attrs, ",")), sum)
	}

	p.Note("=== PutItem, problems in two attributes x and y/z")

	put("x=nullBS then y=badNumber", `"x":`+nullBS, `"y":`+badN)
	put("y=badNumber then x=nullBS", `"y":`+badN, `"x":`+nullBS)
	put("x=nullBS then z=emptySS", `"x":`+nullBS, `"z":`+emptySS)
	put("z=emptySS then x=nullBS", `"z":`+emptySS, `"x":`+nullBS)
	put("x=nullBS then z=emptyBS", `"x":`+nullBS, `"z":`+emptyBS)
	put("z=emptyBS then x=nullBS", `"z":`+emptyBS, `"x":`+nullBS)
	put("control: y=badNumber then z=emptySS (no null BS)", `"y":`+badN, `"z":`+emptySS)
	put("control: z=emptySS then y=badNumber (no null BS)", `"z":`+emptySS, `"y":`+badN)
	put("control: only x=nullBS", `"x":`+nullBS)
	put("control: only y=badNumber", `"y":`+badN)
	put("control: only z=emptySS", `"z":`+emptySS)

	p.Note("=== UpdateItem, problems in two ExpressionAttributeValues (wire order of the values map)")

	upd := func(label, vals string) {
		p.Repeat(10, 0, "UpdateItem "+label, "UpdateItem",
			fmt.Sprintf(`{"TableName":%q,"Key":{"pk":{"S":"a"},"sk":{"N":"2"}},"UpdateExpression":"SET p = :a, q = :b","ExpressionAttributeValues":%s}`, t, vals), sum)
	}

	upd(":a=nullBS then :b=badNumber", `{":a":`+nullBS+`,":b":`+badN+`}`)
	upd(":b=badNumber then :a=nullBS", `{":b":`+badN+`,":a":`+nullBS+`}`)
	upd(":a=nullBS then :b=emptySS", `{":a":`+nullBS+`,":b":`+emptySS+`}`)
	upd(":b=emptySS then :a=nullBS", `{":b":`+emptySS+`,":a":`+nullBS+`}`)
	upd("control: :a=badNumber then :b=emptySS (no null BS)", `{":a":`+badN+`,":b":`+emptySS+`}`)
	upd("control: :b=emptySS then :a=badNumber (no null BS)", `{":b":`+emptySS+`,":a":`+badN+`}`)
}

// ---------------------------------------------------------------- 6

func r2wIndexIDs(p *Probe, t, index string) []string {
	r := p.Call("Scan", Obj("TableName", t, "IndexName", index))

	return r2wPKs(r)
}

func r2wWaitIDs(p *Probe, t, index string, want []string) []string {
	sort.Strings(want)

	var got []string

	for range 40 {
		got = r2wIndexIDs(p, t, index)
		if strings.Join(got, ",") == strings.Join(want, ",") {
			return got
		}

		time.Sleep(5 * time.Second)
	}

	p.Note("index %s did not reach the expected ids after 200 s: want %v got %v", index, want, got)

	return got
}

// r2wBackfillViolators: items whose key attribute h is too large (2049 bytes), the wrong type
// (N for an S key) or empty, exist before GSI by-h (h, S) is created by UpdateTable. For each
// kind there is one item per operation (fix, remove, put, delete, other), so no operation
// sees an item another one changed. "other" (SET of a non-key attribute) is the round-1
// control showing the state still rejects writes; the index is read afterwards, after waiting
// until it holds exactly the ids the successful writes predict.
//
//nolint:gocognit // one probe script, read top to bottom
func r2wBackfillViolators(p *Probe) {
	t := p.SimpleTable("", false)

	kinds := []struct {
		name string
		val  Raw
	}{{"over", S(szA(2049))}, {"wrong", N("5")}, {"empty", S("")}}
	ops := []string{"fix", "remove", "put", "delete", "other"}

	p.MustCall("PutItem", Obj("TableName", t, "Item", Obj("pk", S("ok"), "h", S("v-ok"), "v", S("orig"))))

	for _, k := range kinds {
		for _, o := range ops {
			p.MustCall("PutItem", Obj("TableName", t, "Item", Obj("pk", S(k.name+"-"+o), "h", k.val, "v", S("orig"))))
		}
	}

	r := p.Call("UpdateTable", Obj(
		"TableName", t,
		"AttributeDefinitions", Arr(Obj("AttributeName", "h", "AttributeType", "S")),
		"GlobalSecondaryIndexUpdates", Arr(Obj("Create", Obj(
			"IndexName", "by-h",
			"KeySchema", Arr(Obj("AttributeName", "h", "KeyType", "HASH")),
			"Projection", Obj("ProjectionType", "ALL"),
		))),
	))
	p.Note("UpdateTable create GSI by-h (h S) -> %s", r.Short())

	if !r.OK() {
		p.Fatalf("UpdateTable failed")
	}

	p.WaitActive(t, "by-h")

	ids := r2wWaitIDs(p, t, "by-h", []string{"ok"})
	p.Note("index by-h after backfill (expected only ok): %v", ids)

	expected := []string{"ok"}

	for _, k := range kinds {
		p.Note("=== kind %s", k.name)

		for _, o := range ops {
			id := k.name + "-" + o
			key := Obj("pk", S(id))

			var or Resp

			switch o {
			case "fix":
				or = p.Call("UpdateItem", Obj("TableName", t, "Key", key, "UpdateExpression", "SET h = :v",
					"ExpressionAttributeValues", Obj(":v", S("fixed-"+id)), "ReturnValues", "ALL_NEW"))
			case "remove":
				or = p.Call("UpdateItem", Obj("TableName", t, "Key", key, "UpdateExpression", "REMOVE h", "ReturnValues", "ALL_NEW"))
			case "put":
				or = p.Call("PutItem", Obj("TableName", t, "Item", Obj("pk", S(id), "h", S("put-"+id), "v", S("new"))))
			case "delete":
				or = p.Call("DeleteItem", Obj("TableName", t, "Key", key, "ReturnValues", "ALL_OLD"))
			case "other":
				or = p.Call("UpdateItem", Obj("TableName", t, "Key", key, "UpdateExpression", "SET v = :v",
					"ExpressionAttributeValues", Obj(":v", S("changed"))))
			}

			itemNote(p, fmt.Sprintf("%s %s", o, id), or)

			if or.OK() && (o == "fix" || o == "put") {
				expected = append(expected, id)
			}
		}
	}

	ids = r2wWaitIDs(p, t, "by-h", expected)
	p.Note("index by-h after the writes: want %v, got %v", expected, ids)

	r = p.Call("Scan", Obj("TableName", t, "ConsistentRead", true))
	items, _ := r.JSON["Items"].([]any)

	for _, it := range items {
		m, _ := it.(map[string]any)
		pk, _ := m["pk"].(map[string]any)
		h, hasH := m["h"].(map[string]any)

		desc := "h absent"

		if hasH {
			for typ, v := range h {
				desc = fmt.Sprintf("h type %s len %d", typ, len(fmt.Sprint(v)))
			}
		}

		p.Note("final base item %v: %s", pk["S"], desc)
	}

	itemNote(p, "Query by-h h = fixed-over-fix", p.Call("Query", Obj("TableName", t, "IndexName", "by-h", "KeyConditionExpression", "h = :h",
		"ExpressionAttributeValues", Obj(":h", S("fixed-over-fix")))))
}

// ---------------------------------------------------------------- 7

// r2wPutIndexKey: Put of an item whose index key breaks a limit or a type, directly and in
// TransactWriteItems. 3 repeats each. Controls: the same item with the key at the limit
// (must be 200), and a Put in a transaction that fails its condition (shape of a normal
// cancellation, to compare with a validation answer). A transaction pairing a valid Put with
// an invalid one shows whether the error is whole-request or a per-item reason.
func r2wPutIndexKey(p *Probe) {
	t := itemCreate(p, "", nil, "pk", "sk", []itemIx{
		{name: "by-g", hash: "g", rng: "gs"},
		{name: "by-l", hash: "pk", rng: "l", local: true},
	})

	sum := func(r Resp) string {
		s := clipTo(r.Short(), 200)
		if reasons, ok := r.JSON["CancellationReasons"]; ok {
			s += " | reasons: " + Pretty(reasons)
		}

		return s
	}

	valid := func(sk string) string {
		return fmt.Sprintf(`{"pk":{"S":"a"},"sk":{"S":%q},"g":{"S":"g1"},"gs":{"S":"x"},"l":{"S":"y"}}`, sk)
	}
	with := func(sk, attr, val string) string {
		item := valid(sk)

		return strings.Replace(item, fmt.Sprintf(`%q:{"S":%q}`, attr, map[string]string{"g": "g1", "gs": "x", "l": "y"}[attr]), fmt.Sprintf(`%q:%s`, attr, val), 1)
	}
	s := func(n int) string { return fmt.Sprintf(`{"S":%q}`, szA(n)) }

	type shape struct {
		label, item string
		ctl         bool
	}

	shapes := []shape{
		{"control valid item", valid("c0"), true},
		{"control LSI l 1024 bytes", with("c1", "l", s(1024)), true},
		{"LSI l 1025 bytes", with("s1", "l", s(1025)), false},
		{"control GSI gs 1024 bytes", with("c2", "gs", s(1024)), true},
		{"GSI gs 1025 bytes", with("s2", "gs", s(1025)), false},
		{"control GSI g 2048 bytes", with("c3", "g", s(2048)), true},
		{"GSI g 2049 bytes", with("s3", "g", s(2049)), false},
		{"GSI g wrong type N", with("s4", "g", `{"N":"5"}`), false},
		{"GSI gs wrong type N", with("s5", "gs", `{"N":"5"}`), false},
		{"LSI l wrong type N", with("s6", "l", `{"N":"5"}`), false},
		{"GSI g wrong type B", with("s7", "g", `{"B":"AQ=="}`), false},
	}

	for _, sh := range shapes {
		p.Repeat(3, 0, "PutItem "+sh.label, "PutItem", fmt.Sprintf(`{"TableName":%q,"Item":%s}`, t, sh.item), sum)
		p.Repeat(3, 0, "TransactWriteItems Put "+sh.label, "TransactWriteItems",
			fmt.Sprintf(`{"TransactItems":[{"Put":{"TableName":%q,"Item":%s}}]}`, t, sh.item), sum)

		if !sh.ctl {
			p.Repeat(3, 0, "TransactWriteItems [valid Put, invalid Put] "+sh.label, "TransactWriteItems",
				fmt.Sprintf(`{"TransactItems":[{"Put":{"TableName":%q,"Item":%s}},{"Put":{"TableName":%q,"Item":%s}}]}`, t, valid("v1"), t, sh.item), sum)
			p.Repeat(3, 0, "TransactWriteItems [invalid Put, valid Put] "+sh.label, "TransactWriteItems",
				fmt.Sprintf(`{"TransactItems":[{"Put":{"TableName":%q,"Item":%s}},{"Put":{"TableName":%q,"Item":%s}}]}`, t, sh.item, t, valid("v2")), sum)
		}
	}

	p.Repeat(3, 0, "control: TransactWriteItems Put failing condition (normal cancellation)", "TransactWriteItems",
		fmt.Sprintf(`{"TransactItems":[{"Put":{"TableName":%q,"Item":%s,"ConditionExpression":"attribute_exists(zzz)"}}]}`, t, valid("c9")), sum)

	r := p.Call("Scan", Obj("TableName", t, "ConsistentRead", true))
	sks := []string{}
	items, _ := r.JSON["Items"].([]any)

	for _, it := range items {
		m, _ := it.(map[string]any)
		sk, _ := m["sk"].(map[string]any)
		sks = append(sks, fmt.Sprint(sk["S"]))
	}

	sort.Strings(sks)
	p.Note("stored sks after all writes (only the controls c0 c1 c2 c3 should be there; s* and v* must be absent): %v", sks)
}

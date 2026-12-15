package main

import (
	"fmt"
	"regexp"
	"slices"
	"strings"
)

// Group "item": items 1-10 of the item brief for #224.

func init() {
	register(
		Case{Name: "ItemUpdatedValuesNested", Issue: "#218: UPDATED_OLD/UPDATED_NEW on nested writes", Run: itemUpdatedValuesNested},
		Case{Name: "ItemNumberText", Issue: "#259: number text, trailing zeros", Run: itemNumberText},
		Case{Name: "ItemIndexKeyTypes", Issue: "#213/#314 empty value of the wrong type in a key; LSI update of N/B under S", Run: itemIndexKeyTypes},
		Case{Name: "ItemNullBinarySet", Issue: "#281: null member in a Binary Set", Run: itemNullBinarySet},
		Case{Name: "ItemNestedKeyOrderA", Issue: "#316: nested key path order, one index of a kind", Run: itemNestedKeyOrderA},
		Case{Name: "ItemNestedKeyOrderDivergence", Issue: "#316: nested key path order, several indexes of a kind", Run: itemNestedKeyOrderDivergence},
		Case{Name: "ItemNestedKeyIndexRead", Issue: "#316: nested paths on index keys, reading an index", Run: itemNestedKeyIndexRead},
		Case{Name: "ItemKeyWireOrder", Issue: "#305/#396: order of a key's invalid attributes", Run: itemKeyWireOrder},
		Case{Name: "ItemHugeNumber", Issue: "#395: number past 10^2147483648", Run: itemHugeNumber},
		Case{Name: "ItemConvertReserved", Issue: "#338: CONVERT as attribute name", Run: itemConvertReserved},
		Case{Name: "ItemLegacyParams", Issue: "#156/#397: legacy parameters", Run: itemLegacyParams},
	)
}

// itemNote records an answer: the body of a success, or the status, type and message.
func itemNote(p *Probe, label string, r Resp) {
	switch {
	case r.OK():
		p.Note("%s -> 200 %s", label, clipTo(r.Raw, 700))
	default:
		s := r.Short()
		if r.Status >= 500 || r.Type == "" {
			s += " | raw: " + clipTo(r.Raw, 400)
		}

		if reasons, ok := r.JSON["CancellationReasons"]; ok {
			s += " | reasons: " + Pretty(reasons)
		}

		p.Note("%s -> %s", label, s)
	}
}

func clipTo(s string, n int) string {
	if len(s) > n {
		return s[:n] + "..."
	}

	return s
}

// itemTab is one index of itemCreate.
type itemIx struct {
	name, hash, rng string
	local           bool
}

// itemCreate creates a table keyed by hash (and rng when set) with the given indexes; every
// attribute is an S unless types says otherwise.
func itemCreate(p *Probe, suffix string, types map[string]string, hash, rng string, ixs []itemIx) string {
	name := p.TableName(suffix)

	var attrs []string

	seen := map[string]bool{}
	add := func(a string) {
		if seen[a] {
			return
		}

		seen[a] = true

		t := "S"
		if x, ok := types[a]; ok {
			t = x
		}

		attrs = append(attrs, fmt.Sprintf(`{"AttributeName":%q,"AttributeType":%q}`, a, t))
	}
	keySchema := func(h, r string) string {
		s := fmt.Sprintf(`[{"AttributeName":%q,"KeyType":"HASH"}`, h)
		if r != "" {
			s += fmt.Sprintf(`,{"AttributeName":%q,"KeyType":"RANGE"}`, r)
		}

		return s + "]"
	}

	add(hash)

	if rng != "" {
		add(rng)
	}

	var gsis, lsis []string

	for _, ix := range ixs {
		add(ix.hash)

		if ix.rng != "" {
			add(ix.rng)
		}

		elem := fmt.Sprintf(`{"IndexName":%q,"KeySchema":%s,"Projection":{"ProjectionType":"ALL"}}`, ix.name, keySchema(ix.hash, ix.rng))
		if ix.local {
			lsis = append(lsis, elem)
		} else {
			gsis = append(gsis, elem)
		}
	}

	body := fmt.Sprintf(`{"TableName":%q,"AttributeDefinitions":[%s],"KeySchema":%s,"BillingMode":"PAY_PER_REQUEST"`,
		name, strings.Join(attrs, ","), keySchema(hash, rng))

	if len(gsis) > 0 {
		body += `,"GlobalSecondaryIndexes":[` + strings.Join(gsis, ",") + `]`
	}

	if len(lsis) > 0 {
		body += `,"LocalSecondaryIndexes":[` + strings.Join(lsis, ",") + `]`
	}

	p.CreateTable(name, body+"}")

	return name
}

func withVals(body, vals string) string {
	if vals == "" {
		return body + "}"
	}

	return body + `,"ExpressionAttributeValues":` + vals + "}"
}

// ---------------------------------------------------------------- 1

func itemUpdatedValuesNested(p *Probe) {
	t := p.SimpleTable("", false)
	base := `{"pk":{"S":"a"},"m":{"M":{"a":{"N":"1"},"b":{"N":"2"}}},"l":{"L":[{"N":"1"},{"N":"2"},{"N":"3"}]}}`
	v9 := `{":v":{"N":"9"}}`
	one := `{":one":{"N":"1"}}`

	p.Note("item: %s", base)

	for _, c := range []struct{ expr, vals string }{
		{"SET m.a = :v", v9},
		{"SET l[1] = :v", v9},
		{"REMOVE m.b", ""},
		{"ADD m.n :one", one},
		{"ADD m.a :one", one},
		{"SET m.c = :v", v9},
		{"REMOVE l[2]", ""},
		{"SET m.a = :v, l[0] = :v", v9},
		{"SET m.a = :v, m.b = :v", v9},
	} {
		for _, rv := range []string{"UPDATED_OLD", "UPDATED_NEW", "ALL_NEW", "ALL_OLD"} {
			p.MustCall("PutItem", fmt.Sprintf(`{"TableName":%q,"Item":%s}`, t, base))

			r := p.Call("UpdateItem", withVals(fmt.Sprintf(`{"TableName":%q,"Key":{"pk":{"S":"a"}},"UpdateExpression":%q,"ReturnValues":%q`,
				t, c.expr, rv), c.vals))
			itemNote(p, fmt.Sprintf("%s [%s]", c.expr, rv), r)
		}
	}
}

// ---------------------------------------------------------------- 2

func itemNumberText(p *Probe) {
	t := p.SimpleTable("", false)
	key := `{"pk":{"S":"a"}}`

	get := func(label string) {
		r := p.Call("GetItem", fmt.Sprintf(`{"TableName":%q,"Key":%s,"ConsistentRead":true}`, t, key))
		itemNote(p, "  GetItem after "+label, r)
	}
	put := func(item string) {
		r := p.Call("PutItem", fmt.Sprintf(`{"TableName":%q,"Item":%s}`, t, item))
		if !r.OK() {
			itemNote(p, "PutItem "+item, r)
		}
	}
	update := func(base, expr, vals string) {
		put(base)

		r := p.Call("UpdateItem", withVals(fmt.Sprintf(`{"TableName":%q,"Key":%s,"UpdateExpression":%q,"ReturnValues":"UPDATED_NEW"`, t, key, expr), vals))
		itemNote(p, fmt.Sprintf("base %s | %s | %s", base, expr, vals), r)
		get(expr)
	}

	empty := `{"pk":{"S":"a"}}`

	update(empty, "SET n = :a + :b", `{":a":{"N":"1.1"},":b":{"N":"1.20"}}`)
	update(empty, "SET n = :a + :b", `{":a":{"N":"1.5"},":b":{"N":"-1.5"}}`)
	update(`{"pk":{"S":"a"},"n":{"N":"1.10"}}`, "ADD n :a", `{":a":{"N":"0.1"}}`)
	update(empty, "SET n = :a", `{":a":{"N":"1.50"}}`)
	update(`{"pk":{"S":"a"},"l":{"L":[{"N":"1.0"}]}}`, "SET c = l[0]", "")
	update(empty, "SET l = :l", `{":l":{"L":[{"N":"1.0"}]}}`)
	update(empty, "SET ns = :ns", `{":ns":{"NS":["1.50","2.0"]}}`)
	update(`{"pk":{"S":"a"},"ns":{"NS":["1.50"]}}`, "ADD ns :ns", `{":ns":{"NS":["3.10"]}}`)
	update(empty, "SET m = :m", `{":m":{"M":{"x":{"N":"2.50"}}}}`)
	update(empty, "SET n = :a", `{":a":{"N":"0.0"}}`)
	update(empty, "SET n = :a", `{":a":{"N":"00012.3400"}}`)
	update(empty, "SET n = :a", `{":a":{"N":"1E2"}}`)
	update(empty, "SET n = :a", `{":a":{"N":"-0"}}`)

	put(`{"pk":{"S":"a"},"n":{"N":"1.50"},"l":{"L":[{"N":"1.0"}]},"m":{"M":{"x":{"N":"2.50"}}},"ns":{"NS":["1.50"]}}`)
	get("PutItem n=1.50 l=[1.0] m={x:2.50} ns=[1.50]")
}

// ---------------------------------------------------------------- 3 and 10

func itemIndexKeyTypes(p *Probe) { //nolint:gocognit // one probe script, read top to bottom
	// T1: S keys, GSI by-g (g, gs), LSI by-l (pk, l), all S.
	t1 := itemCreate(p, "s", nil, "pk", "sk", []itemIx{
		{name: "by-g", hash: "g", rng: "gs"},
		{name: "by-l", hash: "pk", rng: "l", local: true},
	})
	// T2: pk N, sk B, GSI by-n (gn N, gb B), LSI by-lb (pk N, lb B).
	t2 := itemCreate(p, "nb", map[string]string{"pk": "N", "sk": "B", "gn": "N", "gb": "B", "lb": "B"}, "pk", "sk", []itemIx{
		{name: "by-n", hash: "gn", rng: "gb"},
		{name: "by-lb", hash: "pk", rng: "lb", local: true},
	})

	base1 := `{"pk":{"S":"a"},"sk":{"S":"1"}}`
	key1 := base1
	base2 := `{"pk":{"N":"1"},"sk":{"B":"AQ=="}}`
	key2 := base2

	item := func(base, attr, v string) string {
		switch attr {
		case "pk", "sk":
			if base == base1 {
				if attr == "pk" {
					return fmt.Sprintf(`{"pk":%s,"sk":{"S":"1"}}`, v)
				}

				return fmt.Sprintf(`{"pk":{"S":"a"},"sk":%s}`, v)
			}

			if attr == "pk" {
				return fmt.Sprintf(`{"pk":%s,"sk":{"B":"AQ=="}}`, v)
			}

			return fmt.Sprintf(`{"pk":{"N":"1"},"sk":%s}`, v)
		}

		return strings.TrimSuffix(base, "}") + fmt.Sprintf(`,%q:%s}`, attr, v)
	}

	reset := func(table, base string) {
		p.Call("PutItem", fmt.Sprintf(`{"TableName":%q,"Item":%s}`, table, base))
	}

	run := func(table, base, key, attr, v string, updates bool) {
		label := fmt.Sprintf("%s %s=%s", tableKind(table, t1), attr, v)
		// The item key of the base is the pk/sk of the base; a put of pk/sk replaces them.
		it := item(base, attr, v)

		itemNote(p, "PutItem "+label, p.Call("PutItem", fmt.Sprintf(`{"TableName":%q,"Item":%s}`, table, it)))
		itemNote(p, "TransactWrite Put "+label, p.Call("TransactWriteItems",
			fmt.Sprintf(`{"TransactItems":[{"Put":{"TableName":%q,"Item":%s}}]}`, table, it)))
		itemNote(p, "BatchWriteItem Put "+label, p.Call("BatchWriteItem",
			fmt.Sprintf(`{"RequestItems":{%q:[{"PutRequest":{"Item":%s}}]}}`, table, it)))

		if !updates {
			return
		}

		reset(table, base)

		vals := fmt.Sprintf(`{":v":%s}`, v)
		expr := "SET " + attr + " = :v"

		itemNote(p, "UpdateItem "+label, p.Call("UpdateItem",
			withVals(fmt.Sprintf(`{"TableName":%q,"Key":%s,"UpdateExpression":%q`, table, key, expr), vals)))
		reset(table, base)
		itemNote(p, "TransactWrite Update "+label, p.Call("TransactWriteItems",
			fmt.Sprintf(`{"TransactItems":[{"Update":{"TableName":%q,"Key":%s,"UpdateExpression":%q,"ExpressionAttributeValues":%s}}]}`, table, key, expr, vals)))
		reset(table, base)
	}

	reset(t1, base1)
	reset(t2, base2)

	p.Note("=== item 3: empty value of the wrong type in a key; T1 = S keys (pk, sk, GSI g/gs, LSI l), T2 = pk N, sk B, GSI gn N / gb B, LSI lb B")

	for _, attr := range []string{"pk", "sk", "g", "gs", "l"} {
		run(t1, base1, key1, attr, `{"B":""}`, attr != "pk" && attr != "sk")
	}

	for _, attr := range []string{"pk", "sk", "g", "gs", "l"} {
		run(t1, base1, key1, attr, `{"S":""}`, false)
	}

	for _, attr := range []string{"pk", "sk", "gn", "gb", "lb"} {
		run(t2, base2, key2, attr, `{"S":""}`, attr != "pk" && attr != "sk")
	}

	for _, attr := range []string{"pk", "sk", "gn", "gb", "lb"} {
		run(t2, base2, key2, attr, `{"B":""}`, false)
	}

	// T1 update with an empty N? not valid JSON; an empty S into the S index keys, for reference
	for _, attr := range []string{"g", "gs", "l"} {
		reset(t1, base1)
		vals := `{":v":{"S":""}}`
		itemNote(p, "UpdateItem T1 "+attr+"={S:\"\"} (S index key, reference)", p.Call("UpdateItem",
			withVals(fmt.Sprintf(`{"TableName":%q,"Key":%s,"UpdateExpression":%q`, t1, key1, "SET "+attr+" = :v"), vals)))
	}

	p.Note("=== item 10: UpdateItem of an LSI key to N or B under an S key (T1 by-l, l is S)")

	for _, v := range []string{`{"N":"1"}`, `{"B":"AQ=="}`} {
		for _, attr := range []string{"l", "g", "gs"} {
			reset(t1, base1)

			vals := fmt.Sprintf(`{":v":%s}`, v)
			expr := "SET " + attr + " = :v"

			itemNote(p, fmt.Sprintf("UpdateItem T1 %s=%s", attr, v), p.Call("UpdateItem",
				withVals(fmt.Sprintf(`{"TableName":%q,"Key":%s,"UpdateExpression":%q,"ReturnValues":"ALL_NEW"`, t1, key1, expr), vals)))
			itemNote(p, "  GetItem after", p.Call("GetItem", fmt.Sprintf(`{"TableName":%q,"Key":%s,"ConsistentRead":true}`, t1, key1)))

			reset(t1, base1)
			itemNote(p, fmt.Sprintf("TransactWrite Update T1 %s=%s", attr, v), p.Call("TransactWriteItems",
				fmt.Sprintf(`{"TransactItems":[{"Update":{"TableName":%q,"Key":%s,"UpdateExpression":%q,"ExpressionAttributeValues":%s}}]}`, t1, key1, expr, vals)))
			itemNote(p, "  GetItem after", p.Call("GetItem", fmt.Sprintf(`{"TableName":%q,"Key":%s,"ConsistentRead":true}`, t1, key1)))
		}

		// reference: Put of the same value
		itemNote(p, fmt.Sprintf("PutItem T1 l=%s (reference)", v), p.Call("PutItem",
			fmt.Sprintf(`{"TableName":%q,"Item":%s}`, t1, item(base1, "l", v))))
	}

	// Scan of the LSI to see whether a stored item shows up (only meaningful if an update was accepted).
	itemNote(p, "Query by-l pk=a (after the updates above)", p.Call("Query",
		fmt.Sprintf(`{"TableName":%q,"IndexName":"by-l","KeyConditionExpression":"pk = :p","ExpressionAttributeValues":{":p":{"S":"a"}}}`, t1)))
}

func tableKind(table, t1 string) string {
	if table == t1 {
		return "T1"
	}

	return "T2"
}

// ---------------------------------------------------------------- 4

func itemNullBinarySet(p *Probe) {
	t := itemCreate(p, "", map[string]string{"sk": "N"}, "pk", "sk", nil)
	p.MustCall("PutItem", fmt.Sprintf(`{"TableName":%q,"Item":{"pk":{"S":"a"},"sk":{"N":"1"}}}`, t))

	const key = `{"pk":{"S":"a"},"sk":{"N":"2"}}`

	bsNull := `{"BS":[null]}`
	vals := []struct{ name, v string }{
		{"BS/null", bsNull},
		{"BS/inList", `{"L":[{"N":"1"},` + bsNull + `]}`},
		{"BS/inMap", `{"M":{"a":` + bsNull + `}}`},
		{"BS/deep", `{"L":[{"M":{"a":{"L":[` + bsNull + `]}}}]}`},
		{"BS/nullThenValid", `{"BS":[null,"YQ=="]}`},
		{"BS/validThenNull", `{"BS":["YQ==",null]}`},
		{"BS/twoNulls", `{"BS":[null,null]}`},
		{"BS/dupThenNull", `{"BS":["YQ==","YQ==",null]}`},
		{"BS/nullThenDup", `{"BS":[null,"YQ==","YQ=="]}`},
		{"BS/emptyMemberThenNull", `{"BS":["",null]}`},
		{"list/nullBSThenBadNumber", `{"L":[` + bsNull + `,{"N":"abc"}]}`},
		{"list/badNumberThenNullBS", `{"L":[{"N":"abc"},` + bsNull + `]}`},
		{"list/nullBSThenEmptyBS", `{"L":[` + bsNull + `,{"BS":[]}]}`},
		{"list/emptyBSThenNullBS", `{"L":[{"BS":[]},` + bsNull + `]}`},
		{"list/emptySSThenNullBS", `{"L":[{"SS":[]},` + bsNull + `]}`},
		{"list/nullBSThenEmptySS", `{"L":[` + bsNull + `,{"SS":[]}]}`},
		{"list/dupBSThenNullBS", `{"L":[{"BS":["YQ==","YQ=="]},` + bsNull + `]}`},
		{"list/nullBSThenDupBS", `{"L":[` + bsNull + `,{"BS":["YQ==","YQ=="]}]}`},
		{"list/dupSSThenNullBS", `{"L":[{"SS":["a","a"]},` + bsNull + `]}`},
		{"list/nullBSThenDupSS", `{"L":[` + bsNull + `,{"SS":["a","a"]}]}`},
		{"list/nullSSThenNullBS", `{"L":[{"SS":[null]},` + bsNull + `]}`},
		{"list/nullBSThenNullSS", `{"L":[` + bsNull + `,{"SS":[null]}]}`},
		{"list/nullNSThenNullBS", `{"L":[{"NS":[null]},` + bsNull + `]}`},
		{"list/nullBSThenNullNS", `{"L":[` + bsNull + `,{"NS":[null]}]}`},
		// references
		{"SS/null", `{"SS":[null]}`},
		{"NS/null", `{"NS":[null]}`},
		{"SS/nullThenValid", `{"SS":[null,"a"]}`},
		{"NS/nullThenValid", `{"NS":[null,"1"]}`},
		{"list/nullSSThenBadNumber", `{"L":[{"SS":[null]},{"N":"abc"}]}`},
		{"list/badNumberThenNullSS", `{"L":[{"N":"abc"},{"SS":[null]}]}`},
		{"list/nullNSThenBadNumber", `{"L":[{"NS":[null]},{"N":"abc"}]}`},
		{"list/badNumberThenNullNS", `{"L":[{"N":"abc"},{"NS":[null]}]}`},
	}

	ops := []struct {
		name string
		body func(v string) (string, string) // op, body
	}{
		{"PutItem item", func(v string) (string, string) {
			return "PutItem", fmt.Sprintf(`{"TableName":%q,"Item":{"pk":{"S":"a"},"sk":{"N":"2"},"x":%s}}`, t, v)
		}},
		{"PutItem EAV", func(v string) (string, string) {
			return "PutItem", fmt.Sprintf(`{"TableName":%q,"Item":{"pk":{"S":"a"},"sk":{"N":"2"}},"ConditionExpression":"attribute_not_exists(zz) OR x = :v","ExpressionAttributeValues":{":v":%s}}`, t, v)
		}},
		{"UpdateItem EAV", func(v string) (string, string) {
			return "UpdateItem", fmt.Sprintf(`{"TableName":%q,"Key":%s,"UpdateExpression":"SET x = :v","ExpressionAttributeValues":{":v":%s}}`, t, key, v)
		}},
		{"DeleteItem EAV", func(v string) (string, string) {
			return "DeleteItem", fmt.Sprintf(`{"TableName":%q,"Key":%s,"ConditionExpression":"x = :v","ExpressionAttributeValues":{":v":%s}}`, t, key, v)
		}},
		{"Query EAV", func(v string) (string, string) {
			return "Query", fmt.Sprintf(`{"TableName":%q,"KeyConditionExpression":"pk = :p","FilterExpression":"x = :v","ExpressionAttributeValues":{":p":{"S":"a"},":v":%s}}`, t, v)
		}},
		{"Scan EAV", func(v string) (string, string) {
			return "Scan", fmt.Sprintf(`{"TableName":%q,"FilterExpression":"x = :v","ExpressionAttributeValues":{":v":%s}}`, t, v)
		}},
		{"BatchWriteItem", func(v string) (string, string) {
			return "BatchWriteItem", fmt.Sprintf(`{"RequestItems":{%q:[{"PutRequest":{"Item":{"pk":{"S":"a"},"sk":{"N":"2"},"x":%s}}}]}}`, t, v)
		}},
		{"TransactWrite Put", func(v string) (string, string) {
			return "TransactWriteItems", fmt.Sprintf(`{"TransactItems":[{"Put":{"TableName":%q,"Item":{"pk":{"S":"a"},"sk":{"N":"2"},"x":%s}}}]}`, t, v)
		}},
		{"TransactWrite Update EAV", func(v string) (string, string) {
			return "TransactWriteItems", fmt.Sprintf(`{"TransactItems":[{"Update":{"TableName":%q,"Key":%s,"UpdateExpression":"SET x = :v","ExpressionAttributeValues":{":v":%s}}}]}`, t, key, v)
		}},
	}

	for _, o := range ops {
		for _, v := range vals {
			op, body := o.body(v.v)
			r := p.Call(op, body)
			itemNote(p, o.name+" "+v.name, r)

			if r.OK() {
				p.Call("DeleteItem", fmt.Sprintf(`{"TableName":%q,"Key":%s}`, t, key))
			}
		}
	}

	// Does the null come before every other check (missing table, missing key, bad parameters)?
	missing := p.TableName("missing")
	bad := `{"pk":{"S":"a"},"sk":{"N":"2"},"x":` + bsNull + `}`

	itemNote(p, "PutItem missing table, BS null", p.Call("PutItem", fmt.Sprintf(`{"TableName":%q,"Item":%s}`, missing, bad)))
	itemNote(p, "PutItem missing table, no problem (control)", p.Call("PutItem", fmt.Sprintf(`{"TableName":%q,"Item":{"pk":{"S":"a"},"sk":{"N":"2"}}}`, missing)))
	itemNote(p, "PutItem missing table, bad number then BS null", p.Call("PutItem",
		fmt.Sprintf(`{"TableName":%q,"Item":{"pk":{"S":"a"},"sk":{"N":"2"},"y":{"N":"abc"},"x":%s}}`, missing, bsNull)))
	itemNote(p, "PutItem missing table, BS null then bad number", p.Call("PutItem",
		fmt.Sprintf(`{"TableName":%q,"Item":{"pk":{"S":"a"},"sk":{"N":"2"},"x":%s,"y":{"N":"abc"}}}`, missing, bsNull)))
	itemNote(p, "PutItem existing table, bad number then BS null", p.Call("PutItem",
		fmt.Sprintf(`{"TableName":%q,"Item":{"pk":{"S":"a"},"sk":{"N":"2"},"y":{"N":"abc"},"x":%s}}`, t, bsNull)))
	itemNote(p, "PutItem existing table, BS null then bad number", p.Call("PutItem",
		fmt.Sprintf(`{"TableName":%q,"Item":{"pk":{"S":"a"},"sk":{"N":"2"},"x":%s,"y":{"N":"abc"}}}`, t, bsNull)))
	itemNote(p, "PutItem missing key attr + BS null", p.Call("PutItem",
		fmt.Sprintf(`{"TableName":%q,"Item":{"pk":{"S":"a"},"x":%s}}`, t, bsNull)))
	itemNote(p, "PutItem wrong key type + BS null", p.Call("PutItem",
		fmt.Sprintf(`{"TableName":%q,"Item":{"pk":{"N":"1"},"sk":{"N":"2"},"x":%s}}`, t, bsNull)))
	itemNote(p, "PutItem ReturnValues FOO + BS null", p.Call("PutItem",
		fmt.Sprintf(`{"TableName":%q,"Item":%s,"ReturnValues":"FOO"}`, t, bad)))
	itemNote(p, "PutItem bad ConditionExpression + BS null", p.Call("PutItem",
		fmt.Sprintf(`{"TableName":%q,"Item":%s,"ConditionExpression":"((("}`, t, bad)))
	itemNote(p, "PutItem item size over 400KB? skipped; empty BS then BS null in one item", p.Call("PutItem",
		fmt.Sprintf(`{"TableName":%q,"Item":{"pk":{"S":"a"},"sk":{"N":"2"},"y":{"BS":[]},"x":%s}}`, t, bsNull)))
	itemNote(p, "PutItem BS null then empty BS in one item", p.Call("PutItem",
		fmt.Sprintf(`{"TableName":%q,"Item":{"pk":{"S":"a"},"sk":{"N":"2"},"x":%s,"y":{"BS":[]}}}`, t, bsNull)))
	itemNote(p, "PutItem dup BS then BS null in one item", p.Call("PutItem",
		fmt.Sprintf(`{"TableName":%q,"Item":{"pk":{"S":"a"},"sk":{"N":"2"},"y":{"BS":["YQ==","YQ=="]},"x":%s}}`, t, bsNull)))
	itemNote(p, "PutItem BS null then dup BS in one item", p.Call("PutItem",
		fmt.Sprintf(`{"TableName":%q,"Item":{"pk":{"S":"a"},"sk":{"N":"2"},"x":%s,"y":{"BS":["YQ==","YQ=="]}}}`, t, bsNull)))
	itemNote(p, "BatchGetItem key BS null in sk, bad number in pk", p.Call("BatchGetItem",
		fmt.Sprintf(`{"RequestItems":{%q:{"Keys":[{"pk":{"N":"abc"},"sk":%s}]}}}`, t, bsNull)))
	itemNote(p, "BatchGetItem key bad number in pk first, BS null in sk (wire order)", p.Call("BatchGetItem",
		fmt.Sprintf(`{"RequestItems":{%q:{"Keys":[{"pk":{"S":"a"},"sk":%s}]}}}`, t, bsNull)))
	itemNote(p, "GetItem key BS null in sk", p.Call("GetItem", fmt.Sprintf(`{"TableName":%q,"Key":{"pk":{"S":"a"},"sk":%s}}`, t, bsNull)))
}

// ---------------------------------------------------------------- 5

var itemNestedNamed = regexp.MustCompile(`(?:Key|IndexKey): (\w+)`)

func itemNestedOrder(p *Probe, table string, attrs []string, scan bool) []string {
	remaining := slices.Clone(attrs)

	var order []string

	for len(remaining) > 0 {
		parts := make([]string, len(remaining))
		for i, a := range remaining {
			parts[i] = a + ".x = :v"
		}

		filter := strings.Join(parts, " AND ")

		var r Resp

		if scan {
			r = p.Call("Scan", fmt.Sprintf(`{"TableName":%q,"FilterExpression":%q,"ExpressionAttributeValues":{":v":{"S":"x"}}}`, table, filter))
		} else {
			r = p.Call("Query", fmt.Sprintf(`{"TableName":%q,"KeyConditionExpression":"pk = :p","FilterExpression":%q,"ExpressionAttributeValues":{":p":{"S":"p"},":v":{"S":"x"}}}`, table, filter))
		}

		m := itemNestedNamed.FindStringSubmatch(r.Message)
		if m == nil || !strings.Contains(r.Message, "must be scalars") {
			return append(order, "?"+r.Short())
		}

		order = append(order, m[1])
		remaining = slices.DeleteFunc(remaining, func(a string) bool { return a == m[1] })
	}

	return order
}

func itemNestedTables(p *Probe, names []string, tables map[string][]itemIx) { //nolint:gocognit // one probe script, read top to bottom
	for _, name := range names {
		ixs := tables[name]
		t := itemCreate(p, name, nil, "pk", "sk", ixs)
		attrs := []string{"pk", "sk"}

		for _, ix := range ixs {
			for _, a := range []string{ix.hash, ix.rng} {
				if a != "" && !slices.Contains(attrs, a) {
					attrs = append(attrs, a)
				}
			}
		}

		var decl []string

		for _, ix := range ixs {
			kind := "GSI"
			if ix.local {
				kind = "LSI"
			}

			decl = append(decl, fmt.Sprintf("%s %s(%s/%s)", kind, ix.name, ix.hash, ix.rng))
		}

		p.Note("table %s declared: %s", name, strings.Join(decl, ", "))

		for _, scan := range []bool{true, false} {
			var orders []string

			for rep := 1; rep <= 3; rep++ {
				o := strings.Join(itemNestedOrder(p, t, attrs, scan), " / ")

				orders = append(orders, o)
			}

			stable := orders[0] == orders[1] && orders[1] == orders[2]
			p.Note("%s scan=%v: %s (stable over 3 runs: %v)", name, scan, orders[0], stable)

			if !stable {
				p.Note("  runs: %s | %s | %s", orders[0], orders[1], orders[2])
			}
		}
	}
}

func itemNestedKeyOrderA(p *Probe) {
	itemNestedTables(p, []string{"nkgsi", "nkgsirange", "nklsi", "nklsigsi", "nkkinds", "nkkindsrev"}, map[string][]itemIx{
		"nkgsi":      {{name: "ix1", hash: "h1"}},
		"nkgsirange": {{name: "ix1", hash: "h1", rng: "r1"}},
		"nklsi":      {{name: "ix1", hash: "pk", rng: "l1", local: true}},
		"nklsigsi":   {{name: "ix1", hash: "h1"}, {name: "ix2", hash: "pk", rng: "l1", local: true}},
		"nkkinds":    {{name: "aaa", hash: "h1", rng: "r1"}, {name: "zzz", hash: "pk", rng: "l1", local: true}},
		"nkkindsrev": {{name: "zzz", hash: "h1", rng: "r1"}, {name: "aaa", hash: "pk", rng: "l1", local: true}},
	})
	p.Note("README: Local and minidyn agree here: pk / sk / LSI keys / GSI keys, hash before range")
}

func itemNestedKeyOrderDivergence(p *Probe) {
	tables := map[string][]itemIx{
		"nkgsiabc":    {{name: "ix1", hash: "h1"}, {name: "ix3", hash: "h3"}, {name: "ix2", hash: "h2"}},
		"nkgsicba":    {{name: "ix2", hash: "h2"}, {name: "ix3", hash: "h3"}, {name: "ix1", hash: "h1"}},
		"nkgsiab":     {{name: "idxA", hash: "h1"}, {name: "idxB", hash: "h2"}},
		"nkgsiba":     {{name: "idxB", hash: "h2"}, {name: "idxA", hash: "h1"}},
		"nkgsirange2": {{name: "ix1", hash: "h1", rng: "r1"}, {name: "ix2", hash: "h2", rng: "r2"}},
		"nkmixed": {
			{name: "ix3", hash: "h3", rng: "r3"},
			{name: "ix1", hash: "pk", rng: "l1", local: true},
			{name: "ix2", hash: "pk", rng: "l2", local: true},
		},
		"nktie":  {{name: "BBBB", hash: "h1"}, {name: "AaBB", hash: "h2"}, {name: "AaAa", hash: "h3"}},
		"nktie2": {{name: "AaAa", hash: "h1"}, {name: "BBBB", hash: "h2"}, {name: "AaBB", hash: "h3"}},
		"nkmany": {
			{name: "BABA", hash: "h1"},
			{name: "aBAaBAa", hash: "h2"},
			{name: "baBBBB", hash: "h3"},
			{name: "AbABbAA", hash: "h4"},
			{name: "abbBbb", hash: "h5"},
			{name: "abBAaa", hash: "h6"},
			{name: "aaAa", hash: "h7"},
			{name: "abAAb", hash: "h8"},
			{name: "BAba", hash: "h9"},
			{name: "AbaAbb", hash: "h10"},
			{name: "aBAABBa", hash: "h11"},
			{name: "aaBaab", hash: "h12"},
			{name: "BbAbA", hash: "h13"},
		},
		"nklocal": {
			{name: "aaBB", hash: "pk", rng: "l1", local: true},
			{name: "aaAab", hash: "pk", rng: "l2", local: true},
			{name: "ix1", hash: "h1"},
		},
	}

	itemNestedTables(p, []string{"nkgsiab", "nkgsiabc", "nkgsiba", "nkgsicba", "nkgsirange2", "nklocal", "nkmany", "nkmixed", "nktie", "nktie2"}, tables)

	p.Note("README minidyn / Local: nkgsiab pk/sk/h1/h2 | pk/sk/h2/h1; nkgsiabc h1/h2/h3 | h2/h1/h3; nkgsiba h1/h2 | h2/h1; nkgsicba h1/h2/h3 | h2/h1/h3; nkgsirange2 h1/r1/h2/r2 | h2/r2/h1/r1; nklocal l2/l1/h1 both; nkmany minidyn h4/h10/h1/h9/h13/h11/h2/h7/h12/h8/h6/h5/h3 | Local h1/h9/h4/h8/h6/h7/h11/h3/h13/h5/h2/h10/h12; nkmixed l1/l2/h3/r3 | l2/l1/h3/r3; nktie h3/h2/h1 | h1/h2/h3; nktie2 h1/h3/h2 | h1/h2/h3")
}

// itemNestedKeyIndexRead: the ItemNestedKeyOrder cases showed that a base-table Scan accepts a
// nested path on an index key attribute. This one checks what happens when the index is read,
// and which key a Query on the base table names.
func itemNestedKeyIndexRead(p *Probe) {
	t := itemCreate(p, "ix", nil, "pk", "sk", []itemIx{
		{name: "ix1", hash: "h1", rng: "r1"},
		{name: "ix2", hash: "h2"},
		{name: "lsx", hash: "pk", rng: "l1", local: true},
	})

	scan := func(index, filter string) {
		body := fmt.Sprintf(`{"TableName":%q,"FilterExpression":%q,"ExpressionAttributeValues":{":v":{"S":"x"}}`, t, filter)
		label := "Scan base"

		if index != "" {
			body = fmt.Sprintf(`{"TableName":%q,"IndexName":%q,"FilterExpression":%q,"ExpressionAttributeValues":{":v":{"S":"x"}}`, t, index, filter)
			label = "Scan " + index
		}

		itemNote(p, label+" filter "+filter, p.Call("Scan", body+"}"))
	}
	query := func(index, kce, pv, filter string) {
		body := fmt.Sprintf(`{"TableName":%q,"KeyConditionExpression":%q,"FilterExpression":%q,"ExpressionAttributeValues":{":p":{"S":%q},":v":{"S":"x"}}`, t, kce, filter, pv)
		label := "Query base"

		if index != "" {
			body = fmt.Sprintf(`{"TableName":%q,"IndexName":%q,"KeyConditionExpression":%q,"FilterExpression":%q,"ExpressionAttributeValues":{":p":{"S":%q},":v":{"S":"x"}}`, t, index, kce, filter, pv)
			label = "Query " + index
		}

		itemNote(p, label+" ("+kce+") filter "+filter, p.Call("Query", body+"}"))
	}

	for _, f := range []string{"h1.x = :v", "r1.x = :v", "h2.x = :v", "l1.x = :v", "h1[0] = :v", "h1.x = :v AND h2.x = :v", "h2.x = :v AND h1.x = :v", "l1.x = :v AND h1.x = :v", "pk.x = :v", "sk.x = :v", "sk.x = :v AND pk.x = :v", "pk.x = :v AND sk.x = :v"} {
		scan("", f)
	}

	for _, ix := range []string{"ix1", "ix2", "lsx"} {
		for _, f := range []string{"h1.x = :v", "r1.x = :v", "h2.x = :v", "l1.x = :v", "pk.x = :v", "sk.x = :v", "h1.x = :v AND r1.x = :v", "r1.x = :v AND h1.x = :v", "sk.x = :v AND pk.x = :v AND h1.x = :v"} {
			scan(ix, f)
		}
	}

	for _, f := range []string{"h1.x = :v", "sk.x = :v", "pk.x = :v", "h1.x = :v AND sk.x = :v", "sk.x = :v AND h1.x = :v", "a = :v AND sk = :v"} {
		query("", "pk = :p", "p", f)
	}

	query("ix1", "h1 = :p", "p", "h1.x = :v")
	query("ix1", "h1 = :p", "p", "r1.x = :v")
	query("ix1", "h1 = :p", "p", "pk.x = :v")
	query("ix1", "h1 = :p", "p", "sk.x = :v")
	query("ix1", "h1 = :p", "p", "sk.x = :v AND pk.x = :v")
	query("ix1", "h1 = :p", "p", "pk.x = :v AND sk.x = :v")
	query("ix2", "h2 = :p", "p", "h2.x = :v")
	query("lsx", "pk = :p", "p", "l1.x = :v")
	query("lsx", "pk = :p", "p", "pk.x = :v")
	query("lsx", "pk = :p", "p", "sk.x = :v")
	query("lsx", "pk = :p", "p", "l1.x = :v AND sk.x = :v")
	query("lsx", "pk = :p", "p", "sk.x = :v AND l1.x = :v")
}

// ---------------------------------------------------------------- 6

func itemKeyWireOrder(p *Probe) {
	tn := itemCreate(p, "n", map[string]string{"sk": "N"}, "pk", "sk", nil)
	te := itemCreate(p, "e", nil, "pk", "sk", []itemIx{
		{name: "by-g", hash: "g", rng: "gs"},
		{name: "by-l", hash: "pk", rng: "l", local: true},
	})

	p.MustCall("PutItem", fmt.Sprintf(`{"TableName":%q,"Item":{"pk":{"S":"a"},"sk":{"N":"1"}}}`, tn))
	p.MustCall("PutItem", fmt.Sprintf(`{"TableName":%q,"Item":{"pk":{"S":"a"},"sk":{"S":"1"}}}`, te))

	both := func(table, label, key string) {
		itemNote(p, "BatchGetItem "+label+" "+key, p.Call("BatchGetItem", fmt.Sprintf(`{"RequestItems":{%q:{"Keys":[%s]}}}`, table, key)))
		itemNote(p, "GetItem "+label+" "+key, p.Call("GetItem", fmt.Sprintf(`{"TableName":%q,"Key":%s}`, table, key)))

		// repeat 4 more times to see whether the answer is stable
		var bs, gs []string

		for range 4 {
			bs = append(bs, clipTo(p.Call("BatchGetItem", fmt.Sprintf(`{"RequestItems":{%q:{"Keys":[%s]}}}`, table, key)).Message, 60))
			gs = append(gs, clipTo(p.Call("GetItem", fmt.Sprintf(`{"TableName":%q,"Key":%s}`, table, key)).Message, 60))
		}

		p.Note("  repeats x4 %s: BatchGetItem %q | GetItem %q", label, bs, gs)
	}

	bad, es := `{"N":"abc"}`, `{"SS":[]}`

	p.Note("=== #305: table pk S, sk N")

	for _, k := range []struct{ name, key string }{
		{"BadNumberInPk/EmptySetInSk pk-first", `{"pk":` + bad + `,"sk":` + es + `}`},
		{"BadNumberInPk/EmptySetInSk sk-first", `{"sk":` + es + `,"pk":` + bad + `}`},
		{"EmptySetInPk/BadNumberInSk pk-first", `{"pk":` + es + `,"sk":` + bad + `}`},
		{"EmptySetInPk/BadNumberInSk sk-first", `{"sk":` + bad + `,"pk":` + es + `}`},
		{"control: only bad number in pk", `{"pk":` + bad + `,"sk":{"N":"1"}}`},
		{"control: only empty set in sk", `{"pk":{"S":"a"},"sk":` + es + `}`},
	} {
		both(tn, k.name, k.key)
	}

	p.Note("=== #396: table pk S, sk S; empty attribute name and bad number")

	const (
		emptyName = `"":{"S":"x"}`
		badNumber = `"n":{"N":"abc"}`
		keyPart   = `"pk":{"S":"a"},"sk":{"S":"1"}`
	)

	for _, k := range []struct{ name, key string }{
		{"EmptyNameFirst", `{` + emptyName + `,` + badNumber + `,` + keyPart + `}`},
		{"EmptyNameLast", `{` + keyPart + `,` + badNumber + `,` + emptyName + `}`},
		{"BadNumberFirst", `{` + badNumber + `,` + emptyName + `,` + keyPart + `}`},
		{"BadNumberLast", `{` + keyPart + `,` + emptyName + `,` + badNumber + `}`},
		{"control: only empty name", `{` + emptyName + `,` + keyPart + `}`},
		{"control: only bad number", `{` + badNumber + `,` + keyPart + `}`},
	} {
		both(te, k.name, k.key)
	}
}

// ---------------------------------------------------------------- 7

func itemHugeNumber(p *Probe) {
	t := p.SimpleTable("", false)

	for _, n := range []string{"100e2147483647", "1e2147483648", "1e126", "1e125", "1e2147483647", "10e2147483646", "1e2147483646", "-100e2147483647"} {
		itemNote(p, fmt.Sprintf("PutItem x=%s", n), p.Call("PutItem",
			fmt.Sprintf(`{"TableName":%q,"Item":{"pk":{"S":"a"},"x":{"N":%q}}}`, t, n)))
		itemNote(p, fmt.Sprintf("UpdateItem SET x = :v, :v=%s", n), p.Call("UpdateItem",
			withVals(fmt.Sprintf(`{"TableName":%q,"Key":{"pk":{"S":"a"}},"UpdateExpression":"SET x = :v"`, t), fmt.Sprintf(`{":v":{"N":%q}}`, n))))
		itemNote(p, "  GetItem after", p.Call("GetItem", fmt.Sprintf(`{"TableName":%q,"Key":{"pk":{"S":"a"}},"ConsistentRead":true}`, t)))
	}
}

// ---------------------------------------------------------------- 8

func itemConvertReserved(p *Probe) {
	t1 := p.SimpleTable("", false)
	t2 := itemCreate(p, "convert", nil, "pk", "CONVERT", nil)
	t3 := itemCreate(p, "comment", nil, "pk", "COMMENT", nil)

	v := `{":v":{"S":"x"}}`

	for _, w := range []string{"CONVERT", "convert", "Convert", "COMMENT", "comment", "zzzfoo"} {
		itemNote(p, w+" ProjectionExpression", p.Call("GetItem", fmt.Sprintf(`{"TableName":%q,"Key":{"pk":{"S":"a"}},"ProjectionExpression":%q}`, t1, w)))
		itemNote(p, "a."+w+" ProjectionExpression", p.Call("GetItem", fmt.Sprintf(`{"TableName":%q,"Key":{"pk":{"S":"a"}},"ProjectionExpression":%q}`, t1, "a."+w)))
		itemNote(p, "SET "+w+" = :v", p.Call("UpdateItem", withVals(fmt.Sprintf(`{"TableName":%q,"Key":{"pk":{"S":"a"}},"UpdateExpression":%q`, t1, "SET "+w+" = :v"), v)))
		itemNote(p, "SET a."+w+" = :v", p.Call("UpdateItem", withVals(fmt.Sprintf(`{"TableName":%q,"Key":{"pk":{"S":"a"}},"UpdateExpression":%q`, t1, "SET a."+w+" = :v"), v)))
		itemNote(p, "REMOVE "+w, p.Call("UpdateItem", fmt.Sprintf(`{"TableName":%q,"Key":{"pk":{"S":"a"}},"UpdateExpression":%q}`, t1, "REMOVE "+w)))
		itemNote(p, w+" = :v ConditionExpression", p.Call("PutItem", withVals(fmt.Sprintf(`{"TableName":%q,"Item":{"pk":{"S":"a"}},"ConditionExpression":%q`, t1, w+" = :v"), v)))
		itemNote(p, "a."+w+" = :v ConditionExpression", p.Call("PutItem", withVals(fmt.Sprintf(`{"TableName":%q,"Item":{"pk":{"S":"a"}},"ConditionExpression":%q`, t1, "a."+w+" = :v"), v)))
		itemNote(p, w+" = :v FilterExpression (Scan)", p.Call("Scan", withVals(fmt.Sprintf(`{"TableName":%q,"FilterExpression":%q`, t1, w+" = :v"), v)))
		itemNote(p, "a."+w+" = :v FilterExpression (Scan)", p.Call("Scan", withVals(fmt.Sprintf(`{"TableName":%q,"FilterExpression":%q`, t1, "a."+w+" = :v"), v)))
		itemNote(p, w+" = :v FilterExpression (Query)", p.Call("Query", fmt.Sprintf(`{"TableName":%q,"KeyConditionExpression":"pk = :p","FilterExpression":%q,"ExpressionAttributeValues":{":p":{"S":"a"},":v":{"S":"x"}}}`, t1, w+" = :v")))

		for _, kt := range []string{t2, t3} {
			itemNote(p, fmt.Sprintf("%s KeyConditionExpression (range key of %s)", w, strings.Split(kt, "-")[2]),
				p.Call("Query", fmt.Sprintf(`{"TableName":%q,"KeyConditionExpression":%q,"ExpressionAttributeValues":{":p":{"S":"a"},":v":{"S":"x"}}}`, kt, "pk = :p AND "+w+" = :v")))
		}
	}
}

// ---------------------------------------------------------------- 9

func itemLegacyParams(p *Probe) {
	t := p.SimpleTable("", false)
	p.MustCall("PutItem", fmt.Sprintf(`{"TableName":%q,"Item":{"pk":{"S":"a"},"name":{"S":"Bulbasaur"},"type":{"S":"grass"}}}`, t))

	key := `{"pk":{"S":"a"}}`
	exp := `{"pk":{"Exists":true,"Value":{"S":"a"}}}`
	exp2 := `{"pk":{"Exists":true,"Value":{"S":"a"}},"name":{"Exists":true,"Value":{"S":"Bulbasaur"}}}`
	cond := func(v string) string {
		return fmt.Sprintf(`{"ComparisonOperator":"EQ","AttributeValueList":[{"S":%q}]}`, v)
	}
	upd := `{"name":{"Action":"PUT","Value":{"S":"Ivysaur"}}}`

	p.Note("=== legacy parameters alone")

	for _, c := range []struct{ name, op, body string }{
		{"PutItem Expected", "PutItem", fmt.Sprintf(`{"TableName":%q,"Item":{"pk":{"S":"a"},"name":{"S":"Bulbasaur"}},"Expected":%s}`, t, exp)},
		{"PutItem Expected x2 + ConditionalOperator AND", "PutItem", fmt.Sprintf(`{"TableName":%q,"Item":{"pk":{"S":"a"},"name":{"S":"Bulbasaur"}},"ConditionalOperator":"AND","Expected":%s}`, t, exp2)},
		{"UpdateItem Expected + AttributeUpdates", "UpdateItem", fmt.Sprintf(`{"TableName":%q,"Key":%s,"Expected":%s,"AttributeUpdates":%s}`, t, key, exp, upd)},
		{"UpdateItem AttributeUpdates", "UpdateItem", fmt.Sprintf(`{"TableName":%q,"Key":%s,"AttributeUpdates":%s}`, t, key, upd)},
		{"DeleteItem Expected", "DeleteItem", fmt.Sprintf(`{"TableName":%q,"Key":{"pk":{"S":"zz"}},"Expected":{"pk":{"Exists":false}}}`, t)},
		{"GetItem AttributesToGet", "GetItem", fmt.Sprintf(`{"TableName":%q,"Key":%s,"AttributesToGet":["name"]}`, t, key)},
		{"BatchGetItem AttributesToGet", "BatchGetItem", fmt.Sprintf(`{"RequestItems":{%q:{"Keys":[%s],"AttributesToGet":["name"]}}}`, t, key)},
		{"Query KeyConditions", "Query", fmt.Sprintf(`{"TableName":%q,"KeyConditions":{"pk":%s}}`, t, cond("a"))},
		{"Query KeyConditions + QueryFilter + AttributesToGet", "Query", fmt.Sprintf(`{"TableName":%q,"KeyConditions":{"pk":%s},"QueryFilter":{"name":%s},"AttributesToGet":["name"]}`, t, cond("a"), cond("Bulbasaur"))},
		{"Query QueryFilter without KeyConditions", "Query", fmt.Sprintf(`{"TableName":%q,"KeyConditionExpression":"pk = :p","ExpressionAttributeValues":{":p":{"S":"a"}},"QueryFilter":{"name":%s}}`, t, cond("Bulbasaur"))},
		{"Query AttributesToGet with KeyConditionExpression", "Query", fmt.Sprintf(`{"TableName":%q,"KeyConditionExpression":"pk = :p","ExpressionAttributeValues":{":p":{"S":"a"}},"AttributesToGet":["name"]}`, t)},
		{"Scan ScanFilter", "Scan", fmt.Sprintf(`{"TableName":%q,"ScanFilter":{"name":%s}}`, t, cond("Bulbasaur"))},
		{"Scan AttributesToGet", "Scan", fmt.Sprintf(`{"TableName":%q,"AttributesToGet":["name"]}`, t)},
		{"Scan ConditionalOperator OR + ScanFilter x2", "Scan", fmt.Sprintf(`{"TableName":%q,"ConditionalOperator":"OR","ScanFilter":{"name":%s,"type":%s}}`, t, cond("Bulbasaur"), cond("grass"))},
	} {
		itemNote(p, c.name, p.Call(c.op, c.body))
	}

	p.Note("=== legacy parameter next to an expression (mixed-parameter error text)")

	ev := `{":p":{"S":"a"}}`

	for _, c := range []struct{ name, op, body string }{
		{"PutItem Expected + ConditionExpression", "PutItem", fmt.Sprintf(`{"TableName":%q,"Item":{"pk":{"S":"a"}},"Expected":%s,"ConditionExpression":"attribute_exists(pk)"}`, t, exp)},
		{"UpdateItem AttributeUpdates + UpdateExpression", "UpdateItem", fmt.Sprintf(`{"TableName":%q,"Key":%s,"AttributeUpdates":%s,"UpdateExpression":"SET x = :p","ExpressionAttributeValues":%s}`, t, key, upd, ev)},
		{"UpdateItem Expected + ConditionExpression", "UpdateItem", fmt.Sprintf(`{"TableName":%q,"Key":%s,"UpdateExpression":"SET x = :p","Expected":%s,"ConditionExpression":"attribute_exists(pk)","ExpressionAttributeValues":%s}`, t, key, exp, ev)},
		{"DeleteItem Expected + ConditionExpression", "DeleteItem", fmt.Sprintf(`{"TableName":%q,"Key":{"pk":{"S":"zz"}},"Expected":{"pk":{"Exists":false}},"ConditionExpression":"attribute_not_exists(pk)"}`, t)},
		{"GetItem AttributesToGet + ProjectionExpression", "GetItem", fmt.Sprintf(`{"TableName":%q,"Key":%s,"AttributesToGet":["name"],"ProjectionExpression":"name"}`, t, key)},
		{"BatchGetItem AttributesToGet + ProjectionExpression", "BatchGetItem", fmt.Sprintf(`{"RequestItems":{%q:{"Keys":[%s],"AttributesToGet":["name"],"ProjectionExpression":"name"}}}`, t, key)},
		{"BatchGetItem invalid ReturnConsumedCapacity + both", "BatchGetItem", fmt.Sprintf(`{"ReturnConsumedCapacity":"FOO","RequestItems":{%q:{"Keys":[%s],"AttributesToGet":["name"],"ProjectionExpression":"name"}}}`, t, key)},
		{"GetItem missing table + both", "GetItem", fmt.Sprintf(`{"TableName":%q,"Key":%s,"AttributesToGet":["name"],"ProjectionExpression":"name"}`, p.TableName("missing"), key)},
		{"Query KeyConditions + KeyConditionExpression", "Query", fmt.Sprintf(`{"TableName":%q,"KeyConditionExpression":"pk = :p","ExpressionAttributeValues":%s,"KeyConditions":{"pk":%s}}`, t, ev, cond("a"))},
		{"Query QueryFilter + FilterExpression", "Query", fmt.Sprintf(`{"TableName":%q,"KeyConditionExpression":"pk = :p","FilterExpression":"attribute_exists(pk)","ExpressionAttributeValues":%s,"QueryFilter":{"name":%s}}`, t, ev, cond("Bulbasaur"))},
		{"Query AttributesToGet + ProjectionExpression", "Query", fmt.Sprintf(`{"TableName":%q,"KeyConditionExpression":"pk = :p","ProjectionExpression":"name","ExpressionAttributeValues":%s,"AttributesToGet":["name"]}`, t, ev)},
		{"Scan ScanFilter + FilterExpression", "Scan", fmt.Sprintf(`{"TableName":%q,"FilterExpression":"attribute_exists(pk)","ScanFilter":{"name":%s}}`, t, cond("Bulbasaur"))},
		{"Scan AttributesToGet + ProjectionExpression", "Scan", fmt.Sprintf(`{"TableName":%q,"ProjectionExpression":"name","AttributesToGet":["name"]}`, t)},
		{"Scan ScanFilter + empty FilterExpression", "Scan", fmt.Sprintf(`{"TableName":%q,"FilterExpression":"","ScanFilter":{"name":%s}}`, t, cond("Bulbasaur"))},
	} {
		itemNote(p, c.name, p.Call(c.op, c.body))
	}
}

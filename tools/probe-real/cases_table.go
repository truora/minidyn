package main

import (
	"fmt"
	"strings"
	"time"
)

func tblAttrs(names ...string) string {
	parts := make([]string, len(names))
	for i, n := range names {
		parts[i] = fmt.Sprintf(`{"AttributeName":%q,"AttributeType":"S"}`, n)
	}

	return "[" + strings.Join(parts, ",") + "]"
}

// tblKeys builds a key schema: tblKeys("id:HASH", "sk:RANGE").
func tblKeys(elems ...string) string {
	parts := make([]string, len(elems))

	for i, e := range elems {
		name, kt, _ := strings.Cut(e, ":")
		parts[i] = fmt.Sprintf(`{"AttributeName":%q,"KeyType":%q}`, name, kt)
	}

	return "[" + strings.Join(parts, ",") + "]"
}

// tblGSI builds a GSI with ALL projection; pt is the raw ProvisionedThroughput JSON or "".
func tblGSI(name, keys, pt string) string {
	s := fmt.Sprintf(`{"IndexName":%q,"KeySchema":%s,"Projection":{"ProjectionType":"ALL"}`, name, keys)
	if pt != "" {
		s += `,"ProvisionedThroughput":` + pt
	}

	return s + "}"
}

func tblList(items ...string) string { return "[" + strings.Join(items, ",") + "]" }

func tblPT(r, w int) string {
	return fmt.Sprintf(`{"ReadCapacityUnits":%d,"WriteCapacityUnits":%d}`, r, w)
}

// tblAttrOrder lists the attribute definition names of a table description in order.
func tblAttrOrder(desc map[string]any) string {
	var names []string

	defs, _ := desc["AttributeDefinitions"].([]any)
	for _, d := range defs {
		m, _ := d.(map[string]any)
		names = append(names, fmt.Sprint(m["AttributeName"]))
	}

	return strings.Join(names, ",")
}

// tblIndexOrder lists the indexes of a description: G:name[:status] then L:name.
func tblIndexOrder(desc map[string]any) string {
	var out []string

	for _, k := range []struct{ key, tag string }{{"GlobalSecondaryIndexes", "G"}, {"LocalSecondaryIndexes", "L"}} {
		items, _ := desc[k.key].([]any)
		for _, it := range items {
			m, _ := it.(map[string]any)

			s := k.tag + ":" + fmt.Sprint(m["IndexName"])
			if st, ok := m["IndexStatus"].(string); ok && st != "ACTIVE" {
				s += ":" + st
			}

			out = append(out, s)
		}
	}

	return strings.Join(out, " ")
}

func tblDesc(r Resp, key string) map[string]any {
	d, _ := r.JSON[key].(map[string]any)

	return d
}

// tblDescribe is a recorded DescribeTable.
func tblDescribe(p *Probe, name string) Resp {
	return p.Call("DescribeTable", map[string]any{"TableName": name})
}

// tblUpdate sends UpdateTable and, when it worked, waits for the table to be ACTIVE again.
func tblUpdate(p *Probe, name, body string) Resp {
	r := p.Call("UpdateTable", body)
	for i := 0; i < 8 && r.Type == "ThrottlingException"; i++ {
		// control plane rate limit: wait and send the same request again
		time.Sleep(20 * time.Second)

		r = p.Call("UpdateTable", body)
	}

	if r.OK() {
		p.WaitActive(name)
		time.Sleep(5 * time.Second)
	}

	return r
}

// tblCreate sends a CreateTable that may succeed: the table is tracked first and, when it was
// created, waited for.
func tblCreate(p *Probe, name, body string) Resp {
	p.TrackTable(name)

	r := p.Call("CreateTable", body)
	if r.OK() {
		p.WaitActive(name)
	}

	return r
}

func tblLimits(d map[string]any) string {
	return Pretty(d["OnDemandThroughput"])
}

func tblGSIThroughput(desc map[string]any) string {
	var out []string

	items, _ := desc["GlobalSecondaryIndexes"].([]any)
	for _, it := range items {
		m, _ := it.(map[string]any)
		out = append(out, fmt.Sprint(m["IndexName"])+"="+Pretty(m["ProvisionedThroughput"]))
	}

	return strings.Join(out, " ")
}

func init() { //nolint:gocognit // one probe script, read top to bottom
	register(Case{
		Name:  "TableUnprotect",
		Issue: "housekeeping: turn deletion protection off on leftover m224-Table tables",
		Slow:  true,
		Run: func(p *Probe) {
			r := p.Call("ListTables", `{}`)
			names, _ := r.JSON["TableNames"].([]any)

			for _, v := range names {
				n := fmt.Sprint(v)
				if !strings.HasPrefix(n, "m224-TableOnDemandThroughput") {
					continue
				}

				p.TrackTable(n)

				u := tblUpdate(p, n, fmt.Sprintf(`{"TableName":%q,"DeletionProtectionEnabled":false}`, n))
				p.Note("unprotect %s -> %s", n, u.Short())
			}
		},
	})

	register(Case{
		Name:  "TableAttributeOrder",
		Issue: "#212/#341: DescribeTable attribute definition order after an index-changing UpdateTable",
		Slow:  true,
		Run: func(p *Probe) {
			name := p.TableName("")
			p.CreateTable(name, fmt.Sprintf(`{"TableName":%q,"BillingMode":"PAY_PER_REQUEST","AttributeDefinitions":%s,"KeySchema":%s,"GlobalSecondaryIndexes":%s}`,
				name, tblAttrs("id", "gk"), tblKeys("id:HASH"), tblList(tblGSI("existing", tblKeys("gk:HASH"), ""))))

			p.Note("table created with attributes id,gk and GSI existing")

			d := tblDescribe(p, name)
			p.Note("DescribeTable after create: %s", tblAttrOrder(tblDesc(d, "Table")))
			d = tblDescribe(p, name)
			p.Note("DescribeTable after create, again: %s", tblAttrOrder(tblDesc(d, "Table")))

			// exactly the e2e update: id, gk, alpha, bravo, charlie, delta; the index uses alpha, bravo
			body := fmt.Sprintf(`{"TableName":%q,"AttributeDefinitions":%s,"GlobalSecondaryIndexUpdates":[{"Create":%s}]}`,
				name, tblAttrs("id", "gk", "alpha", "bravo", "charlie", "delta"),
				tblGSI("fresh", tblKeys("alpha:HASH", "bravo:RANGE"), ""))

			r := p.Call("UpdateTable", body)
			p.Note("UpdateTable exact e2e request (attrs id,gk,alpha,bravo,charlie,delta; fresh=alpha H,bravo R) -> %s", r.Short())

			if r.OK() {
				p.Note("UpdateTable response attribute order: %s", tblAttrOrder(tblDesc(r, "TableDescription")))
				d = tblDescribe(p, name)
				p.Note("DescribeTable right after update: %s", tblAttrOrder(tblDesc(d, "Table")))
				p.WaitActive(name)
				d = tblDescribe(p, name)
				p.Note("DescribeTable when ACTIVE: %s", tblAttrOrder(tblDesc(d, "Table")))
				d = tblDescribe(p, name)
				p.Note("DescribeTable when ACTIVE, again: %s", tblAttrOrder(tblDesc(d, "Table")))

				return
			}

			// unused attribute definitions are refused: use every attribute in an index. The index
			// keys are a multi-attribute key over alpha, bravo, charlie, delta.
			p.Note("fallback: all six names used by indexes")

			body = fmt.Sprintf(`{"TableName":%q,"AttributeDefinitions":%s,"GlobalSecondaryIndexUpdates":[{"Create":%s}]}`,
				name, tblAttrs("id", "gk", "alpha", "bravo", "charlie", "delta"),
				tblGSI("fresh", tblKeys("alpha:HASH", "bravo:HASH", "charlie:RANGE", "delta:RANGE"), ""))

			r = p.Call("UpdateTable", body)
			p.Note("UpdateTable with a 4-attribute key (alpha H,bravo H,charlie R,delta R) -> %s", r.Short())

			if r.OK() {
				p.Note("UpdateTable response attribute order: %s", tblAttrOrder(tblDesc(r, "TableDescription")))
				d = tblDescribe(p, name)
				p.Note("DescribeTable right after update: %s", tblAttrOrder(tblDesc(d, "Table")))
				p.WaitActive(name)
				d = tblDescribe(p, name)
				p.Note("DescribeTable when ACTIVE: %s", tblAttrOrder(tblDesc(d, "Table")))
				d = tblDescribe(p, name)
				p.Note("DescribeTable when ACTIVE, again: %s", tblAttrOrder(tblDesc(d, "Table")))
			}
		},
	})

	register(Case{
		Name:  "TableIndexOrder",
		Issue: "#454: order of the indexes in CreateTable / DescribeTable",
		Run: func(p *Probe) {
			name := p.TableName("")
			gsis := []string{}

			for _, n := range []string{"zeta", "alpha", "mid", "beta", "omega", "delta"} {
				gsis = append(gsis, tblGSI(n, tblKeys("gk:HASH"), ""))
			}

			lsis := []string{}

			for i, n := range []string{"zloc", "aloc", "mloc", "bloc", "oloc"} {
				lsis = append(lsis, fmt.Sprintf(`{"IndexName":%q,"KeySchema":%s,"Projection":{"ProjectionType":"ALL"}}`,
					n, tblKeys("pk:HASH", fmt.Sprintf("r%d:RANGE", i))))
			}

			p.TrackTable(name)

			r := p.MustCall("CreateTable", fmt.Sprintf(`{"TableName":%q,"BillingMode":"PAY_PER_REQUEST","AttributeDefinitions":%s,"KeySchema":%s,"GlobalSecondaryIndexes":%s,"LocalSecondaryIndexes":%s}`,
				name, tblAttrs("pk", "sk", "gk", "r0", "r1", "r2", "r3", "r4"), tblKeys("pk:HASH", "sk:RANGE"), tblList(gsis...), tblList(lsis...)))

			p.Note("declared GSIs: zeta alpha mid beta omega delta; LSIs: zloc aloc mloc bloc oloc")
			p.Note("CreateTable response indexes: %s", tblIndexOrder(tblDesc(r, "TableDescription")))
			p.Note("CreateTable response attribute order: %s", tblAttrOrder(tblDesc(r, "TableDescription")))

			d := tblDescribe(p, name)
			p.Note("DescribeTable right after create: %s", tblIndexOrder(tblDesc(d, "Table")))
			p.WaitActive(name)
			d = tblDescribe(p, name)
			p.Note("DescribeTable when ACTIVE: %s", tblIndexOrder(tblDesc(d, "Table")))
			p.Note("DescribeTable when ACTIVE attribute order: %s", tblAttrOrder(tblDesc(d, "Table")))
			d = tblDescribe(p, name)
			p.Note("DescribeTable again: %s", tblIndexOrder(tblDesc(d, "Table")))
		},
	})

	register(Case{
		Name:  "TableDefinitionsLocalFails",
		Issue: "#212: null GSI entry; UpdateTable creating a GSI without ProvisionedThroughput",
		Slow:  true,
		Run: func(p *Probe) {
			n1 := p.TableName("null")
			r := tblCreate(p, n1, fmt.Sprintf(`{"TableName":%q,"BillingMode":"PAY_PER_REQUEST","AttributeDefinitions":%s,"KeySchema":%s,"GlobalSecondaryIndexes":[null]}`,
				n1, tblAttrs("id", "gk"), tblKeys("id:HASH")))
			p.Note("CreateTable with \"GlobalSecondaryIndexes\":[null] -> %s", r.Short())

			n2 := p.TableName("nogsi")
			r = tblCreate(p, n2, fmt.Sprintf(`{"TableName":%q,"BillingMode":"PAY_PER_REQUEST","AttributeDefinitions":%s,"KeySchema":%s,"GlobalSecondaryIndexes":[]}`,
				n2, tblAttrs("id"), tblKeys("id:HASH")))
			p.Note("(control) CreateTable with \"GlobalSecondaryIndexes\":[] -> %s", r.Short())

			n3 := p.TableName("prov")
			p.CreateTable(n3, fmt.Sprintf(`{"TableName":%q,"BillingMode":"PROVISIONED","ProvisionedThroughput":%s,"AttributeDefinitions":%s,"KeySchema":%s,"GlobalSecondaryIndexes":%s}`,
				n3, tblPT(1, 1), tblAttrs("id", "gk"), tblKeys("id:HASH"), tblList(tblGSI("existing", tblKeys("gk:HASH"), tblPT(1, 1)))))

			r = tblUpdate(p, n3, fmt.Sprintf(`{"TableName":%q,"AttributeDefinitions":%s,"GlobalSecondaryIndexUpdates":[{"Create":%s}]}`,
				n3, tblAttrs("id", "gk", "q"), tblGSI("fresh", tblKeys("q:HASH"), "")))
			p.Note("UpdateTable creating GSI 'fresh' without ProvisionedThroughput on a PROVISIONED 1/1 table -> %s", r.Short())
		},
	})

	register(Case{
		Name:  "TableOnDemandIndexCapacity",
		Issue: "#398/#388: ProvisionedThroughput on a GSI of a PAY_PER_REQUEST table",
		Slow:  true,
		Run: func(p *Probe) {
			attrs := tblAttrs("id", "sk", "gk", "lk")
			keys := tblKeys("id:HASH", "sk:RANGE")

			create := func(label string, a string, gsis string, extra string) {
				n := p.TableName("c")
				r := tblCreate(p, n, fmt.Sprintf(`{"TableName":%q,"BillingMode":"PAY_PER_REQUEST","AttributeDefinitions":%s,"KeySchema":%s,"GlobalSecondaryIndexes":%s%s}`,
					n, a, keys, gsis, extra))
				note := fmt.Sprintf("CreateTable %s -> %s", label, r.Short())

				if r.OK() {
					note += " | indexes: " + tblGSIThroughput(tblDesc(tblDescribe(p, n), "Table"))
				}

				p.Note("%s", note)
			}

			a3 := tblAttrs("id", "sk", "gk")
			create("GSI by-gk with PT 5/5", a3, tblList(tblGSI("by-gk", tblKeys("gk:HASH"), tblPT(5, 5))), "")
			create("GSI by-gk with PT 0/0", a3, tblList(tblGSI("by-gk", tblKeys("gk:HASH"), tblPT(0, 0))), "")
			create("second GSI by-lk with PT 1/1 (first has none)", attrs,
				tblList(tblGSI("by-gk", tblKeys("gk:HASH"), ""), tblGSI("by-lk", tblKeys("lk:HASH"), tblPT(1, 1))), "")

			// the order against other errors Local reports
			create("ORDER bad index name 'ab' with PT 1/1", a3, tblList(tblGSI("ab", tblKeys("gk:HASH"), tblPT(1, 1))), "")
			create("ORDER key attribute 'w' undefined with PT 1/1", a3, tblList(tblGSI("by-w", tblKeys("w:HASH"), tblPT(1, 1))), "")
			create("ORDER unused attribute lk with PT 1/1", attrs, tblList(tblGSI("by-gk", tblKeys("gk:HASH"), tblPT(1, 1))), "")
			create("ORDER table OnDemandThroughput 0/0 with PT 1/1", a3, tblList(tblGSI("by-gk", tblKeys("gk:HASH"), tblPT(1, 1))),
				`,"OnDemandThroughput":{"MaxReadRequestUnits":0,"MaxWriteRequestUnits":0}`)
			create("ORDER GSI without Projection with PT 1/1", a3,
				tblList(fmt.Sprintf(`{"IndexName":"by-gk","KeySchema":%s,"ProvisionedThroughput":%s}`, tblKeys("gk:HASH"), tblPT(1, 1))), "")
			create("ORDER GSI without KeySchema with PT 1/1", a3,
				tblList(fmt.Sprintf(`{"IndexName":"by-gk","Projection":{"ProjectionType":"ALL"},"ProvisionedThroughput":%s}`, tblPT(1, 1))), "")

			// UpdateTable on an on-demand table with the e2e shape: existing GSI on gk
			n := p.TableName("u")
			p.CreateTable(n, fmt.Sprintf(`{"TableName":%q,"BillingMode":"PAY_PER_REQUEST","AttributeDefinitions":%s,"KeySchema":%s,"GlobalSecondaryIndexes":%s}`,
				n, tblAttrs("id", "gk"), tblKeys("id:HASH"), tblList(tblGSI("existing", tblKeys("gk:HASH"), ""))))

			up := func(label, idx, pt string) {
				r := tblUpdate(p, n, fmt.Sprintf(`{"TableName":%q,"AttributeDefinitions":%s,"GlobalSecondaryIndexUpdates":[{"Create":%s}]}`,
					n, tblAttrs("id", "gk", "q"), tblGSI(idx, tblKeys("q:HASH"), pt)))
				note := fmt.Sprintf("UpdateTable %s -> %s", label, r.Short())

				if r.OK() {
					note += " | indexes after: " + tblGSIThroughput(tblDesc(tblDescribe(p, n), "Table"))
				}

				p.Note("%s", note)
			}

			up("create GSI with PT 0/0", "fresh0", tblPT(0, 0))
			up("create GSI with PT 1/1", "fresh1", tblPT(1, 1))
			up("ORDER bad index name 'ab' with PT 1/1", "ab", tblPT(1, 1))
		},
	})

	register(Case{
		Name:  "TableKeyTypeValues",
		Issue: "#417: KeyType \"\" and \"FOO\" in CreateTable key schema (table and GSI)",
		Slow:  true,
		Run: func(p *Probe) {
			attrs := tblAttrs("id", "g", "r")

			try := func(label, tableKeys, gsiKeys string) {
				n := p.TableName("k")
				r := tblCreate(p, n, fmt.Sprintf(`{"TableName":%q,"BillingMode":"PAY_PER_REQUEST","AttributeDefinitions":%s,"KeySchema":%s,"GlobalSecondaryIndexes":%s}`,
					n, attrs, tableKeys, tblList(tblGSI("gsi417", gsiKeys, ""))))
				note := fmt.Sprintf("CreateTable %s -> %s", label, r.Short())

				if r.OK() {
					t := tblDesc(tblDescribe(p, n), "Table")
					gs, _ := t["GlobalSecondaryIndexes"].([]any)
					gm, _ := gs[0].(map[string]any)
					note += fmt.Sprintf(" | table KeySchema %s | GSI KeySchema %s", Pretty(t["KeySchema"]), Pretty(gm["KeySchema"]))
				}

				p.Note("%s", note)
			}

			good := tblKeys("g:HASH", "r:RANGE")
			try(`table range KeyType "" (GSI valid)`, tblKeys("id:HASH", "r:"), good)
			try(`table range KeyType "FOO" (GSI valid)`, tblKeys("id:HASH", "r:FOO"), good)
			try(`GSI range KeyType "" (table: id HASH, r RANGE)`, tblKeys("id:HASH", "r:RANGE"), tblKeys("g:HASH", "r:"))
			try(`GSI range KeyType "FOO" (table: id HASH, r RANGE)`, tblKeys("id:HASH", "r:RANGE"), tblKeys("g:HASH", "r:FOO"))
			try(`the exact e2e body: table r "" and GSI r ""`, tblKeys("id:HASH", "r:"), tblKeys("g:HASH", "r:"))
			try(`hash KeyType "" on the table`, tblKeys("id:"), good)
		},
	})

	register(Case{
		Name:  "TableBillingModeValues",
		Issue: "README: BillingMode FOO; back to PROVISIONED with an uncapacitated GSI",
		Slow:  true,
		Run: func(p *Probe) {
			n := p.TableName("foo")
			r := tblCreate(p, n, fmt.Sprintf(`{"TableName":%q,"BillingMode":"FOO","ProvisionedThroughput":%s,"AttributeDefinitions":%s,"KeySchema":%s}`,
				n, tblPT(5, 5), tblAttrs("id"), tblKeys("id:HASH")))
			p.Note(`CreateTable BillingMode "FOO" with PT 5/5 -> %s`, r.Short())

			n = p.TableName("prov")
			p.CreateTable(n, fmt.Sprintf(`{"TableName":%q,"BillingMode":"PROVISIONED","ProvisionedThroughput":%s,"AttributeDefinitions":%s,"KeySchema":%s}`,
				n, tblPT(5, 5), tblAttrs("id"), tblKeys("id:HASH")))

			r = p.Call("UpdateTable", fmt.Sprintf(`{"TableName":%q,"BillingMode":"FOO"}`, n))
			p.Note(`UpdateTable BillingMode "FOO" on a PROVISIONED 5/5 table -> %s`, r.Short())

			n = p.TableName("od")
			p.CreateTable(n, fmt.Sprintf(`{"TableName":%q,"BillingMode":"PAY_PER_REQUEST","AttributeDefinitions":%s,"KeySchema":%s,"GlobalSecondaryIndexes":%s}`,
				n, tblAttrs("id", "gk"), tblKeys("id:HASH"), tblList(tblGSI("existing", tblKeys("gk:HASH"), ""))))

			r = p.Call("UpdateTable", fmt.Sprintf(`{"TableName":%q,"BillingMode":"PROVISIONED","ProvisionedThroughput":%s}`, n, tblPT(3, 3)))
			p.Note("UpdateTable on-demand table with GSI 'existing' (no capacity) -> BillingMode PROVISIONED, PT 3/3, no GSI capacity -> %s", r.Short())

			d := tblDescribe(p, n)
			p.Note("describe after: mode=%s indexes: %s", Pretty(tblDesc(d, "Table")["BillingModeSummary"]), tblGSIThroughput(tblDesc(d, "Table")))
		},
	})

	register(Case{
		Name:  "TableOnDemandThroughput",
		Issue: "README on-demand limits: one side, -1, 0, kept across UpdateTable",
		Slow:  true,
		Run: func(p *Probe) {
			attrs, keys := tblAttrs("id"), tblKeys("id:HASH")

			for _, c := range []struct{ label, odt string }{
				{"only MaxReadRequestUnits=5", `{"MaxReadRequestUnits":5}`},
				{"only MaxWriteRequestUnits=5", `{"MaxWriteRequestUnits":5}`},
				{"read -1, write 5", `{"MaxReadRequestUnits":-1,"MaxWriteRequestUnits":5}`},
				{"read 5, write -1", `{"MaxReadRequestUnits":5,"MaxWriteRequestUnits":-1}`},
				{"0/0", `{"MaxReadRequestUnits":0,"MaxWriteRequestUnits":0}`},
				{"empty {}", `{}`},
			} {
				n := p.TableName("c")
				r := tblCreate(p, n, fmt.Sprintf(`{"TableName":%q,"BillingMode":"PAY_PER_REQUEST","AttributeDefinitions":%s,"KeySchema":%s,"OnDemandThroughput":%s}`,
					n, attrs, keys, c.odt))
				note := fmt.Sprintf("CreateTable OnDemandThroughput %s -> %s", c.label, r.Short())

				if r.OK() {
					note += " | describe OnDemandThroughput: " + tblLimits(tblDesc(tblDescribe(p, n), "Table"))
				}

				p.Note("%s", note)
			}

			n := p.TableName("u")
			p.CreateTable(n, fmt.Sprintf(`{"TableName":%q,"BillingMode":"PAY_PER_REQUEST","AttributeDefinitions":%s,"KeySchema":%s,"OnDemandThroughput":{"MaxReadRequestUnits":5,"MaxWriteRequestUnits":5}}`,
				n, attrs, keys))

			state := func() string { return tblLimits(tblDesc(tblDescribe(p, n), "Table")) }

			p.Note("table created with limits 5/5: describe %s", state())

			up := func(label, odt string) {
				r := tblUpdate(p, n, fmt.Sprintf(`{"TableName":%q,"OnDemandThroughput":%s}`, n, odt))
				p.Note("UpdateTable OnDemandThroughput %s -> %s | describe after: %s", label, r.Short(), state())
			}

			reset := func() {
				tblUpdate(p, n, fmt.Sprintf(`{"TableName":%q,"OnDemandThroughput":{"MaxReadRequestUnits":5,"MaxWriteRequestUnits":5}}`, n))
			}

			up("only read=9", `{"MaxReadRequestUnits":9}`)
			reset()
			up("only write=9", `{"MaxWriteRequestUnits":9}`)
			reset()
			up("empty {}", `{}`)
			up("0/0", `{"MaxReadRequestUnits":0,"MaxWriteRequestUnits":0}`)
			up("0/3", `{"MaxReadRequestUnits":0,"MaxWriteRequestUnits":3}`)
			up("-5/-1", `{"MaxReadRequestUnits":-5,"MaxWriteRequestUnits":-1}`)
			up("7/-1", `{"MaxReadRequestUnits":7,"MaxWriteRequestUnits":-1}`)
			reset()
			up("-1/-1", `{"MaxReadRequestUnits":-1,"MaxWriteRequestUnits":-1}`)
			reset()

			// deletion protection alone: are the limits kept? Always turned off again.
			defer func() {
				for range 5 {
					r := p.Call("UpdateTable", fmt.Sprintf(`{"TableName":%q,"DeletionProtectionEnabled":false}`, n))
					if r.OK() {
						p.WaitActive(n)

						return
					}
				}
			}()

			r := tblUpdate(p, n, fmt.Sprintf(`{"TableName":%q,"DeletionProtectionEnabled":true}`, n))
			p.Note("UpdateTable DeletionProtectionEnabled=true only (limits were 5/5) -> %s | describe limits: %s", r.Short(), state())

			r = tblUpdate(p, n, fmt.Sprintf(`{"TableName":%q,"DeletionProtectionEnabled":false}`, n))
			p.Note("UpdateTable DeletionProtectionEnabled=false only -> %s | describe limits: %s", r.Short(), state())
		},
	})
}

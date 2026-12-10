package main

import (
	"fmt"
	"sort"
	"strings"
)

func szA(n int) string { return strings.Repeat("a", n) }

func szKey(pk, sk string) Raw { return Obj("pk", S(pk), "sk", S(sk)) }

func szPut(p *Probe, label, table string, item Raw) Resp {
	r := p.Call("PutItem", Obj("TableName", table, "Item", item))
	p.Note("%s -> %s", label, r.Short())

	return r
}

func szUpdate(p *Probe, label, table string, key Raw, expr string, vals Raw, extra ...any) Resp {
	kv := []any{"TableName", table, "Key", key, "UpdateExpression", expr}
	if vals != "" {
		kv = append(kv, "ExpressionAttributeValues", vals)
	}

	kv = append(kv, extra...)
	r := p.Call("UpdateItem", Obj(kv...))
	p.Note("%s -> %s", label, r.Short())

	return r
}

func szTxUpdate(p *Probe, label, table string, key Raw, expr string, vals Raw, cond string, names Raw) Resp {
	u := []any{"TableName", table, "Key", key, "UpdateExpression", expr}
	if vals != "" {
		u = append(u, "ExpressionAttributeValues", vals)
	}

	if names != "" {
		u = append(u, "ExpressionAttributeNames", names)
	}

	if cond != "" {
		u = append(u, "ConditionExpression", cond)
	}

	r := p.Call("TransactWriteItems", Obj("TransactItems", Arr(Obj("Update", Obj(u...)))))
	p.Note("%s -> %s", label, r.Short())

	return r
}

// szIDs returns the sorted "id" of the Items of a Scan or Query answer.
func szIDs(r Resp) []string {
	items, _ := r.JSON["Items"].([]any)
	out := []string{}

	for _, it := range items {
		m, _ := it.(map[string]any)
		id, _ := m["id"].(map[string]any)
		s, _ := id["S"].(string)
		out = append(out, s)
	}

	sort.Strings(out)

	return out
}

func init() { //nolint:gocognit // one probe script, read top to bottom
	register(
		Case{
			Name:  "SizeLSIKeyUpdate",
			Issue: "#274: index key over 1024 bytes via UpdateItem / TransactWriteItems Update, PutItem for reference",
			Run: func(p *Probe) {
				t := p.TableName("")
				p.CreateTable(t, fmt.Sprintf(`{"TableName":%q,"BillingMode":"PAY_PER_REQUEST",`+
					`"AttributeDefinitions":[{"AttributeName":"pk","AttributeType":"S"},{"AttributeName":"sk","AttributeType":"S"},{"AttributeName":"g","AttributeType":"S"},{"AttributeName":"gs","AttributeType":"S"},{"AttributeName":"l","AttributeType":"S"}],`+
					`"KeySchema":[{"AttributeName":"pk","KeyType":"HASH"},{"AttributeName":"sk","KeyType":"RANGE"}],`+
					`"GlobalSecondaryIndexes":[{"IndexName":"by-g","KeySchema":[{"AttributeName":"g","KeyType":"HASH"},{"AttributeName":"gs","KeyType":"RANGE"}],"Projection":{"ProjectionType":"ALL"}}],`+
					`"LocalSecondaryIndexes":[{"IndexName":"by-l","KeySchema":[{"AttributeName":"pk","KeyType":"HASH"},{"AttributeName":"l","KeyType":"RANGE"}],"Projection":{"ProjectionType":"ALL"}}]}`, t))

				for _, sk := range []string{"1", "3"} {
					szPut(p, "setup PutItem a/"+sk, t, Obj("pk", S("a"), "sk", S(sk), "g", S("g1"), "gs", S("x"), "l", S("y")))
				}

				lsiQuery := func(label string) {
					r := p.Call("Query", Obj("TableName", t, "IndexName", "by-l", "KeyConditionExpression", "pk = :p", "ExpressionAttributeValues", Obj(":p", S("a"))))
					lens := []string{}

					items, _ := r.JSON["Items"].([]any)
					for _, it := range items {
						m, _ := it.(map[string]any)
						sk, _ := m["sk"].(map[string]any)
						l, _ := m["l"].(map[string]any)
						ls, _ := l["S"].(string)
						lens = append(lens, fmt.Sprintf("sk=%v len(l)=%d", sk["S"], len(ls)))
					}

					p.Note("%s: Query by-l pk=a -> %s count=%d %v", label, r.Short(), len(items), lens)
				}

				// LSI range key via UpdateItem on an existing item
				szUpdate(p, "UpdateItem a/1 SET l = :v (1025 bytes S, LSI range)", t, szKey("a", "1"), "SET l = :v", Obj(":v", S(szA(1025))))
				lsiQuery("after UpdateItem 1025")

				r := p.Call("GetItem", Obj("TableName", t, "Key", szKey("a", "1")))
				p.Note("GetItem a/1 -> %s, response bytes %d", r.Short(), len(r.Raw))

				// transactional Update
				szTxUpdate(p, "TransactWriteItems Update a/1 SET l = :v (1026 bytes S, LSI range)", t, szKey("a", "1"), "SET l = :v", Obj(":v", S(szA(1026))), "", "")
				lsiQuery("after Transact Update 1026")

				// fresh item with l at 1025 by Update, on a/3 (currently l=y)
				szUpdate(p, "UpdateItem a/3 SET l = :v (1024 bytes, at the limit, control)", t, szKey("a", "3"), "SET l = :v", Obj(":v", S(szA(1024))))
				szUpdate(p, "UpdateItem a/3 SET l = :v (1025 bytes)", t, szKey("a", "3"), "SET l = :v", Obj(":v", S(szA(1025))))

				// PutItem for reference
				szPut(p, "PutItem a/2 l=1025 bytes", t, Obj("pk", S("a"), "sk", S("2"), "l", S(szA(1025))))
				szPut(p, "PutItem a/4 l=1024 bytes (control)", t, Obj("pk", S("a"), "sk", S("4"), "l", S(szA(1024))))

				// GSI keys via UpdateItem and Transact Update
				szUpdate(p, "UpdateItem a/1 SET gs = :v (1025 bytes, GSI range)", t, szKey("a", "1"), "SET gs = :v", Obj(":v", S(szA(1025))))
				szUpdate(p, "UpdateItem a/1 SET gs = :v (1024 bytes, control)", t, szKey("a", "1"), "SET gs = :v", Obj(":v", S(szA(1024))))
				szUpdate(p, "UpdateItem a/1 SET g = :v (2049 bytes, GSI hash)", t, szKey("a", "1"), "SET g = :v", Obj(":v", S(szA(2049))))
				szUpdate(p, "UpdateItem a/1 SET g = :v (2048 bytes, control)", t, szKey("a", "1"), "SET g = :v", Obj(":v", S(szA(2048))))
				szTxUpdate(p, "TransactWriteItems Update a/1 SET gs = :v (1025 bytes, GSI range)", t, szKey("a", "1"), "SET gs = :v", Obj(":v", S(szA(1025))), "", "")
				szPut(p, "PutItem a/5 gs=1025 bytes, g=g1 (GSI range)", t, Obj("pk", S("a"), "sk", S("5"), "g", S("g1"), "gs", S(szA(1025))))
			},
		},

		Case{
			Name:  "SizeUpdateEarlyCheck",
			Issue: "#320/#343: UpdateItem sum of SET/ADD names and values over 409600 before the condition",
			Run: func(p *Probe) {
				t := p.SimpleTable("", true)
				szPut(p, "setup PutItem a/1", t, Obj("pk", S("a"), "sk", S("1"), "n", S("")))

				failing := "attribute_exists(zzz)"
				cond := func(extra ...any) []any { return append([]any{"ConditionExpression", failing}, extra...) }
				upd := func(label string, key Raw, expr string, vals Raw, extra ...any) {
					szUpdate(p, label, t, key, expr, vals, extra...)
				}

				for _, c := range []struct {
					key  Raw
					desc string
				}{{szKey("a", "1"), "existing item"}, {szKey("a", "zz"), "missing item"}} {
					upd("UpdateItem "+c.desc+" SET n = :v (409600 bytes), failing condition", c.key, "SET n = :v", Obj(":v", S(szA(409600))), cond()...)
					upd("UpdateItem "+c.desc+" SET n = :v (409599 bytes: sum 409600), failing condition", c.key, "SET n = :v", Obj(":v", S(szA(409599))), cond()...)
				}

				upd("UpdateItem existing SET n = :v (450000 bytes), failing condition", szKey("a", "1"), "SET n = :v", Obj(":v", S(szA(450000))), cond()...)
				upd("UpdateItem existing SET n = :v (409600 bytes), no condition", szKey("a", "1"), "SET n = :v", Obj(":v", S(szA(409600))))
				upd("UpdateItem existing SET n = :v (409599 bytes: sum 409600 but item larger), no condition", szKey("a", "1"), "SET n = :v", Obj(":v", S(szA(409599))))
				upd("UpdateItem existing SET n = :v (409600 bytes), passing condition attribute_exists(pk)", szKey("a", "1"), "SET n = :v", Obj(":v", S(szA(409600))), "ConditionExpression", "attribute_exists(pk)")

				// unused values
				upd("UpdateItem existing SET n = :s, unused :w of 409600 bytes, failing condition", szKey("a", "1"), "SET n = :s", Obj(":s", S("x"), ":w", S(szA(409600))), cond()...)
				upd("UpdateItem existing SET n = :v (409600 bytes) + unused :w small, failing condition", szKey("a", "1"), "SET n = :v", Obj(":v", S(szA(409600)), ":w", S("x")), cond()...)

				// sums
				upd("UpdateItem existing SET a = :v, b = :w (204799+204800 = 409599, + names 2 = 409601), failing condition", szKey("a", "1"), "SET a = :v, b = :w", Obj(":v", S(szA(204799)), ":w", S(szA(204800))), cond()...)
				upd("UpdateItem existing SET a = :v, b = :w (204799+204799 + names 2 = 409600), failing condition", szKey("a", "1"), "SET a = :v, b = :w", Obj(":v", S(szA(204799)), ":w", S(szA(204799))), cond()...)

				// in TransactWriteItems
				failingTx := func(label string, expr string, vals Raw, condition string) {
					szTxUpdate(p, label, t, szKey("a", "1"), expr, vals, condition, "")
				}

				failingTx("Transact Update SET n = :v (409600 bytes), failing condition", "SET n = :v", Obj(":v", S(szA(409600))), failing)
				failingTx("Transact Update SET n = :v (409599 bytes), failing condition", "SET n = :v", Obj(":v", S(szA(409599))), failing)
				failingTx("Transact Update SET n = :v (409600 bytes), no condition", "SET n = :v", Obj(":v", S(szA(409600))), "")
				failingTx("Transact Update SET n = :s, unused :w of 409600 bytes, failing condition", "SET n = :s", Obj(":s", S("x"), ":w", S(szA(409600))), failing)
			},
		},

		Case{
			Name:  "SizeAttributeName",
			Issue: "#344/#320: PutItem attribute names of 50000..409601 bytes",
			Run: func(p *Probe) {
				t := p.SimpleTable("", true)

				put := func(label string, item Raw) {
					r := szPut(p, label, t, item)
					p.Note("  (response bytes %d)", len(r.Raw))
				}
				top := func(n int) Raw { return Obj("pk", S("a"), "sk", S("2"), szA(n), S("x")) }
				nested := func(n int) Raw {
					return Obj("pk", S("a"), "sk", S("2"), "m", Obj("M", Obj(szA(n), S("x"))))
				}

				for _, n := range []int{50000, 50001, 65535, 65536, 100000} {
					put(fmt.Sprintf("PutItem top-level name of %d bytes", n), top(n))
				}

				put("PutItem nested (map key) name of 65535 bytes", nested(65535))
				put("PutItem nested (map key) name of 65536 bytes", nested(65536))
				put("PutItem top-level name of 409601 bytes (item over 400 KB)", top(409601))

				r := p.Call("GetItem", Obj("TableName", t, "Key", szKey("a", "2")))
				p.Note("GetItem a/2 (last stored item) -> %s, response bytes %d", r.Short(), len(r.Raw))
			},
		},

		Case{
			Name:  "SizeExpressionTotal",
			Issue: "#140/#386: expression text + names + values over 1 MiB / 2 MiB",
			Run: func(p *Probe) {
				t := p.SimpleTable("", false)

				scan := func(label, filter string, names, vals Raw) {
					kv := []any{"TableName", t, "FilterExpression", filter}
					if names != "" {
						kv = append(kv, "ExpressionAttributeNames", names)
					}

					if vals != "" {
						kv = append(kv, "ExpressionAttributeValues", vals)
					}

					r := p.Call("Scan", Obj(kv...))
					p.Note("%s -> %s", label, r.Short())
				}

				scan("Scan a = :v, :v = 1200000 bytes S (expression 6 + values ~1.2 MB)", "a = :v", "", Obj(":v", S(szA(1200000))))

				// names: 20 aliases of 65000 bytes (1.3 MB), all used
				nameEntries := []any{}
				cond := []string{}

				for i := range 20 {
					alias := fmt.Sprintf("#n%d", i)
					nameEntries = append(nameEntries, alias, fmt.Sprintf("%02d", i)+szA(64998))
					cond = append(cond, "attribute_exists("+alias+")")
				}

				names := Obj(nameEntries...)
				names20 := strings.Join(cond, " AND ")

				scan("Scan 20 names of 65000 bytes (1.3 MB), values :v = 'x' (names alone over 1 MiB, under 2 MiB)", names20+" AND a = :v", names, Obj(":v", S("x")))
				scan("Scan 20 names of 65000 bytes (1.3 MB) + :v of 1200000 bytes (names and values each under 2 MiB, 2.5 MB together)", names20+" AND a = :v", names, Obj(":v", S(szA(1200000))))
				scan("Scan :v of 1100000 + :w of 900000 bytes (2.0 MB in two values, one map under 2 MiB)", "a = :v AND a = :w", "", Obj(":v", S(szA(1100000)), ":w", S(szA(900000))))
				scan("Scan :v of 1048577 bytes (just over 1 MiB), expression a = :v", "a = :v", "", Obj(":v", S(szA(1048577))))
				scan("Scan :v of 1048000 bytes (just under 1 MiB, expression and name sizes add little), expression a = :v", "a = :v", "", Obj(":v", S(szA(1048000))))
				scan("Scan :v of 2097150 bytes (name 2 + value = 2 MiB exactly)", "a = :v", "", Obj(":v", S(szA(2097150))))
				scan("Scan :v of 2097151 bytes (2 MiB + 1)", "a = :v", "", Obj(":v", S(szA(2097151))))
				scan("Scan :v of 2200000 bytes", "a = :v", "", Obj(":v", S(szA(2200000))))

				// expression text over 4 KB
				text := func(n int) string {
					s := "a = :v"
					for len(s)+len(" AND a = :v") <= n {
						s += " AND a = :v"
					}

					return s + strings.Repeat(" ", n-len(s))
				}

				scan("Scan expression text of 4096 bytes (padded with trailing spaces)", text(4096), "", Obj(":v", S("x")))
				scan("Scan expression text of 4097 bytes (padded with trailing spaces)", text(4097), "", Obj(":v", S("x")))
			},
		},

		Case{
			Name:  "SizeNumberSetValues",
			Issue: "#386/#394: number set size toward 2 MiB of ExpressionAttributeValues",
			Run: func(p *Probe) {
				t := p.SimpleTable("", false)

				// set of count 38-digit numbers (1, 36 digits, 7), 38 bytes of text each
				scan := func(count int) Resp {
					var sb strings.Builder

					sb.WriteString(`{"TableName":`)
					fmt.Fprintf(&sb, "%q", t)
					sb.WriteString(`,"FilterExpression":"a = :v","ExpressionAttributeValues":{":v":{"NS":[`)

					for i := range count {
						if i > 0 {
							sb.WriteByte(',')
						}

						fmt.Fprintf(&sb, `"1%036d7"`, i)
					}

					sb.WriteString(`]}}}`)

					r := p.Call("Scan", Raw(sb.String()))
					p.Note("Scan a = :v, :v = NS of %d numbers of 38 digits (%d bytes of digits) -> %s", count, count*38, r.Short())

					return r
				}

				for _, n := range []int{50000, 55300, 79000} {
					scan(n)
				}

				// if 3 MB of text passed, look for where the limit sits (encoded ~20 bytes a number)
				r := scan(79000)
				if r.OK() || !strings.Contains(r.Message, "exceeds max size") {
					for _, n := range []int{102000, 108000, 158000} {
						scan(n)
					}
				}
			},
		},

		Case{
			Name:  "SizeBackfillStrings",
			Issue: "#274: GSI backfill over items with oversized S index keys, wrong type, empty string",
			Slow:  true,
			Run: func(p *Probe) {
				szBackfill(p, "S", func(n int) Raw { return S(szA(n)) }, "S")
			},
		},

		Case{
			Name:  "SizeBackfillBinary",
			Issue: "#274: GSI backfill over items with oversized B index keys",
			Slow:  true,
			Run: func(p *Probe) {
				szBackfill(p, "B", func(n int) Raw { return B(make([]byte, n)) }, "B")
			},
		},
	)
}

// szBackfill puts items whose attributes h and r are, or are not, valid keys of a new global
// index (hash h, range r, type typ), creates the index and probes what it holds.
func szBackfill(p *Probe, typ string, val func(n int) Raw, attrType string) {
	t := p.SimpleTable("", false)
	// SimpleTable keys on pk; the items use pk as their id
	id := S

	one := val(1)
	wrong := N("5")

	type it struct {
		id   string
		h, r Raw
	}

	items := []it{
		{"ok", one, one},
		{"hLimit", val(2048), one},
		{"hOver", val(2049), one},
		{"rLimit", one, val(1024)},
		{"rOver", one, val(1025)},
		{"hWrongType", wrong, one},
		{"rWrongType", one, wrong},
		{"hNone", "", one},
		{"rNone", one, ""},
	}

	if typ == "S" {
		empty := S("")
		items = append(items,
			it{"hEmpty", empty, one},
			it{"rEmpty", one, empty},
			it{"hMultiLimit", S(strings.Repeat("é", 1024)), one},
			it{"hMultiOver", S(strings.Repeat("é", 1025)), one},
		)
	}

	violators := []string{}

	for _, x := range items {
		kv := []any{"pk", id(x.id)}
		if x.h != "" {
			kv = append(kv, "h", x.h)
		}

		if x.r != "" {
			kv = append(kv, "r", x.r)
		}

		r := szPut(p, "setup PutItem "+x.id, t, Obj(kv...))
		if !r.OK() {
			p.Fatalf("setup put %s failed", x.id)
		}

		if x.id != "ok" && !strings.HasSuffix(x.id, "Limit") && !strings.HasSuffix(x.id, "None") {
			violators = append(violators, x.id)
		}
	}

	r := p.Call("UpdateTable", Obj(
		"TableName", t,
		"AttributeDefinitions", Arr(Obj("AttributeName", "h", "AttributeType", attrType), Obj("AttributeName", "r", "AttributeType", attrType)),
		"GlobalSecondaryIndexUpdates", Arr(Obj("Create", Obj(
			"IndexName", "by-hr",
			"KeySchema", Arr(Obj("AttributeName", "h", "KeyType", "HASH"), Obj("AttributeName", "r", "KeyType", "RANGE")),
			"Projection", Obj("ProjectionType", "ALL"),
		))),
	))
	p.Note("UpdateTable create GSI by-hr (h, r : %s) -> %s", attrType, r.Short())

	if !r.OK() {
		p.Fatalf("UpdateTable failed")
	}

	p.WaitActive(t)

	d := p.Describe(t)
	p.Note("DescribeTable after ACTIVE: ItemCount=%v TableStatus=%v GlobalSecondaryIndexes=%s", d["ItemCount"], d["TableStatus"], Pretty(d["GlobalSecondaryIndexes"]))

	r = p.Call("Scan", Obj("TableName", t, "IndexName", "by-hr"))
	items2, _ := r.JSON["Items"].([]any)
	got := []string{}

	for _, x := range items2 {
		m, _ := x.(map[string]any)
		pk, _ := m["pk"].(map[string]any)
		s, _ := pk["S"].(string)
		got = append(got, s)
	}

	sort.Strings(got)
	p.Note("Scan of index by-hr -> %s, Count=%v ScannedCount=%v ids=%v", r.Short(), r.JSON["Count"], r.JSON["ScannedCount"], got)

	r = p.Call("Scan", Obj("TableName", t))
	p.Note("Scan of table -> %s, Count=%v", r.Short(), r.JSON["Count"])

	for _, v := range violators {
		szUpdate(p, "UpdateItem "+v+" SET x = :v (another attribute)", t, Obj("pk", S(v)), "SET x = :v", Obj(":v", S("1")))
	}

	for _, v := range []string{"hOver", "rOver", "hWrongType"} {
		r = p.Call("DeleteItem", Obj("TableName", t, "Key", Obj("pk", S(v))))
		p.Note("DeleteItem %s -> %s", v, r.Short())
	}

	r = p.Call("Scan", Obj("TableName", t, "IndexName", "by-hr"))
	items2, _ = r.JSON["Items"].([]any)
	got = got[:0]

	for _, x := range items2 {
		m, _ := x.(map[string]any)
		pk, _ := m["pk"].(map[string]any)
		s, _ := pk["S"].(string)
		got = append(got, s)
	}

	sort.Strings(got)
	p.Note("Scan of index by-hr after updates and deletes -> %s ids=%v", r.Short(), got)
}

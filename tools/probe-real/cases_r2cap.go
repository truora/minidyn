package main

import (
	"fmt"
	"strings"
	"time"
)

func init() {
	register(
		Case{Name: "R2CapScanOnDemand", Issue: "#211 Scan billing rule: per item vs per partition, on-demand", Run: func(p *Probe) { r2capScanRule(p, false) }},
		Case{Name: "R2CapScanProvisioned", Issue: "#211 Scan billing rule: per item vs per partition, provisioned 5/5", Run: func(p *Probe) { r2capScanRule(p, true) }},
		Case{Name: "R2CapConditionCheckBilling", Issue: "#224 transactional ConditionCheck billing by item size, index writes", Run: r2capConditionCheck},
		Case{Name: "R2CapTokenReplayBilling", Issue: "#345 first call vs replay billing of a TransactWriteItems", Run: r2capTokenReplay},
		Case{Name: "R2CapTokenWindow", Issue: "#345 idempotency window: replay at +6 and +11 minutes, extension", Slow: true, Run: r2capTokenWindow},
	)
}

// r2capCCText prints a ConsumedCapacity value (object or array) without TableName, so
// tallies of repeats on one table stay short.
func r2capCCText(v any) string {
	strip := func(m map[string]any) map[string]any {
		out := map[string]any{}

		for k, x := range m {
			if k != "TableName" {
				out[k] = x
			}
		}

		return out
	}

	switch x := v.(type) {
	case map[string]any:
		return Pretty(strip(x))
	case []any:
		parts := make([]string, 0, len(x))

		for _, e := range x {
			if m, ok := e.(map[string]any); ok {
				parts = append(parts, Pretty(strip(m)))
			}
		}

		return "[" + strings.Join(parts, " ; ") + "]"
	default:
		return "none"
	}
}

func r2capSum(r Resp) string {
	if !r.OK() {
		return r.Short()
	}

	return fmt.Sprintf("Count=%v Scanned=%v CC=%s", r.JSON["Count"], r.JSON["ScannedCount"], r2capCCText(r.JSON["ConsumedCapacity"]))
}

func r2capTxSum(r Resp) string {
	if !r.OK() {
		return r.Short()
	}

	return "200 CC=" + r2capCCText(r.JSON["ConsumedCapacity"])
}

// ---- 1. Scan billing rule ------------------------------------------------------------------
//
// Rules: (a) every item rounded up on its own (4 KB units, 0.5 minimum per item for
// eventual reads); (b) sizes summed per partition (or per internal page), 0.5 minimum per
// partition.
//
//	shape                          (a) eventual   (b) eventual
//	empty table, empty GSI         0              0.5 (or 2, one per page/partition)
//	12 tiny items, ONE pk          6              0.5 (one partition: 1.2 KB = 1 unit = 0.5)
//	12 tiny items, 12 pks          6              up to 6 (one 0.5 per partition)
//	3 items 1.5 KB, ONE pk         1.5            0.5 (4.5 KB = 2 units strongly = 1 eventual)
//
// ConsistentRead doubles every number. Query of the same shapes is the reference: a Query
// sums the pk's items, so a Query of the 12-item pk is 0.5 and of the 3x1.5 KB pk is 1.

func r2capScanTable(p *Probe, label string, provisioned bool) string {
	name := p.TableName(label)
	gsi := Obj("IndexName", "by-g",
		"KeySchema", Arr(Obj("AttributeName", "g", "KeyType", "HASH"), Obj("AttributeName", "sk", "KeyType", "RANGE")),
		"Projection", Obj("ProjectionType", "KEYS_ONLY"))
	body := []any{
		"TableName", name,
		"AttributeDefinitions", Arr(
			Obj("AttributeName", "pk", "AttributeType", "S"), Obj("AttributeName", "sk", "AttributeType", "S"),
			Obj("AttributeName", "g", "AttributeType", "S")),
		"KeySchema", Arr(Obj("AttributeName", "pk", "KeyType", "HASH"), Obj("AttributeName", "sk", "KeyType", "RANGE")),
	}

	if provisioned {
		pt := Obj("ReadCapacityUnits", 5, "WriteCapacityUnits", 5)
		gsi = Obj("IndexName", "by-g",
			"KeySchema", Arr(Obj("AttributeName", "g", "KeyType", "HASH"), Obj("AttributeName", "sk", "KeyType", "RANGE")),
			"Projection", Obj("ProjectionType", "KEYS_ONLY"), "ProvisionedThroughput", pt)
		body = append(body, "BillingMode", "PROVISIONED", "ProvisionedThroughput", pt)
	} else {
		body = append(body, "BillingMode", "PAY_PER_REQUEST")
	}

	body = append(body, "GlobalSecondaryIndexes", Arr(gsi))
	p.CreateTable(name, Obj(body...), "by-g")

	return name
}

func r2capWaitIndex(p *Probe, table string, n int) {
	for range 60 {
		r := p.Call("Scan", Obj("TableName", table, "IndexName", "by-g", "Select", "COUNT"))
		if r.OK() && fmt.Sprint(r.JSON["Count"]) == fmt.Sprint(n) {
			return
		}

		time.Sleep(2 * time.Second)
	}

	p.Fatalf("index of %s never showed %d items", table, n)
}

func r2capScanRule(p *Probe, provisioned bool) {
	shapes := []struct {
		label    string
		n        int
		pk       func(i int) string // table partition key of item i
		g        func(i int) string // index partition key of item i
		dLen     int
		queryPK  string
		queryGSI string
	}{
		{"empty", 0, nil, nil, 0, "p", "g"},
		{"onepk-tiny", 12, func(int) string { return "p" }, func(int) string { return "g" }, 50, "p", "g"},
		{"twelvepk-tiny", 12, func(i int) string { return fmt.Sprintf("k%02d", i) }, func(i int) string { return fmt.Sprintf("g%02d", i) }, 50, "k01", "g01"},
		{"onepk-1500B", 3, func(int) string { return "p" }, func(int) string { return "g" }, 1500, "p", "g"},
	}

	for _, sh := range shapes {
		t := r2capScanTable(p, sh.label, provisioned)

		for i := 1; i <= sh.n; i++ {
			capPut(p, t, Obj("pk", capStr(sh.pk(i)), "sk", capStr(fmt.Sprintf("s%02d", i)), "g", capStr(sh.g(i)),
				"d", capStr(strings.Repeat("x", sh.dLen))))
		}

		r2capWaitIndex(p, t, sh.n)
		p.Note("=== shape %s: %d items, provisioned=%v (table %s) ===", sh.label, sh.n, provisioned, t)

		gap := 200 * time.Millisecond
		keyQ := func(extra ...any) Raw {
			return Obj(append([]any{
				"TableName", t, "KeyConditionExpression", "pk = :k",
				"ExpressionAttributeValues", Obj(":k", capStr(sh.queryPK)),
			}, extra...)...)
		}
		idxQ := func(mode string) Raw {
			return Obj("TableName", t, "IndexName", "by-g", "KeyConditionExpression", "g = :k",
				"ExpressionAttributeValues", Obj(":k", capStr(sh.queryGSI)), "ReturnConsumedCapacity", mode)
		}

		for _, mode := range []string{"TOTAL", "INDEXES"} {
			p.Repeat(3, gap, sh.label+" Scan TABLE eventual "+mode, "Scan", Obj("TableName", t, "ReturnConsumedCapacity", mode), r2capSum)
		}

		p.Repeat(3, gap, sh.label+" Scan TABLE ConsistentRead TOTAL", "Scan",
			Obj("TableName", t, "ConsistentRead", true, "ReturnConsumedCapacity", "TOTAL"), r2capSum)

		for _, mode := range []string{"TOTAL", "INDEXES"} {
			p.Repeat(3, gap, sh.label+" Scan INDEX by-g "+mode, "Scan",
				Obj("TableName", t, "IndexName", "by-g", "ReturnConsumedCapacity", mode), r2capSum)
		}

		p.Repeat(3, gap, sh.label+" Query TABLE pk="+sh.queryPK+" eventual TOTAL", "Query", keyQ("ReturnConsumedCapacity", "TOTAL"), r2capSum)
		p.Repeat(3, gap, sh.label+" Query TABLE pk="+sh.queryPK+" ConsistentRead TOTAL", "Query",
			keyQ("ConsistentRead", true, "ReturnConsumedCapacity", "TOTAL"), r2capSum)

		for _, mode := range []string{"TOTAL", "INDEXES"} {
			p.Repeat(3, gap, sh.label+" Query INDEX g="+sh.queryGSI+" "+mode, "Query", idxQ(mode), r2capSum)
		}
	}
}

// ---- 2. ConditionCheck billing -------------------------------------------------------------
//
// Round 1: a 20 KB item gave 40 and a small item 2, which fits a write bill:
// 2 x ceil(size / 1 KB). Read-style prediction would be 2 x ceil(size / 4 KB) x 1 (strong).
//
//	item          write-style (WCU x2)   read-style (RCU strong x2)
//	5 KB          ~10                    4
//	9 KB          ~18                    6
//
// The item with a GSI key (g) tells whether index writes are added to a ConditionCheck
// (the check writes nothing, so none expected). Reference puts show the index write.

func r2capConditionCheck(p *Probe) {
	t := p.TableName("t")
	p.CreateTable(t, Obj(
		"TableName", t, "BillingMode", "PAY_PER_REQUEST",
		"AttributeDefinitions", Arr(Obj("AttributeName", "id", "AttributeType", "S"), Obj("AttributeName", "g", "AttributeType", "S")),
		"KeySchema", Arr(Obj("AttributeName", "id", "KeyType", "HASH")),
		"GlobalSecondaryIndexes", Arr(Obj("IndexName", "by-g",
			"KeySchema", Arr(Obj("AttributeName", "g", "KeyType", "HASH")), "Projection", Obj("ProjectionType", "ALL"))),
	), "by-g")

	capPut(p, t, Obj("id", capStr("i5"), "d", capStr(strings.Repeat("x", 5000))))
	capPut(p, t, Obj("id", capStr("i9"), "d", capStr(strings.Repeat("x", 9000))))
	capPut(p, t, Obj("id", capStr("g5"), "g", capStr("gv"), "d", capStr(strings.Repeat("x", 5000))))
	capPut(p, t, Obj("id", capStr("g9"), "g", capStr("gv9"), "d", capStr(strings.Repeat("x", 9000))))
	capPut(p, t, Obj("id", capStr("small"), "d", capStr("x")))

	r2capWaitIndex2(p, t, 2)

	check := func(id string) Raw {
		return Obj("ConditionCheck", Obj("TableName", t, "Key", capID(id), "ConditionExpression", "attribute_exists(id)"))
	}
	put := func(id string, size int, g string) Raw {
		kv := []any{"id", capStr(id), "d", capStr(strings.Repeat("x", size))}
		if g != "" {
			kv = append(kv, "g", capStr(g))
		}

		return Obj("Put", Obj("TableName", t, "Item", Obj(kv...)))
	}

	run := func(label string, items ...any) {
		for _, mode := range []string{"TOTAL", "INDEXES"} {
			p.Repeat(3, 300*time.Millisecond, label+" mode="+mode, "TransactWriteItems",
				Obj("ReturnConsumedCapacity", mode, "TransactItems", Arr(items...)), r2capTxSum)
		}
	}

	run("check 5 KB item alone", check("i5"))
	run("check 9 KB item alone", check("i9"))
	run("check 5 KB item that has a GSI key", check("g5"))
	run("check 9 KB item that has a GSI key", check("g9"))
	run("check small item alone (reference)", check("small"))
	run("check 5 KB + check 9 KB", check("i5"), check("i9"))
	run("reference: Put of 5 KB item without GSI key", put("w5", 5000, ""))
	run("reference: Put of 5 KB item with GSI key", put("w5g", 5000, "gw"))
	run("reference: Put of 9 KB item without GSI key", put("w9", 9000, ""))

	for _, mode := range []string{"TOTAL", "INDEXES"} {
		p.Repeat(3, 300*time.Millisecond, "reference: TransactGetItems 5 KB mode="+mode, "TransactGetItems",
			Obj("ReturnConsumedCapacity", mode, "TransactItems", Arr(Obj("Get", Obj("TableName", t, "Key", capID("i5"))))), r2capTxSum)
	}
}

// r2capWaitIndex2 waits for the by-g index of a table whose index key is g alone.
func r2capWaitIndex2(p *Probe, table string, n int) { r2capWaitIndex(p, table, n) }

// ---- 3. Token replay billing ---------------------------------------------------------------
//
// ReturnConsumedCapacity is part of the idempotency parameters (round 1: a repeat that only
// changed TOTAL to INDEXES was an IdempotentParameterMismatchException), so each mode gets
// its own token and its own first call.
//
// Docs prediction: first call 2 x (5 + 9) = 28 write units (ceil by KB: 2 x (5 + 9)); a
// replay bills reads: about 2 x (2 + 3) = 10 read units. Round 1 showed a replay billing
// ReadCapacityUnits equal to the first call's write number.

func r2capTokenReplay(p *Probe) {
	t := p.TableName("t")
	p.CreateTable(t, Obj(
		"TableName", t, "BillingMode", "PAY_PER_REQUEST",
		"AttributeDefinitions", Arr(Obj("AttributeName", "pk", "AttributeType", "S"), Obj("AttributeName", "g", "AttributeType", "S")),
		"KeySchema", Arr(Obj("AttributeName", "pk", "KeyType", "HASH")),
		"GlobalSecondaryIndexes", Arr(Obj("IndexName", "by-g",
			"KeySchema", Arr(Obj("AttributeName", "g", "KeyType", "HASH")), "Projection", Obj("ProjectionType", "ALL"))),
	), "by-g")

	for _, withG := range []bool{false, true} {
		for _, mode := range []string{"TOTAL", "INDEXES"} {
			for trial := 1; trial <= 3; trial++ {
				id5 := fmt.Sprintf("a-%v-%s-%d", withG, mode, trial)
				id9 := fmt.Sprintf("b-%v-%s-%d", withG, mode, trial)
				i5 := []any{"pk", capStr(id5), "d", capStr(strings.Repeat("x", 5000))}
				i9 := []any{"pk", capStr(id9), "d", capStr(strings.Repeat("x", 9000))}

				if withG {
					i5 = append(i5, "g", capStr("g"+id5))
					i9 = append(i9, "g", capStr("g"+id9))
				}

				tok := fmt.Sprintf("r2cap-%d-%d", trial, time.Now().UnixNano())
				req := Obj("ClientRequestToken", tok,
					"ReturnConsumedCapacity", mode, "TransactItems", Arr(
						Obj("Put", Obj("TableName", t, "Item", Obj(i5...))),
						Obj("Put", Obj("TableName", t, "Item", Obj(i9...)))))
				label := fmt.Sprintf("gsiKey=%v %s trial %d", withG, mode, trial)

				p.Note("%s first call -> %s", label, r2capTxSum(p.Call("TransactWriteItems", req)))
				p.Note("%s repeat 1 -> %s", label, r2capTxSum(p.Call("TransactWriteItems", req)))
				p.Note("%s repeat 2 -> %s", label, r2capTxSum(p.Call("TransactWriteItems", req)))

				if trial == 1 && mode == "TOTAL" && !withG {
					// the same token with the mode switched: the round 1 mismatch, once more
					other := Obj("ClientRequestToken", tok,
						"ReturnConsumedCapacity", "INDEXES", "TransactItems", Arr(
							Obj("Put", Obj("TableName", t, "Item", Obj(i5...))),
							Obj("Put", Obj("TableName", t, "Item", Obj(i9...)))))
					p.Note("%s same token, mode switched to INDEXES -> %s", label, r2capTxSum(p.Call("TransactWriteItems", other)))
				}
			}
		}
	}
}

// ---- 4. Token window -----------------------------------------------------------------------
//
// Items: counters bumped by UpdateItem ADD n 1 inside the transaction, so a second
// application shows as n = 2. Tokens:
//   T: first call t0, repeat at +6 min, repeat at +11 min
//   U: first call t0, repeat only at +11 min (no extension possible)
//   F: fresh token at +11 min, control that the transaction does apply (n = 1)
//
// If the window is 10 min from the first call and a replay does not extend it: T and U are
// re-applied at +11 (n = 2), T's +6 repeat is a replay (n stays 1). If a replay extends the
// window: T stays n = 1 at +11 and U goes to 2. If the window is longer than 11 min: both
// stay at 1.

func r2capTokenWindow(p *Probe) {
	t := p.SimpleTable("t", false)
	tokT := fmt.Sprintf("r2cap-win-T-%d", time.Now().UnixNano())
	tokU := fmt.Sprintf("r2cap-win-U-%d", time.Now().UnixNano())

	bump := func(id string) Raw {
		return Obj("Update", Obj("TableName", t, "Key", Obj("pk", S(id)), "UpdateExpression", "ADD n :one",
			"ExpressionAttributeValues", Obj(":one", N("1"))))
	}
	call := func(label, tok, id string) {
		r := p.Call("TransactWriteItems", Obj("ClientRequestToken", tok, "ReturnConsumedCapacity", "TOTAL", "TransactItems", Arr(bump(id))))
		p.Note("%s [%s] -> %s", label, time.Now().UTC().Format(time.RFC3339), r2capTxSum(r))
	}
	get := func(label string, ids ...string) {
		parts := make([]string, 0, len(ids))

		for _, id := range ids {
			r := p.Call("GetItem", Obj("TableName", t, "Key", Obj("pk", S(id)), "ConsistentRead", true))
			n := "absent"

			if it, ok := r.JSON["Item"].(map[string]any); ok {
				n = Pretty(it["n"])
			}

			parts = append(parts, fmt.Sprintf("%s.n=%s", id, n))
		}

		p.Note("  after %s: %s", label, strings.Join(parts, " "))
	}

	start := time.Now()

	call("t0: T first call", tokT, "T")
	call("t0: U first call", tokU, "U")
	get("t0", "T", "U", "F")

	time.Sleep(6 * time.Minute)
	call("+6 min: T repeat", tokT, "T")
	get(fmt.Sprintf("+6 min (%s since t0)", time.Since(start).Round(time.Second)), "T", "U", "F")

	time.Sleep(5 * time.Minute)
	call("+11 min: T repeat", tokT, "T")
	call("+11 min: U repeat", tokU, "U")
	call("+11 min: F fresh token", fmt.Sprintf("r2cap-win-F-%d", time.Now().UnixNano()), "F")
	get(fmt.Sprintf("+11 min (%s since t0)", time.Since(start).Round(time.Second)), "T", "U", "F")
}

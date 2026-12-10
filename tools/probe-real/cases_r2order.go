package main

import (
	"fmt"
	"sort"
	"strings"
	"time"
)

// Round 2, group "order": validation order questions of #224 settled with repeats.

func init() {
	register(
		Case{Name: "R2OrderConsumedCapacityFOO", Issue: "#243/#448 where ReturnConsumedCapacity FOO is checked, 10 repeats per pair", Run: r2oFOO},
		Case{Name: "R2OrderRVOCCF", Issue: "#439 ReturnValuesOnConditionCheckFailure order, 10 repeats", Run: r2oRVO},
		Case{Name: "R2OrderTxnReasons", Issue: "#414 other items' reasons in a cancelled transaction, 5 repeats", Run: r2oReasons},
		Case{Name: "R2OrderTwo500s", Issue: "the two 500s, 3 spaced tries each", Slow: true, Run: r2oTwo500s},
		Case{Name: "R2OrderBatchGetARN", Issue: "#348 BatchGetItem one table by name and ARN: random per request?", Run: r2oBatchGet},
		Case{Name: "R2OrderUpdateSize", Issue: "#320 UpdateItem size check vs unused values; do name bytes count", Run: r2oUpdateSize},
		Case{Name: "R2OrderAttrName", Issue: "#344 attribute name length vs item size; multibyte names", Run: r2oAttrName},
	)
}

// r2oSum is a short text of an answer: the error, or "200" and the start of the body.
func r2oSum(r Resp) string {
	if !r.OK() {
		return r.Short()
	}

	s := r.Raw
	if len(s) > 200 {
		s = s[:200] + "..."
	}

	return "200 " + s
}

// ---- Question 1 ---------------------------------------------------------------------------

// r2oClassify says, for the answers of a pair with ReturnConsumedCapacity FOO, who won.
func r2oClassify(tally map[string]int) string {
	cls := map[string]int{}

	for k, n := range tally {
		c := "OTHER"

		if strings.Contains(k, "returnConsumedCapacity") {
			c = "FOO"

			if strings.Contains(k, "validation errors detected") {
				c = "FOO+other(aggregated)"
			}
		}

		cls[c] += n
	}

	keys := make([]string, 0, len(cls))
	for k := range cls {
		keys = append(keys, k)
	}

	sort.Strings(keys)

	parts := make([]string, len(keys))
	for i, k := range keys {
		parts[i] = fmt.Sprintf("%s x%d", k, cls[k])
	}

	return strings.Join(parts, ", ")
}

// Rules separated: (A) FOO is checked in the same early stage as other enum/range constraints
// and wins over later failures; (B) FOO is checked after some failures (they win). Each pair
// sends the other failure alone with mode NONE as the control (it must fail: a 200 proves
// nothing), then the same request with FOO ten times. A pair is "FOO x10" when FOO always wins.
func r2oFOO(p *Probe) { //nolint:gocognit // one probe script
	t := capIDTable(p, "t")
	capPut(p, t, Obj("id", capStr("k1"), "name", capStr("x"), "type", capStr("grass")))

	var fooWins, aggregated, otherWins, badControls []string

	pair := func(label, op string, mk func(mode string) Raw) {
		ctl := p.Call(op, mk("NONE"))
		p.Note("[control NONE] %s -> %s", label, r2oSum(ctl))

		if ctl.OK() {
			badControls = append(badControls, label)
		}

		tally := p.Repeat(10, 0, "FOO "+label, op, mk("FOO"), nil)
		cls := r2oClassify(tally)
		p.Note("PAIR %s => %s", label, cls)

		switch cls {
		case "FOO x10":
			fooWins = append(fooWins, label)
		case "FOO+other(aggregated) x10":
			aggregated = append(aggregated, label)
		default:
			otherWins = append(otherWins, label+" ["+cls+"]")
		}
	}

	rc := func(kv ...any) func(string) Raw {
		return func(m string) Raw {
			all := append(append([]any{}, kv...), "ReturnConsumedCapacity", m)

			return Obj(all...)
		}
	}

	text := Obj(":v", capStr("y"))
	number := Obj(":v", N("1"))
	notExists := "attribute_not_exists(id)"
	key := capID("k1")

	// ---- round-1 pairs, now repeated
	pair("PutItem condition fails (item exists)", "PutItem",
		rc("TableName", t, "Item", Obj("id", capStr("k1"), "name", capStr("new")), "ConditionExpression", notExists))
	pair("PutItem attribute_exists on missing item", "PutItem",
		rc("TableName", t, "Item", Obj("id", capStr("zz")), "ConditionExpression", "attribute_exists(id)"))
	pair("UpdateItem condition fails", "UpdateItem",
		rc("TableName", t, "Key", key, "UpdateExpression", "SET a = :v", "ConditionExpression", notExists, "ExpressionAttributeValues", text))
	pair("UpdateItem runtime error (SET a = b + :v, b missing)", "UpdateItem",
		rc("TableName", t, "Key", key, "UpdateExpression", "SET a = b + :v", "ExpressionAttributeValues", number))
	pair("UpdateItem runtime error on missing item", "UpdateItem",
		rc("TableName", t, "Key", capID("nope"), "UpdateExpression", "SET a = b + :v", "ExpressionAttributeValues", number))
	pair("UpdateItem runtime error after passing condition", "UpdateItem",
		rc("TableName", t, "Key", key, "UpdateExpression", "SET a = b + :v", "ConditionExpression", "attribute_exists(id)", "ExpressionAttributeValues", number))
	pair("DeleteItem condition fails", "DeleteItem", rc("TableName", t, "Key", key, "ConditionExpression", notExists))

	put := func(id string) Raw { return Obj("PutRequest", Obj("Item", capID(id))) }
	del := func(id string) Raw { return Obj("DeleteRequest", Obj("Key", capID(id))) }
	batch := func(table string, reqs ...any) func(string) Raw {
		return rc("RequestItems", Obj(table, Arr(reqs...)))
	}

	pair("BatchWriteItem item without key", "BatchWriteItem", batch(t, put("ok"), Obj("PutRequest", Obj("Item", Obj("name", capStr("x"))))))
	pair("BatchWriteItem delete wrong key type", "BatchWriteItem", batch(t, put("ok"), Obj("DeleteRequest", Obj("Key", Obj("id", N("1"))))))
	pair("BatchWriteItem missing table", "BatchWriteItem", batch("missing-table", put("ok")))
	pair("BatchWriteItem duplicate keys", "BatchWriteItem", batch(t, put("d"), del("d")))

	tooMany := make([]any, 26)
	for i := range tooMany {
		tooMany[i] = put(fmt.Sprint(i))
	}

	pair("BatchWriteItem 26 requests", "BatchWriteItem", batch(t, tooMany...))
	pair("BatchWriteItem empty request list", "BatchWriteItem", batch(t))

	tput := func(table, id string) Raw { return Obj("Put", Obj("TableName", table, "Item", capID(id))) }
	tx := func(items ...any) func(string) Raw { return rc("TransactItems", Arr(items...)) }

	pair("Transact invalid number", "TransactWriteItems",
		tx(tput(t, "ok"), Obj("Put", Obj("TableName", t, "Item", Obj("id", capStr("n"), "n", N("abc"))))))
	pair("Transact missing table", "TransactWriteItems", tx(tput(t, "ok"), tput("missing-table", "m")))
	pair("Transact put condition fails", "TransactWriteItems",
		tx(tput(t, "ok"), Obj("Put", Obj("TableName", t, "Item", capID("k1"), "ConditionExpression", notExists))))
	pair("Transact ConditionCheck fails", "TransactWriteItems",
		tx(tput(t, "ok"), Obj("ConditionCheck", Obj("TableName", t, "Key", key, "ConditionExpression", notExists))))
	pair("Transact update condition fails", "TransactWriteItems",
		tx(tput(t, "ok"), Obj("Update", Obj("TableName", t, "Key", key, "UpdateExpression", "SET a = :v", "ConditionExpression", notExists, "ExpressionAttributeValues", text))))
	pair("Transact delete condition fails", "TransactWriteItems",
		tx(tput(t, "ok"), Obj("Delete", Obj("TableName", t, "Key", key, "ConditionExpression", notExists))))
	// round 1 answered 200 here (a Put without a condition ignores the names): a condition makes the name really unused
	pair("Transact unused name (Put WITH a condition; fixed control)", "TransactWriteItems",
		tx(tput(t, "ok"), Obj("Put", Obj("TableName", t, "Item", capID("u"), "ConditionExpression", notExists, "ExpressionAttributeNames", Obj("#n", "name")))))
	pair("Transact unused value (Put with a condition)", "TransactWriteItems",
		tx(tput(t, "ok"), Obj("Put", Obj("TableName", t, "Item", capID("u"), "ConditionExpression", notExists, "ExpressionAttributeValues", text))))
	pair("Transact duplicate target", "TransactWriteItems", tx(tput(t, "d"), tput(t, "d")))
	pair("Transact two operations in one item", "TransactWriteItems",
		tx(tput(t, "ok"), Obj("Put", Obj("TableName", t, "Item", capID("two")), "Delete", Obj("TableName", t, "Key", capID("two")))))
	pair("Transact empty list", "TransactWriteItems", tx())

	many := make([]any, 101)
	for i := range many {
		many[i] = tput(t, fmt.Sprint(i))
	}

	pair("Transact 101 items", "TransactWriteItems", tx(many...))

	// ---- pairs never tried
	bogus := "BOGUS"
	pair("PutItem ReturnValuesOnConditionCheckFailure BOGUS", "PutItem",
		rc("TableName", t, "Item", capID("k1"), "ConditionExpression", notExists, "ReturnValuesOnConditionCheckFailure", bogus))
	pair("UpdateItem ReturnValuesOnConditionCheckFailure BOGUS", "UpdateItem",
		rc("TableName", t, "Key", key, "UpdateExpression", "SET a = :v", "ExpressionAttributeValues", text, "ReturnValuesOnConditionCheckFailure", bogus))
	pair("DeleteItem ReturnValuesOnConditionCheckFailure BOGUS", "DeleteItem",
		rc("TableName", t, "Key", key, "ConditionExpression", notExists, "ReturnValuesOnConditionCheckFailure", bogus))

	for _, kind := range txnKinds {
		var item Raw

		switch kind {
		case "Put":
			item = Obj("Put", Obj("TableName", t, "Item", capID("rv1"), "ReturnValuesOnConditionCheckFailure", bogus))
		case "Update":
			item = Obj("Update", Obj("TableName", t, "Key", capID("rv1"), "UpdateExpression", "SET a = :v", "ExpressionAttributeValues", text, "ReturnValuesOnConditionCheckFailure", bogus))
		case "Delete":
			item = Obj("Delete", Obj("TableName", t, "Key", capID("rv1"), "ReturnValuesOnConditionCheckFailure", bogus))
		default:
			item = Obj("ConditionCheck", Obj("TableName", t, "Key", capID("rv1"), "ConditionExpression", "attribute_exists(id)", "ReturnValuesOnConditionCheckFailure", bogus))
		}

		pair("Transact "+kind+" ReturnValuesOnConditionCheckFailure BOGUS", "TransactWriteItems", tx(tput(t, "ok"), item))
	}

	pair("PutItem ReturnValues BOGUS", "PutItem", rc("TableName", t, "Item", capID("rv2"), "ReturnValues", bogus))
	pair("UpdateItem ReturnValues BOGUS", "UpdateItem",
		rc("TableName", t, "Key", key, "UpdateExpression", "SET a = :v", "ExpressionAttributeValues", text, "ReturnValues", bogus))
	pair("DeleteItem ReturnValues BOGUS", "DeleteItem", rc("TableName", t, "Key", capID("rv2"), "ReturnValues", bogus))

	pair("Query Select BOGUS", "Query",
		rc("TableName", t, "KeyConditionExpression", "id = :id", "ExpressionAttributeValues", Obj(":id", capStr("k1")), "Select", bogus))
	pair("Scan Select BOGUS", "Scan", rc("TableName", t, "Select", bogus))
	pair("Query Limit 0", "Query",
		rc("TableName", t, "KeyConditionExpression", "id = :id", "ExpressionAttributeValues", Obj(":id", capStr("k1")), "Limit", 0))
	pair("Scan Limit 0", "Scan", rc("TableName", t, "Limit", 0))

	pair("GetItem missing TableName", "GetItem", rc("Key", key))
	pair("PutItem missing TableName", "PutItem", rc("Item", capID("m1")))
	pair("Scan missing TableName", "Scan", rc("Limit", 1))
	pair("GetItem TableName \"ab\" (too short)", "GetItem", rc("TableName", "ab", "Key", key))
	pair("PutItem TableName \"ab\" (too short)", "PutItem", rc("TableName", "ab", "Item", capID("m1")))
	pair("Scan TableName \"ab\" (too short)", "Scan", rc("TableName", "ab"))

	pair("PutItem condition syntax error", "PutItem", rc("TableName", t, "Item", capID("se"), "ConditionExpression", "attribute_not_exists("))
	pair("UpdateItem update syntax error", "UpdateItem",
		rc("TableName", t, "Key", key, "UpdateExpression", "SET = :v", "ExpressionAttributeValues", text))
	pair("DeleteItem condition syntax error", "DeleteItem", rc("TableName", t, "Key", key, "ConditionExpression", "attribute_not_exists("))

	missing := "m224-r2o-missing-table"
	pair("GetItem missing table", "GetItem", rc("TableName", missing, "Key", key))
	pair("GetItem wrong key type", "GetItem", rc("TableName", t, "Key", Obj("id", N("1"))))
	pair("Query bad key condition (non-key attribute)", "Query",
		rc("TableName", t, "KeyConditionExpression", "name = :v", "ExpressionAttributeValues", text))
	pair("Scan missing table", "Scan", rc("TableName", missing))
	pair("Scan filter syntax error", "Scan", rc("TableName", t, "FilterExpression", "a = "))
	pair("TransactGetItems missing table", "TransactGetItems",
		rc("TransactItems", Arr(Obj("Get", Obj("TableName", missing, "Key", key)))))

	pair("PutItem unused name (with condition)", "PutItem",
		rc("TableName", t, "Item", capID("un"), "ConditionExpression", notExists, "ExpressionAttributeNames", Obj("#n", "name")))
	pair("UpdateItem unused name", "UpdateItem",
		rc("TableName", t, "Key", key, "UpdateExpression", "SET a = :v", "ExpressionAttributeValues", text, "ExpressionAttributeNames", Obj("#n", "name")))
	pair("DeleteItem unused name (with condition)", "DeleteItem",
		rc("TableName", t, "Key", key, "ConditionExpression", notExists, "ExpressionAttributeNames", Obj("#n", "name")))

	p.Note("PRECEDENCE: FOO won all 10 of 10 in %d pairs: %s", len(fooWins), strings.Join(fooWins, " | "))
	p.Note("PRECEDENCE: FOO reported together with the other error (aggregated) in %d pairs: %s", len(aggregated), strings.Join(aggregated, " | "))
	p.Note("PRECEDENCE: the OTHER error won (at least once) in %d pairs: %s", len(otherWins), strings.Join(otherWins, " | "))
	p.Note("CONTROLS THAT ANSWERED 200 (prove nothing): %s", strings.Join(badControls, " | "))
}

// ---- Question 2 ---------------------------------------------------------------------------

// r2oKV is txnKV with a failing control for Put and Delete with an unused value: those kinds
// ignore ExpressionAttributeValues when they have no condition (round 1 answered 200), so a
// condition is added.
func r2oKV(kind, variant, bad string) []any {
	kv := txnKV(kind, variant, bad)

	if variant == "unused" && (kind == "Put" || kind == "Delete") {
		kv = append([]any{"ConditionExpression", "attribute_not_exists(pk)"}, kv...)
	}

	return kv
}

// Rules separated: (A) ReturnValuesOnConditionCheckFailure enum is checked before the
// expression checks of the same item (round 1: BOGUS won on one item); (B) per item in order
// (item 1's expression error beats item 2's BOGUS, round 1); (C) all enum checks of all items
// come first. Controls: each failure alone must fail (the fixed Put/Delete unused control has a
// condition). Pairs across items separate (B) from (C): BOGUS in item 1 with an expression
// error in item 2 predicts BOGUS under both; the reverse direction separates them.
func r2oRVO(p *Probe) { //nolint:gocognit // one probe script
	tbl := p.SimpleTable("t", false)

	ctl := func(label string, items ...any) {
		r := p.Call("TransactWriteItems", txnWrite(items...))
		p.Note("[control] %s -> %s", label, r2oSum(r))

		if r.OK() {
			p.Note("[control] %s DID NOT FAIL: it proves nothing", label)
		}
	}

	rep := func(label string, items ...any) {
		p.Repeat(10, 0, label, "TransactWriteItems", txnWrite(items...), nil)
	}

	// same-item pairs
	for _, kind := range txnKinds {
		for _, variant := range []string{"cond", "upd", "unused", "undef"} {
			if variant == "upd" && kind != "Update" {
				continue
			}

			ctl(kind+"/"+variant+" alone", txnItem(kind, tbl, "o1", r2oKV(kind, variant, "")...))
			rep(kind+"/"+variant+" + BOGUS, same item", txnItem(kind, tbl, "o1", r2oKV(kind, variant, "BOGUS")...))
		}
	}

	bad := func(kind, id string) Raw { return txnItem(kind, tbl, id, r2oKV(kind, "", "BOGUS")...) }
	exprErr := func(kind, variant, id string) Raw { return txnItem(kind, tbl, id, r2oKV(kind, variant, "")...) }

	ctl("BOGUS alone (Put)", bad("Put", "b1"))

	// BOGUS in item 1, syntax error in item 2
	for _, c := range []struct{ kind, variant string }{{"Put", "cond"}, {"Update", "upd"}, {"Delete", "cond"}, {"ConditionCheck", "cond"}} {
		ctl("syntax error alone "+c.kind+"/"+c.variant, exprErr(c.kind, c.variant, "s2"))
		rep("item1 Put BOGUS, item2 "+c.kind+"/"+c.variant+" syntax error", bad("Put", "b1"), exprErr(c.kind, c.variant, "s2"))
	}

	// reverse direction, to separate per-item order from all-enums-first
	rep("item1 Put/cond syntax error, item2 Put BOGUS", exprErr("Put", "cond", "s1"), bad("Put", "b2"))

	// unused value in item 1, BOGUS in item 2
	ctl("unused value alone Put (with condition)", exprErr("Put", "unused", "u1"))
	rep("item1 Put/unused value, item2 Put BOGUS", exprErr("Put", "unused", "u1"), bad("Put", "b2"))
	rep("item1 Update/unused value, item2 Put BOGUS", exprErr("Update", "unused", "u1"), bad("Put", "b2"))

	// undefined value in item 1, BOGUS in item 2
	ctl("undefined value alone Put", exprErr("Put", "undef", "d1"))
	rep("item1 Put/undefined value, item2 Put BOGUS", exprErr("Put", "undef", "d1"), bad("Put", "b2"))
	rep("item1 Update/undefined value, item2 Put BOGUS", exprErr("Update", "undef", "d1"), bad("Put", "b2"))

	// BOGUS in two items: which index does the message name?
	rep("BOGUS in item 1 and item 2 (Put, Put)", bad("Put", "b1"), bad("Put", "b2"))
	rep("BOGUS in item 2 and item 3 of 3 (filler Put first)", txnItem("Put", tbl, "f1"), bad("Put", "b2"), bad("Put", "b3"))
	rep("BOGUS in item 1 and item 3 of 3 (filler Put second)", bad("Put", "b1"), txnItem("Put", tbl, "f2"), bad("Put", "b3"))
	rep("BOGUS in item 1 (Delete) and item 2 (ConditionCheck)", bad("Delete", "b1"), bad("ConditionCheck", "b2"))
	rep("BOGUS in item 2 (Update) and item 1 (Put), kinds swapped", bad("Update", "b1"), bad("Put", "b2"))
}

// ---- Question 3 ---------------------------------------------------------------------------

// Rules separated: (A) other items always get None when any item is a ValidationError;
// (B) items whose condition would fail also get ConditionalCheckFailed next to a
// ValidationError (round 1 only had checks on a MISSING item). Controls: a failing check alone
// and two failing checks (both must report ConditionalCheckFailed), so a check on an existing
// item is known to report its failure.
func r2oReasons(p *Probe) { //nolint:gocognit // one probe script
	tbl := p.TableName("t")
	p.CreateTable(tbl, Obj(
		"TableName", tbl, "BillingMode", "PAY_PER_REQUEST",
		"AttributeDefinitions", Arr(Obj("AttributeName", "pk", "AttributeType", "S"), Obj("AttributeName", "gk", "AttributeType", "S")),
		"KeySchema", Arr(Obj("AttributeName", "pk", "KeyType", "HASH")),
		"GlobalSecondaryIndexes", Arr(Obj("IndexName", "by-gk", "KeySchema", Arr(Obj("AttributeName", "gk", "KeyType", "HASH")),
			"Projection", Obj("ProjectionType", "ALL"))),
	), "by-gk")

	p.MustCall("PutItem", Obj("TableName", tbl, "Item", Obj("pk", S("ex"), "gk", S("g"))))
	p.MustCall("PutItem", Obj("TableName", tbl, "Item", Obj("pk", S("ex2"), "gk", S("g"))))

	for i := 0; ; i++ {
		r := p.Call("Query", Obj("TableName", tbl, "IndexName", "by-gk", "KeyConditionExpression", "gk = :g", "ExpressionAttributeValues", Obj(":g", S("g"))))
		if r.OK() && r.JSON["Count"] == float64(2) {
			break
		}

		if i >= 30 {
			p.Fatalf("index by-gk does not show both items")
		}

		time.Sleep(2 * time.Second)
	}

	check := func(id string) Raw {
		return txnItem("ConditionCheck", tbl, id, "ConditionExpression", "attribute_exists(zz)")
	}
	keyUpd := func(id string) Raw {
		return txnItem("Update", tbl, id, "UpdateExpression", "SET pk = :v", "ExpressionAttributeValues", Obj(":v", S("x")))
	}
	wrongGSI := Obj("Put", Obj("TableName", tbl, "Item", Obj("pk", S("w1"), "gk", N("5"))))
	bigPut := Obj("Put", Obj("TableName", tbl, "Item", Obj("pk", S("big1"), "big", S(szA(410000)))))

	rep := func(label string, items ...any) {
		p.Repeat(5, 0, label, "TransactWriteItems", txnWrite(items...), r2oSum)
	}

	rep("CONTROL failing check on EXISTING item alone", check("ex"))
	rep("CONTROL two failing checks on existing items", check("ex"), check("ex2"))
	rep("CONTROL Put ok + failing check on existing item", txnItem("Put", tbl, "ok1"), check("ex"))
	rep("CONTROL failing check on MISSING item alone", check("nope"))
	rep("two key updates", keyUpd("u1"), keyUpd("u2"))
	rep("Put ok + two key updates", txnItem("Put", tbl, "ok1"), keyUpd("u1"), keyUpd("u2"))
	rep("key update + failing check on EXISTING item", keyUpd("u1"), check("ex"))
	rep("failing check on EXISTING item + key update", check("ex"), keyUpd("u1"))
	rep("failing check EXISTING, key update, failing check EXISTING", check("ex"), keyUpd("u1"), check("ex2"))
	rep("failing check on MISSING item + key update", check("nope"), keyUpd("u1"))
	rep("Put wrong-type GSI key alone", wrongGSI)
	rep("Put wrong-type GSI key + failing check on EXISTING item", wrongGSI, check("ex"))
	rep("failing check on EXISTING item + Put wrong-type GSI key", check("ex"), wrongGSI)
	rep("Put over 400 KB alone", bigPut)
	rep("Put over 400 KB + failing check on EXISTING item", bigPut, check("ex"))
	rep("failing check on EXISTING item + Put over 400 KB", check("ex"), bigPut)
}

// ---- Question 4 ---------------------------------------------------------------------------

// A 500 counts as real only when all 3 spaced tries agree.
func r2oTwo500s(p *Probe) {
	tally := map[string]int{}
	order := []string{}

	for i := 1; i <= 3; i++ {
		if i > 1 {
			time.Sleep(60 * time.Second)
		}

		n := p.TableName(fmt.Sprintf("null%d", i))
		r := tblCreate(p, n, fmt.Sprintf(`{"TableName":%q,"BillingMode":"PAY_PER_REQUEST","AttributeDefinitions":%s,"KeySchema":%s,"GlobalSecondaryIndexes":[null]}`,
			n, tblAttrs("id", "gk"), tblKeys("id:HASH")))

		k := r.Short()
		if tally[k] == 0 {
			order = append(order, k)
		}

		tally[k]++
	}

	for _, k := range order {
		p.Note("CreateTable GlobalSecondaryIndexes [null], fresh name each time, 60 s apart: %dx of 3: %s", tally[k], k)
	}

	n := p.TableName("u")
	p.CreateTable(n, fmt.Sprintf(`{"TableName":%q,"BillingMode":"PAY_PER_REQUEST","AttributeDefinitions":%s,"KeySchema":%s,"OnDemandThroughput":{"MaxReadRequestUnits":5,"MaxWriteRequestUnits":5}}`,
		n, tblAttrs("id"), tblKeys("id:HASH")))
	p.Note("fresh on-demand table with limits 5/5, no UpdateTable yet: describe %s", tblLimits(tblDesc(tblDescribe(p, n), "Table")))

	p.Repeat(3, 60*time.Second, "UpdateTable OnDemandThroughput {} (first UpdateTable on a fresh table), 60 s apart", "UpdateTable",
		fmt.Sprintf(`{"TableName":%q,"OnDemandThroughput":{}}`, n), nil)

	p.Note("describe after the three: %s", tblLimits(tblDesc(tblDescribe(p, n), "Table")))

	// control: the table does accept an UpdateTable of its limits
	r := tblUpdate(p, n, fmt.Sprintf(`{"TableName":%q,"OnDemandThroughput":{"MaxReadRequestUnits":9}}`, n))
	p.Note("(control) UpdateTable OnDemandThroughput read=9 -> %s | describe: %s", r.Short(), tblLimits(tblDesc(tblDescribe(p, n), "Table")))
}

// ---- Question 5 ---------------------------------------------------------------------------

// Rules separated: (A) the answer is keyed by the reference that comes first on the wire;
// (B) by the one that comes last; (C) by the name (or the ARN) always; (D) random per request.
// Name-first and ARN-first runs of 20 each separate A, B and C; the tally over 20 separates D.
func r2oBatchGet(p *Probe) {
	name := capIDTable(p, "t")
	arn := p.TableARN(name)
	p.Note("table %s arn %s", name, arn)

	capPut(p, name, Obj("id", capStr("a"), "n", N("1"), "m", capStr("ma")))
	capPut(p, name, Obj("id", capStr("b"), "n", N("2"), "m", capStr("mb")))

	for _, id := range []string{"a", "b"} {
		r := p.MustCall("GetItem", Obj("TableName", name, "Key", capID(id), "ConsistentRead", true))
		if r.JSON["Item"] == nil {
			p.Fatalf("item %s not stored", id)
		}
	}

	kind := func(s string) string {
		if strings.HasPrefix(s, "arn:") {
			return "ARN"
		}

		return "name"
	}

	sum := func(r Resp) string {
		if !r.OK() {
			return r.Short()
		}

		resp, _ := r.JSON["Responses"].(map[string]any)
		keys := make([]string, 0, len(resp))

		for k := range resp {
			keys = append(keys, k)
		}

		sort.Strings(keys)

		parts := make([]string, 0, len(keys))
		for _, k := range keys {
			parts = append(parts, fmt.Sprintf("Responses[%s]=%s", kind(k), Pretty(resp[k])))
		}

		cc, _ := r.JSON["ConsumedCapacity"].([]any)
		for _, c := range cc {
			m, _ := c.(map[string]any)
			parts = append(parts, fmt.Sprintf("CapacityTableName=%s units=%v", kind(fmt.Sprint(m["TableName"])), m["CapacityUnits"]))
		}

		return strings.Join(parts, " ; ")
	}

	keys := func(id string) Raw { return Arr(capID(id)) }
	req := func(nameFirst bool, byName, byARN Raw) Raw {
		if nameFirst {
			return Obj("ReturnConsumedCapacity", "TOTAL", "RequestItems", Obj(name, byName, arn, byARN))
		}

		return Obj("ReturnConsumedCapacity", "TOTAL", "RequestItems", Obj(arn, byARN, name, byName))
	}

	plainName := Obj("Keys", keys("a"))
	plainARN := Obj("Keys", keys("b"))

	p.Repeat(20, 0, "key a by name, key b by ARN, NAME first on the wire", "BatchGetItem", req(true, plainName, plainARN), sum)
	p.Repeat(20, 0, "key a by name, key b by ARN, ARN first on the wire", "BatchGetItem", req(false, plainName, plainARN), sum)

	projName := Obj("Keys", keys("a"), "ProjectionExpression", "#x", "ExpressionAttributeNames", Obj("#x", "n"))
	projARN := Obj("Keys", keys("b"), "ProjectionExpression", "#x", "ExpressionAttributeNames", Obj("#x", "m"))

	p.Repeat(10, 0, "projection n on the name entry (key a), m on the ARN entry (key b), NAME first", "BatchGetItem", req(true, projName, projARN), sum)
	p.Repeat(10, 0, "projection n on the name entry (key a), m on the ARN entry (key b), ARN first", "BatchGetItem", req(false, projName, projARN), sum)
}

// ---- Question 6 ---------------------------------------------------------------------------

func r2oNSValue(count int) Raw {
	var sb strings.Builder

	sb.WriteString(`{"NS":[`)

	for i := range count {
		if i > 0 {
			sb.WriteByte(',')
		}

		fmt.Fprintf(&sb, `"1%036d7"`, i)
	}

	sb.WriteString(`]}`)

	return Raw(sb.String())
}

func r2oUpdBody(t string, names Raw, expr string, vals Raw, cond string) Raw {
	kv := []any{"TableName", t, "Key", szKey("a", "1"), "UpdateExpression", expr}

	if vals != "" {
		kv = append(kv, "ExpressionAttributeValues", vals)
	}

	if names != "" {
		kv = append(kv, "ExpressionAttributeNames", names)
	}

	if cond != "" {
		kv = append(kv, "ConditionExpression", cond)
	}

	return Obj(kv...)
}

// Rules separated for the size threshold (item a/1 holds n="", target name "t..." of 100
// bytes, failing condition so nothing is stored; "size" is "Item size to update has exceeded",
// "CCF" is ConditionalCheckFailed, meaning the size check passed):
//
//	(N-resolved) the 100 resolved name bytes count: value 409500 -> CCF, 409501.. -> size
//	(N-alias)    only the alias text "#t" (2 bytes) counts: <=409598 -> CCF, 409599.. -> size
//	(V)          name bytes do not count: <=409599 -> CCF, 409600 -> size
//
// Round 1 (1-byte literal names) showed value+name > 409600 -> size.
func r2oUpdateSize(p *Probe) { //nolint:gocognit // one probe script
	t := p.SimpleTable("", true)
	szPut(p, "setup PutItem a/1", t, Obj("pk", S("a"), "sk", S("1"), "n", S("")))

	if r := p.Call("GetItem", Obj("TableName", t, "Key", szKey("a", "1"), "ConsistentRead", true)); r.JSON["Item"] == nil {
		p.Fatalf("setup item missing")
	}

	failing := "attribute_exists(zzz)"
	name100 := "t" + strings.Repeat("x", 99)
	alias := Obj("#t", name100)

	rep := func(label string, body Raw) {
		p.Repeat(10, 0, label, "UpdateItem", body, nil)
	}

	// ---- #320: size check vs other validation, big value 409600 bytes (size error alone in round 1)
	big := Obj(":v", S(szA(409600)))

	rep("[control] size alone: SET n = :v (409600), failing condition", r2oUpdBody(t, "", "SET n = :v", big, failing))
	rep("[control] unused alone: SET n = :s, unused :w", r2oUpdBody(t, "", "SET n = :s", Obj(":s", S("x"), ":w", S("x")), failing))
	rep("size + unused value :w", r2oUpdBody(t, "", "SET n = :v", Obj(":v", S(szA(409600)), ":w", S("x")), failing))
	rep("size + unused name #u", r2oUpdBody(t, Obj("#u", "u"), "SET n = :v", big, failing))
	rep("size + undefined value :zz", r2oUpdBody(t, "", "SET n = :v, m = :zz", big, failing))
	rep("size + condition syntax error", r2oUpdBody(t, "", "SET n = :v", big, "attribute_exists("))
	rep("size + update syntax error (SET = :v)", r2oUpdBody(t, "", "SET = :v", big, failing))

	// ---- do name bytes count? S values, alias of a 100-byte name
	for _, n := range []int{409500, 409501, 409597, 409598, 409599, 409600} {
		rep(fmt.Sprintf("S value %d bytes, alias #t of a 100-byte name, SET #t = :v", n), r2oUpdBody(t, alias, "SET #t = :v", Obj(":v", S(szA(n))), failing))
	}

	// literal 100-byte name in the expression text
	for _, n := range []int{409501, 409599} {
		rep(fmt.Sprintf("S value %d bytes, 100-byte literal name in the expression", n), r2oUpdBody(t, "", "SET "+name100+" = :v", Obj(":v", S(szA(n))), failing))
	}

	// B values
	for _, n := range []int{409500, 409501} {
		rep(fmt.Sprintf("B value %d bytes, alias #t of a 100-byte name", n), r2oUpdBody(t, alias, "SET #t = :v", Obj(":v", B(make([]byte, n))), failing))
	}

	// N values: a set of 38-digit numbers. Text is 38 bytes each; DynamoDB stores about 20.
	// Text counting predicts: 10000 -> 380000 ok; 11000 -> 418000 size. Stored-size counting:
	// 11000 -> ~220000 ok; 21000 -> ~420000 size.
	for _, c := range []int{10000, 11000, 21000} {
		rep(fmt.Sprintf("NS of %d numbers of 38 digits (text %d bytes), alias #t", c, c*38), r2oUpdBody(t, alias, "SET #t = :v", Obj(":v", r2oNSValue(c)), failing))
	}
}

// Rules separated: for a name of 65536 bytes (too large) with an item over 400 KB: (A) the name
// check comes first; (B) the size check comes first. Each failure alone is the control (name
// 65535 and a small value, which must pass). For multibyte names: (C) bytes are counted;
// (D) characters are counted ("é"*65535 is 131070 bytes but 65535 characters).
func r2oAttrName(p *Probe) { //nolint:gocognit // one probe script
	t := p.SimpleTable("", true)
	szPut(p, "setup PutItem a/1", t, Obj("pk", S("a"), "sk", S("1"), "n", S("")))

	if r := p.Call("GetItem", Obj("TableName", t, "Key", szKey("a", "1"), "ConsistentRead", true)); r.JSON["Item"] == nil {
		p.Fatalf("setup item missing")
	}

	failing := "attribute_exists(zzz)"
	rep := func(label, op string, body Raw) { p.Repeat(10, 0, label, op, body, nil) }

	updAlias := func(name string, val Raw) Raw {
		return r2oUpdBody(t, Obj("#t", name), "SET #t = :v", Obj(":v", val), failing)
	}
	putItem := func(kv ...any) Raw {
		return Obj("TableName", t, "Item", Obj(append([]any{"pk", S("a"), "sk", S("2")}, kv...)...))
	}

	n65536, n65535 := szA(65536), szA(65535)

	// UpdateItem
	rep("[control] UpdateItem alias of 65535 bytes, small value, failing condition", "UpdateItem", updAlias(n65535, S("x")))
	rep("[control] UpdateItem alias of 65536 bytes, small value", "UpdateItem", updAlias(n65536, S("x")))
	rep("[control] UpdateItem alias of 65535 bytes, value 450000 bytes (size alone)", "UpdateItem", updAlias(n65535, S(szA(450000))))
	rep("UpdateItem alias of 65536 bytes + value 450000 bytes (name vs size)", "UpdateItem", updAlias(n65536, S(szA(450000))))
	rep("UpdateItem alias of 65535 bytes + value 409600 (sum over by the name)", "UpdateItem", updAlias(n65535, S(szA(409600))))

	// PutItem
	rep("[control] PutItem name 65535 bytes, small value", "PutItem", putItem(n65535, S("x")))
	rep("[control] PutItem name 65536 bytes, small value", "PutItem", putItem(n65536, S("x")))
	rep("[control] PutItem value 450000 bytes alone (size)", "PutItem", putItem("big", S(szA(450000))))
	rep("PutItem name 65536 bytes + other attribute of 450000 bytes (name vs size)", "PutItem", putItem(n65536, S("x"), "big", S(szA(450000))))
	rep("PutItem name 65535 bytes + other attribute of 450000 bytes", "PutItem", putItem(n65535, S("x"), "big", S(szA(450000))))
	rep("PutItem name 65536 bytes whose own value is 450000 bytes", "PutItem", putItem(n65536, S(szA(450000))))

	// multibyte names
	e32767a := strings.Repeat("é", 32767) + "a"
	e32768 := strings.Repeat("é", 32768)
	euro21845 := strings.Repeat("€", 21845)
	euro21846 := strings.Repeat("€", 21846)
	e65535 := strings.Repeat("é", 65535)

	for _, c := range []struct{ label, name string }{
		{"\"é\"*32767+\"a\"", e32767a},
		{"\"é\"*32768", e32768},
		{"\"€\"*21845", euro21845},
		{"\"€\"*21846", euro21846},
		{"\"é\"*65535", e65535},
	} {
		rep(fmt.Sprintf("PutItem multibyte name %s (%d bytes, %d characters)", c.label, len(c.name), len([]rune(c.name))), "PutItem", putItem(c.name, S("x")))
	}

	for _, c := range []struct{ label, name string }{
		{"\"é\"*32767+\"a\"", e32767a},
		{"\"é\"*32768", e32768},
		{"\"é\"*65535", e65535},
	} {
		rep(fmt.Sprintf("UpdateItem alias multibyte %s (%d bytes, %d characters), failing condition", c.label, len(c.name), len([]rune(c.name))), "UpdateItem", updAlias(c.name, S("x")))
	}
}

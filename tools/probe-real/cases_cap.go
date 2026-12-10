package main

import (
	"fmt"
	"strings"
	"time"
)

func init() {
	register(
		Case{Name: "CapInvalidMode", Issue: "#224 ReturnConsumedCapacity outside INDEXES/TOTAL/NONE on every operation", Run: capInvalidMode},
		Case{Name: "CapInvalidModeOrder", Issue: "#224/#243/#448 invalid ReturnConsumedCapacity vs other failures", Run: capInvalidModeOrder},
		Case{Name: "CapConditionCheck", Issue: "#224 transactional ConditionCheck billing", Run: capConditionCheck},
		Case{Name: "CapBatchBilling", Issue: "#224 batch/transaction billing", Run: capBatchBilling},
		Case{Name: "CapScanProjectingIndex", Issue: "#211 Scan vs Query of KEYS_ONLY/INCLUDE index billing", Run: capScanProjectingIndex},
		Case{Name: "CapTableARNAndNameInBatch", Issue: "#348/#385 one table by name and ARN in one batch", Run: capARNBatch},
		Case{Name: "CapLastEvaluatedKeyAtRangeEnd", Issue: "#153 LastEvaluatedKey at range end, start key at the bound", Run: capLEKAtRangeEnd},
		Case{Name: "CapIndexPagingTies", Issue: "#276 paging a GSI with a range condition and tied range keys", Run: capIndexPagingTies},
	)
}

func capStr(s string) Raw { return S(s) }

func capJSON(v any) Raw { return jsonValue(v) }

func capIDTable(p *Probe, suffix string) string {
	name := p.TableName(suffix)
	p.CreateTable(name, Obj(
		"TableName", name,
		"AttributeDefinitions", Arr(Obj("AttributeName", "id", "AttributeType", "S")),
		"KeySchema", Arr(Obj("AttributeName", "id", "KeyType", "HASH")),
		"BillingMode", "PAY_PER_REQUEST",
	))

	return name
}

func capID(id string) Raw { return Obj("id", capStr(id)) }

func capCC(r Resp) string {
	if !r.OK() {
		return r.Short()
	}

	return "200 ConsumedCapacity=" + Pretty(r.JSON["ConsumedCapacity"])
}

func capPut(p *Probe, table string, item Raw) {
	p.MustCall("PutItem", Obj("TableName", table, "Item", item))
}

// ---- item 1 -------------------------------------------------------------------------------

func capInvalidMode(p *Probe) {
	t := capIDTable(p, "t")
	capPut(p, t, capID("1"))

	ops := []struct {
		name string
		body func(mode string) Raw
		op   string
	}{
		{"GetItem", func(m string) Raw { return Obj("TableName", t, "Key", capID("1"), "ReturnConsumedCapacity", m) }, "GetItem"},
		{"PutItem", func(m string) Raw { return Obj("TableName", t, "Item", capID("1"), "ReturnConsumedCapacity", m) }, "PutItem"},
		{"UpdateItem", func(m string) Raw {
			return Obj("TableName", t, "Key", capID("1"), "UpdateExpression", "SET #n = :n",
				"ExpressionAttributeNames", Obj("#n", "name"), "ExpressionAttributeValues", Obj(":n", capStr("s")),
				"ReturnConsumedCapacity", m)
		}, "UpdateItem"},
		{"DeleteItem", func(m string) Raw { return Obj("TableName", t, "Key", capID("1"), "ReturnConsumedCapacity", m) }, "DeleteItem"},
		{"Query", func(m string) Raw {
			return Obj("TableName", t, "KeyConditionExpression", "id = :id",
				"ExpressionAttributeValues", Obj(":id", capStr("1")), "ReturnConsumedCapacity", m)
		}, "Query"},
		{"Scan", func(m string) Raw { return Obj("TableName", t, "ReturnConsumedCapacity", m) }, "Scan"},
		{"BatchGetItem", func(m string) Raw {
			return Obj("RequestItems", Obj(t, Obj("Keys", Arr(capID("1")))), "ReturnConsumedCapacity", m)
		}, "BatchGetItem"},
		{"BatchWriteItem", func(m string) Raw {
			return Obj("RequestItems", Obj(t, Arr(Obj("PutRequest", Obj("Item", capID("1"))))), "ReturnConsumedCapacity", m)
		}, "BatchWriteItem"},
		{"TransactGetItems", func(m string) Raw {
			return Obj("TransactItems", Arr(Obj("Get", Obj("TableName", t, "Key", capID("1")))), "ReturnConsumedCapacity", m)
		}, "TransactGetItems"},
		{"TransactWriteItems", func(m string) Raw {
			return Obj("TransactItems", Arr(Obj("Put", Obj("TableName", t, "Item", capID("1")))), "ReturnConsumedCapacity", m)
		}, "TransactWriteItems"},
	}

	for _, mode := range []string{"FOO", "total", "Indexes", ""} {
		for _, o := range ops {
			r := p.Call(o.op, o.body(mode))
			p.Note("%s ReturnConsumedCapacity=%q -> %s", o.name, mode, capCC(r))
		}
	}
}

// ---- item 1, order ------------------------------------------------------------------------

func capInvalidModeOrder(p *Probe) {
	t := capIDTable(p, "t")
	seed := func() { capPut(p, t, Obj("id", capStr("k1"), "name", capStr("x"), "type", capStr("grass"))) }
	seed()

	text := Obj(":v", capStr("y"))
	number := Obj(":v", N("1"))
	notExists := "attribute_not_exists(id)"

	run := func(label, op string, mk func(mode string) Raw) {
		for _, mode := range []string{"FOO", "NONE"} {
			r := p.Call(op, mk(mode))
			p.Note("%s mode=%s -> %s", label, mode, capCC(r))
		}
	}

	run("PutItem condition fails (item exists)", "PutItem", func(m string) Raw {
		return Obj("TableName", t, "Item", Obj("id", capStr("k1"), "name", capStr("new")),
			"ConditionExpression", notExists, "ReturnConsumedCapacity", m)
	})
	run("PutItem attribute_exists on missing item", "PutItem", func(m string) Raw {
		return Obj("TableName", t, "Item", Obj("id", capStr("zz")),
			"ConditionExpression", "attribute_exists(id)", "ReturnConsumedCapacity", m)
	})
	run("UpdateItem condition fails", "UpdateItem", func(m string) Raw {
		return Obj("TableName", t, "Key", capID("k1"), "UpdateExpression", "SET a = :v",
			"ConditionExpression", notExists, "ExpressionAttributeValues", text, "ReturnConsumedCapacity", m)
	})
	run("UpdateItem runtime error (SET a = b + :v, b missing)", "UpdateItem", func(m string) Raw {
		return Obj("TableName", t, "Key", capID("k1"), "UpdateExpression", "SET a = b + :v",
			"ExpressionAttributeValues", number, "ReturnConsumedCapacity", m)
	})
	run("UpdateItem runtime error on missing item", "UpdateItem", func(m string) Raw {
		return Obj("TableName", t, "Key", capID("nope"), "UpdateExpression", "SET a = b + :v",
			"ExpressionAttributeValues", number, "ReturnConsumedCapacity", m)
	})
	run("UpdateItem runtime error after passing condition", "UpdateItem", func(m string) Raw {
		return Obj("TableName", t, "Key", capID("k1"), "UpdateExpression", "SET a = b + :v",
			"ConditionExpression", "attribute_exists(id)", "ExpressionAttributeValues", number, "ReturnConsumedCapacity", m)
	})
	run("DeleteItem condition fails", "DeleteItem", func(m string) Raw {
		return Obj("TableName", t, "Key", capID("k1"), "ConditionExpression", notExists, "ReturnConsumedCapacity", m)
	})

	put := func(id string) Raw { return Obj("PutRequest", Obj("Item", capID(id))) }
	del := func(id string) Raw { return Obj("DeleteRequest", Obj("Key", capID(id))) }
	batch := func(table string, reqs ...any) func(string) Raw {
		return func(m string) Raw { return Obj("RequestItems", Obj(table, Arr(reqs...)), "ReturnConsumedCapacity", m) }
	}

	noKey := Obj("PutRequest", Obj("Item", Obj("name", capStr("x"))))
	wrongKeyType := Obj("DeleteRequest", Obj("Key", Obj("id", N("1"))))

	run("BatchWriteItem item without key", "BatchWriteItem", batch(t, put("ok"), noKey))
	run("BatchWriteItem delete wrong key type", "BatchWriteItem", batch(t, put("ok"), wrongKeyType))
	run("BatchWriteItem missing table", "BatchWriteItem", batch("missing-table", put("ok")))
	run("BatchWriteItem duplicate keys", "BatchWriteItem", batch(t, put("d"), del("d")))

	tooMany := make([]any, 26)
	for i := range tooMany {
		tooMany[i] = put(fmt.Sprint(i))
	}

	run("BatchWriteItem 26 requests", "BatchWriteItem", batch(t, tooMany...))
	run("BatchWriteItem empty request list", "BatchWriteItem", batch(t))

	tput := func(table, id string) Raw { return Obj("Put", Obj("TableName", table, "Item", capID(id))) }
	tx := func(items ...any) func(string) Raw {
		return func(m string) Raw { return Obj("TransactItems", Arr(items...), "ReturnConsumedCapacity", m) }
	}

	badNumber := Obj("Put", Obj("TableName", t, "Item", Obj("id", capStr("n"), "n", N("abc"))))
	conditionFails := Obj("Put", Obj("TableName", t, "Item", capID("k1"), "ConditionExpression", notExists))
	unusedName := Obj("Put", Obj("TableName", t, "Item", capID("u"), "ExpressionAttributeNames", Obj("#n", "name")))
	unusedValue := Obj("Put", Obj("TableName", t, "Item", capID("u"), "ConditionExpression", notExists, "ExpressionAttributeValues", text))
	checkFails := Obj("ConditionCheck", Obj("TableName", t, "Key", capID("k1"), "ConditionExpression", notExists))
	updateFails := Obj("Update", Obj("TableName", t, "Key", capID("k1"), "UpdateExpression", "SET a = :v",
		"ConditionExpression", notExists, "ExpressionAttributeValues", text))
	deleteFails := Obj("Delete", Obj("TableName", t, "Key", capID("k1"), "ConditionExpression", notExists))
	twoOps := Obj("Put", Obj("TableName", t, "Item", capID("two")), "Delete", Obj("TableName", t, "Key", capID("two")))

	run("Transact invalid number", "TransactWriteItems", tx(tput(t, "ok"), badNumber))
	run("Transact missing table", "TransactWriteItems", tx(tput(t, "ok"), tput("missing-table", "m")))
	run("Transact put condition fails", "TransactWriteItems", tx(tput(t, "ok"), conditionFails))
	run("Transact ConditionCheck fails", "TransactWriteItems", tx(tput(t, "ok"), checkFails))
	run("Transact update condition fails", "TransactWriteItems", tx(tput(t, "ok"), updateFails))
	run("Transact delete condition fails", "TransactWriteItems", tx(tput(t, "ok"), deleteFails))
	run("Transact unused name", "TransactWriteItems", tx(tput(t, "ok"), unusedName))
	run("Transact unused value", "TransactWriteItems", tx(tput(t, "ok"), unusedValue))
	run("Transact duplicate target", "TransactWriteItems", tx(tput(t, "d"), tput(t, "d")))
	run("Transact two operations in one item", "TransactWriteItems", tx(tput(t, "ok"), twoOps))
	run("Transact empty list", "TransactWriteItems", tx())

	many := make([]any, 101)
	for i := range many {
		many[i] = tput(t, fmt.Sprint(i))
	}

	run("Transact 101 items", "TransactWriteItems", tx(many...))

	// idempotency token reused with other items, then FOO
	tok := fmt.Sprintf("capacity-last-%d", time.Now().UnixNano())
	r := p.Call("TransactWriteItems", Obj("ClientRequestToken", tok, "TransactItems", Arr(tput(t, "1"))))
	p.Note("token first use -> %s", r.Short())
	r = p.Call("TransactWriteItems", Obj("ClientRequestToken", tok, "TransactItems", Arr(tput(t, "2")), "ReturnConsumedCapacity", "FOO"))
	p.Note("token reused with other items + FOO -> %s", r.Short())

	r = p.Call("Scan", Obj("TableName", t, "Select", "COUNT"))
	p.Note("items stored at the end: Count=%v (k1, 1 from the token)", r.JSON["Count"])
}

// ---- item 2 -------------------------------------------------------------------------------

func capConditionCheck(p *Probe) {
	t := capIDTable(p, "t")
	capPut(p, t, Obj("id", capStr("big"), "type", capStr("normal"), "name", capStr(strings.Repeat("x", 20000))))
	capPut(p, t, Obj("id", capStr("small"), "name", capStr("x")))

	check := func(id string) Raw {
		return Obj("ConditionCheck", Obj("TableName", t, "Key", capID(id), "ConditionExpression", "attribute_exists(id)"))
	}
	put := func(id string) Raw { return Obj("Put", Obj("TableName", t, "Item", capID(id))) }

	run := func(label string, items ...any) {
		for _, mode := range []string{"TOTAL", "INDEXES"} {
			r := p.Call("TransactWriteItems", Obj("ReturnConsumedCapacity", mode, "TransactItems", Arr(items...)))
			p.Note("%s mode=%s -> %s", label, mode, capCC(r))
		}
	}

	run("ConditionCheck alone on the 20 KB item", check("big"))
	run("ConditionCheck on the 20 KB item + Put of a small item", check("big"), put("p1"))
	run("ConditionCheck alone on a small item", check("small"))
	run("Put alone of a small item (reference)", put("p2"))
	run("Two small puts (reference)", put("p3"), put("p4"))

	// condition that fails on a missing item: no billing is expected, only the error
	r := p.Call("TransactWriteItems", Obj("ReturnConsumedCapacity", "TOTAL", "TransactItems", Arr(check("missing"))))
	p.Note("ConditionCheck attribute_exists on a missing item -> %s", capCC(r))

	// a check that passes on a missing item
	r = p.Call("TransactWriteItems", Obj("ReturnConsumedCapacity", "TOTAL", "TransactItems", Arr(
		Obj("ConditionCheck", Obj("TableName", t, "Key", capID("missing"), "ConditionExpression", "attribute_not_exists(id)")))))
	p.Note("ConditionCheck attribute_not_exists on a missing item -> %s", capCC(r))

	// reference: TransactGetItems of the 20 KB item
	r = p.Call("TransactGetItems", Obj("ReturnConsumedCapacity", "TOTAL", "TransactItems", Arr(Obj("Get", Obj("TableName", t, "Key", capID("big"))))))
	p.Note("TransactGetItems of the 20 KB item (reference) -> ConsumedCapacity=%s", Pretty(r.JSON["ConsumedCapacity"]))
}

// ---- item 3 -------------------------------------------------------------------------------

func capBatchBilling(p *Probe) {
	t := capIDTable(p, "t")

	for _, consistent := range []bool{false, true} {
		r := p.Call("BatchGetItem", Obj("ReturnConsumedCapacity", "TOTAL", "RequestItems",
			Obj(t, Obj("Keys", Arr(capID("missing")), "ConsistentRead", consistent))))
		p.Note("BatchGetItem missing item, ConsistentRead=%v -> %s", consistent, capCC(r))

		r = p.Call("GetItem", Obj("TableName", t, "Key", capID("missing"), "ConsistentRead", consistent, "ReturnConsumedCapacity", "TOTAL"))
		p.Note("GetItem missing item, ConsistentRead=%v (reference) -> %s", consistent, capCC(r))
	}

	// the same on an item that exists
	capPut(p, t, Obj("id", capStr("here"), "v", capStr("x")))

	for _, consistent := range []bool{false, true} {
		r := p.Call("BatchGetItem", Obj("ReturnConsumedCapacity", "TOTAL", "RequestItems",
			Obj(t, Obj("Keys", Arr(capID("here")), "ConsistentRead", consistent))))
		p.Note("BatchGetItem existing small item, ConsistentRead=%v -> %s", consistent, capCC(r))
	}

	r := p.Call("BatchWriteItem", Obj("ReturnConsumedCapacity", "TOTAL", "RequestItems",
		Obj(t, Arr(Obj("DeleteRequest", Obj("Key", capID("missing")))))))
	p.Note("BatchWriteItem delete of a missing item -> %s", capCC(r))

	r = p.Call("DeleteItem", Obj("TableName", t, "Key", capID("missing"), "ReturnConsumedCapacity", "TOTAL"))
	p.Note("DeleteItem of a missing item (reference) -> %s", capCC(r))

	r = p.Call("BatchWriteItem", Obj("ReturnConsumedCapacity", "TOTAL", "RequestItems",
		Obj(t, Arr(Obj("DeleteRequest", Obj("Key", capID("here")))))))
	p.Note("BatchWriteItem delete of an existing small item -> %s", capCC(r))

	r = p.Call("BatchWriteItem", Obj("ReturnConsumedCapacity", "TOTAL", "RequestItems",
		Obj(t, Arr(Obj("PutRequest", Obj("Item", capID("bp")))))))
	p.Note("BatchWriteItem one small put (reference) -> %s", capCC(r))

	put := func(id string) Raw { return Obj("Put", Obj("TableName", t, "Item", capID(id))) }

	r = p.Call("TransactWriteItems", Obj("ReturnConsumedCapacity", "TOTAL", "TransactItems", Arr(put("a"), put("b"))))
	p.Note("TransactWriteItems two small puts -> %s", capCC(r))

	r = p.Call("TransactWriteItems", Obj("ReturnConsumedCapacity", "TOTAL", "TransactItems", Arr(put("c"))))
	p.Note("TransactWriteItems one small put -> %s", capCC(r))
}

// ---- item 4 -------------------------------------------------------------------------------

func capScanProjectingIndex(p *Probe) {
	name := p.TableName("t")
	ko := Obj("ProjectionType", "KEYS_ONLY")
	inc := Obj("ProjectionType", "INCLUDE", "NonKeyAttributes", Arr("a"))
	gk := Arr(Obj("AttributeName", "g", "KeyType", "HASH"))
	lk := Arr(Obj("AttributeName", "pk", "KeyType", "HASH"), Obj("AttributeName", "l", "KeyType", "RANGE"))

	p.CreateTable(name, Obj(
		"TableName", name,
		"BillingMode", "PAY_PER_REQUEST",
		"AttributeDefinitions", Arr(
			Obj("AttributeName", "pk", "AttributeType", "S"), Obj("AttributeName", "sk", "AttributeType", "S"),
			Obj("AttributeName", "g", "AttributeType", "S"), Obj("AttributeName", "l", "AttributeType", "S")),
		"KeySchema", Arr(Obj("AttributeName", "pk", "KeyType", "HASH"), Obj("AttributeName", "sk", "KeyType", "RANGE")),
		"GlobalSecondaryIndexes", Arr(
			Obj("IndexName", "g-ko", "KeySchema", gk, "Projection", ko),
			Obj("IndexName", "g-inc", "KeySchema", gk, "Projection", inc)),
		"LocalSecondaryIndexes", Arr(
			Obj("IndexName", "l-ko", "KeySchema", lk, "Projection", ko),
			Obj("IndexName", "l-inc", "KeySchema", lk, "Projection", inc)),
	))

	big := strings.Repeat("x", 5000)
	for _, it := range []struct{ pk, sk, g, l, a, n string }{
		{"p", "s1", "g", "l1", "a1", "1"},
		{"p", "s2", "g", "l2", "a2", "2"},
		{"p", "s3", "g", "l3", "a3", "3"},
		{"q", "s1", "h", "l1", "a4", "4"},
	} {
		capPut(p, name, Obj("pk", capStr(it.pk), "sk", capStr(it.sk), "g", capStr(it.g), "l", capStr(it.l),
			"a", capStr(it.a), "n", N(it.n), "big", capStr(big)))
	}

	// the table itself, for the reference numbers
	for _, mode := range []string{"TOTAL", "INDEXES"} {
		r := p.Call("Scan", Obj("TableName", name, "ReturnConsumedCapacity", mode))
		p.Note("Scan of the TABLE mode=%s (4 items ~5 KB) -> Count=%v %s", mode, r.JSON["Count"], capCC(r))
	}

	cases := []struct {
		label  string
		index  string
		key    string // partition key of the Query
		keyCol string
		extra  func() (string, Raw, Raw) // filter or projection: expression field, names, values
	}{
		{"GSIKeysOnly", "g-ko", "g", "g", nil},
		{"GSIIncludeProj", "g-inc", "g", "g", nil},
		{"LSIKeysOnly", "l-ko", "p", "pk", nil},
		{"LSIIncludeFilter", "l-inc", "p", "pk", nil},
	}

	for _, c := range cases {
		for _, mode := range []string{"TOTAL", "INDEXES"} {
			scan := []any{"TableName", name, "IndexName", c.index, "ReturnConsumedCapacity", mode}
			query := []any{
				"TableName", name, "IndexName", c.index, "ReturnConsumedCapacity", mode,
				"KeyConditionExpression", "#k = :k", "ExpressionAttributeNames", Obj("#k", c.keyCol),
				"ExpressionAttributeValues", Obj(":k", capStr(c.key)),
			}

			switch c.label {
			case "GSIIncludeProj":
				scan = append(scan, "ProjectionExpression", "#p", "ExpressionAttributeNames", Obj("#p", "a"))
				query = []any{
					"TableName", name, "IndexName", c.index, "ReturnConsumedCapacity", mode,
					"KeyConditionExpression", "#k = :k", "ProjectionExpression", "#p",
					"ExpressionAttributeNames", Obj("#k", c.keyCol, "#p", "a"), "ExpressionAttributeValues", Obj(":k", capStr(c.key)),
				}
			case "LSIIncludeFilter":
				scan = append(scan, "FilterExpression", "#a = :a", "ExpressionAttributeNames", Obj("#a", "a"),
					"ExpressionAttributeValues", Obj(":a", capStr("a1")))
				query = []any{
					"TableName", name, "IndexName", c.index, "ReturnConsumedCapacity", mode,
					"KeyConditionExpression", "#k = :k", "FilterExpression", "#a = :a",
					"ExpressionAttributeNames", Obj("#k", c.keyCol, "#a", "a"), "ExpressionAttributeValues", Obj(":k", capStr(c.key), ":a", capStr("a1")),
				}
			}

			rs := p.Call("Scan", Obj(scan...))
			p.Note("%s Scan of the index mode=%s -> Count=%v ScannedCount=%v %s", c.label, mode, rs.JSON["Count"], rs.JSON["ScannedCount"], capCC(rs))

			rq := p.Call("Query", Obj(query...))
			p.Note("%s Query of the index (%s=%s) mode=%s -> Count=%v %s", c.label, c.keyCol, c.key, mode, rq.JSON["Count"], capCC(rq))
		}
	}

	// the -all indexes were left out; add the plain base-table Query for reference
	r := p.Call("Query", Obj("TableName", name, "KeyConditionExpression", "pk = :k",
		"ExpressionAttributeValues", Obj(":k", capStr("p")), "ReturnConsumedCapacity", "TOTAL"))
	p.Note("Query of the TABLE pk=p (3 items ~5 KB) TOTAL -> %s", capCC(r))
}

// ---- item 5 -------------------------------------------------------------------------------

func capARNBatch(p *Probe) {
	name := capIDTable(p, "t")
	arn := p.TableARN(name)
	p.Note("table %s arn %s", name, arn)

	capPut(p, name, Obj("id", capStr("a"), "n", N("1"), "m", capStr("ma")))
	capPut(p, name, Obj("id", capStr("b"), "n", N("2"), "m", capStr("mb")))

	scanIDs := func() string {
		r := p.Call("Scan", Obj("TableName", name, "ConsistentRead", true))
		var ids []string

		items, _ := r.JSON["Items"].([]any)
		for _, it := range items {
			m, _ := it.(map[string]any)
			id, _ := m["id"].(map[string]any)
			ids = append(ids, fmt.Sprint(id["S"]))
		}

		return strings.Join(ids, ",")
	}

	// --- BatchWriteItem
	put := func(id, n string) Raw { return Arr(Obj("PutRequest", Obj("Item", Obj("id", capStr(id), "n", N(n))))) }

	r := p.Call("BatchWriteItem", Obj("ReturnConsumedCapacity", "TOTAL", "RequestItems", Obj(name, put("w1", "1"), arn, put("w2", "1"))))
	p.Note("BatchWriteItem w1 via name, w2 via ARN (name first) -> %s ; unprocessed=%s ; items after: %s", capCC(r), Pretty(r.JSON["UnprocessedItems"]), scanIDs())

	r = p.Call("BatchWriteItem", Obj("ReturnConsumedCapacity", "TOTAL", "RequestItems", Obj(arn, put("w3", "1"), name, put("w4", "1"))))
	p.Note("BatchWriteItem w3 via ARN, w4 via name (ARN first) -> %s ; unprocessed=%s ; items after: %s", capCC(r), Pretty(r.JSON["UnprocessedItems"]), scanIDs())

	r = p.Call("BatchWriteItem", Obj("RequestItems", Obj(name, put("d", "1"), arn, put("d", "2"))))
	p.Note("BatchWriteItem same key d via name and ARN (name first) -> %s", r.Short())

	r = p.Call("BatchWriteItem", Obj("RequestItems", Obj(arn, put("d", "1"), name, put("d", "2"))))
	p.Note("BatchWriteItem same key d via ARN and name (ARN first) -> %s", r.Short())

	// --- BatchGetItem
	keys := func(ids ...string) Raw {
		ks := make([]any, len(ids))
		for i, id := range ids {
			ks[i] = capID(id)
		}

		return Arr(ks...)
	}

	get := func(label string, byName, byARN Raw, nameFirst bool) {
		var req Raw
		if nameFirst {
			req = Obj("ReturnConsumedCapacity", "TOTAL", "RequestItems", Obj(name, byName, arn, byARN))
		} else {
			req = Obj("ReturnConsumedCapacity", "TOTAL", "RequestItems", Obj(arn, byARN, name, byName))
		}

		gr := p.Call("BatchGetItem", req)
		if !gr.OK() {
			p.Note("BatchGetItem %s (nameFirst=%v) -> %s", label, nameFirst, gr.Short())

			return
		}

		resp, _ := gr.JSON["Responses"].(map[string]any)
		parts := make([]string, 0)

		for k, v := range resp {
			parts = append(parts, fmt.Sprintf("Responses[%q]=%s", k, Pretty(v)))
		}

		p.Note("BatchGetItem %s (nameFirst=%v) -> %s ; ConsumedCapacity=%s ; UnprocessedKeys=%s",
			label, nameFirst, strings.Join(parts, " ; "), Pretty(gr.JSON["ConsumedCapacity"]), Pretty(gr.JSON["UnprocessedKeys"]))
	}

	for _, nf := range []bool{true, false} {
		get("a via name, b via ARN", Obj("Keys", keys("a")), Obj("Keys", keys("b")), nf)
		get("same key a via both", Obj("Keys", keys("a")), Obj("Keys", keys("a")), nf)
		get("projection n on name, m on ARN", Obj("Keys", keys("a"), "ProjectionExpression", "#x", "ExpressionAttributeNames", Obj("#x", "n")),
			Obj("Keys", keys("b"), "ProjectionExpression", "#x", "ExpressionAttributeNames", Obj("#x", "m")), nf)
		get("eventually consistent on name, ConsistentRead on ARN", Obj("Keys", keys("a")),
			Obj("Keys", keys("b"), "ConsistentRead", true), nf)
		get("ConsistentRead on name, eventually consistent on ARN", Obj("Keys", keys("a"), "ConsistentRead", true),
			Obj("Keys", keys("b")), nf)
		get("empty Keys on name", Obj("Keys", keys()), Obj("Keys", keys("b")), nf)
		get("empty Keys on ARN", Obj("Keys", keys("a")), Obj("Keys", keys()), nf)
		get("bad projection on ARN", Obj("Keys", keys("a")),
			Obj("Keys", keys("b"), "ProjectionExpression", "("), nf)
		get("unused name on name", Obj("Keys", keys("a"), "ProjectionExpression", "#n", "ExpressionAttributeNames", Obj("#n", "n", "#x", "n")),
			Obj("Keys", keys("b")), nf)
		get("three keys: a name, missing zz ARN, b ARN", Obj("Keys", keys("a")), Obj("Keys", keys("zz", "b")), nf)
	}

	// empty write lists
	r = p.Call("BatchWriteItem", Obj("RequestItems", Obj(name, Arr(), arn, put("e1", "1"))))
	p.Note("BatchWriteItem empty list by name, put by ARN -> %s", r.Short())

	r = p.Call("BatchWriteItem", Obj("RequestItems", Obj(name, put("e2", "1"), arn, Arr())))
	p.Note("BatchWriteItem put by name, empty list by ARN -> %s", r.Short())
}

// ---- item 6a ------------------------------------------------------------------------------

func capPKSKTable(p *Probe, suffix string) string {
	name := p.TableName(suffix)
	p.CreateTable(name, Obj(
		"TableName", name, "BillingMode", "PAY_PER_REQUEST",
		"AttributeDefinitions", Arr(Obj("AttributeName", "pk", "AttributeType", "S"), Obj("AttributeName", "sk", "AttributeType", "S")),
		"KeySchema", Arr(Obj("AttributeName", "pk", "KeyType", "HASH"), Obj("AttributeName", "sk", "KeyType", "RANGE")),
	))

	return name
}

func capKeys(r Resp) string {
	items, _ := r.JSON["Items"].([]any)
	out := make([]string, 0, len(items))

	for _, it := range items {
		m, _ := it.(map[string]any)
		pk, _ := m["pk"].(map[string]any)
		sk, _ := m["sk"].(map[string]any)
		out = append(out, fmt.Sprintf("%v/%v", pk["S"], sk["S"]))
	}

	return "[" + strings.Join(out, " ") + "]"
}

func capResult(r Resp) string {
	if !r.OK() {
		return r.Short()
	}

	return fmt.Sprintf("OK items=%s Count=%v ScannedCount=%v LastEvaluatedKey=%s", capKeys(r), r.JSON["Count"], r.JSON["ScannedCount"], Pretty(r.JSON["LastEvaluatedKey"]))
}

func capLEKAtRangeEnd(p *Probe) {
	t := capPKSKTable(p, "t")

	// fuzz finding shape: a/1, a/2, a/3
	for _, sk := range []string{"1", "2", "3"} {
		capPut(p, t, Obj("pk", capStr("a"), "sk", capStr(sk)))
	}

	q := func(label string, cond string, vals Raw, limit int, forward bool, start Raw) Resp {
		body := []any{"TableName", t, "KeyConditionExpression", cond, "ExpressionAttributeValues", vals, "ScanIndexForward", forward}
		if limit > 0 {
			body = append(body, "Limit", limit)
		}

		if start != "" {
			body = append(body, "ExclusiveStartKey", start)
		}

		r := p.Call("Query", Obj(body...))
		p.Note("%s -> %s", label, capResult(r))

		return r
	}

	between := Obj(":p", capStr("a"), ":lo", capStr("1"), ":hi", capStr("2"))
	le := Obj(":p", capStr("a"), ":hi", capStr("2"))

	r1 := q("BETWEEN 1 AND 2 Limit 2 (page fills exactly on the inclusive end)", "pk = :p AND sk BETWEEN :lo AND :hi", between, 2, true, "")
	if lek, ok := r1.JSON["LastEvaluatedKey"]; ok {
		q("  next page from that LastEvaluatedKey", "pk = :p AND sk BETWEEN :lo AND :hi", between, 2, true, capJSON(lek))
	}

	q("BETWEEN 1 AND 2 Limit 3 (page not full)", "pk = :p AND sk BETWEEN :lo AND :hi", between, 3, true, "")
	q("BETWEEN 1 AND 2 Limit 1", "pk = :p AND sk BETWEEN :lo AND :hi", between, 1, true, "")
	q("sk <= 2 Limit 2", "pk = :p AND sk <= :hi", le, 2, true, "")
	q("sk <= 2 Limit 3", "pk = :p AND sk <= :hi", le, 3, true, "")
	q("sk = 2 Limit 1", "pk = :p AND sk = :hi", le, 1, true, "")
	q("sk >= 2 Limit 2 backward (ends on 2 going backward: 3? no, 3,2)", "pk = :p AND sk >= :hi", le, 2, false, "")
	q("sk >= 2 Limit 2 forward (2,3: ends past the bound)", "pk = :p AND sk >= :hi", le, 2, true, "")
	q("sk < 3 Limit 2 (exclusive bound)", "pk = :p AND sk < :hi3", Obj(":p", capStr("a"), ":hi3", capStr("3")), 2, true, "")
	q("pk only Limit 3 (all items, end of partition)", "pk = :p", Obj(":p", capStr("a")), 3, true, "")
	q("begins_with(sk, 1) Limit 1", "pk = :p AND begins_with(sk, :b)", Obj(":p", capStr("a"), ":b", capStr("1")), 1, true, "")

	// --- ExclusiveStartKey at the bound on a table (skSetup shape: p/a, p/b, p/c, q/a)
	t2 := capPKSKTable(p, "t2")

	for _, it := range [][2]string{{"p", "a"}, {"p", "b"}, {"p", "c"}, {"q", "a"}} {
		capPut(p, t2, Obj("pk", capStr(it[0]), "sk", capStr(it[1])))
	}

	conds := []string{
		"pk = :p AND sk > :s", "pk = :p AND sk >= :s", "pk = :p AND sk < :s", "pk = :p AND sk <= :s",
		"pk = :p AND sk = :s", "pk = :p AND sk BETWEEN :s AND :t", "pk = :p AND begins_with(sk, :s)",
		"pk = :p AND :s >= sk", "pk = :p AND :s <= sk",
	}

	for _, cond := range conds {
		for _, forward := range []bool{true, false} {
			for _, sk := range []string{"a", "b", "bb", "c", "d", "e"} {
				vals := Obj(":p", capStr("p"), ":s", capStr("b"))
				if strings.Contains(cond, ":t") {
					vals = Obj(":p", capStr("p"), ":s", capStr("b"), ":t", capStr("d"))
				}

				r := p.Call("Query", Obj("TableName", t2, "KeyConditionExpression", cond, "ExpressionAttributeValues", vals,
					"ScanIndexForward", forward, "ExclusiveStartKey", Obj("pk", capStr("p"), "sk", capStr(sk))))
				p.Note("start key p/%s, [%s] forward=%v (:s=b :t=d; items p/a p/b p/c) -> %s", sk, cond, forward, capResult(r))
			}
		}
	}
}

// ---- item 6b ------------------------------------------------------------------------------

func capIndexPagingTies(p *Probe) { //nolint:gocognit // one probe script, read top to bottom
	name := p.TableName("t")
	p.CreateTable(name, Obj(
		"TableName", name, "BillingMode", "PAY_PER_REQUEST",
		"AttributeDefinitions", Arr(
			Obj("AttributeName", "pk", "AttributeType", "S"), Obj("AttributeName", "sk", "AttributeType", "S"),
			Obj("AttributeName", "g", "AttributeType", "S")),
		"KeySchema", Arr(Obj("AttributeName", "pk", "KeyType", "HASH"), Obj("AttributeName", "sk", "KeyType", "RANGE")),
		"GlobalSecondaryIndexes", Arr(Obj("IndexName", "by-g",
			"KeySchema", Arr(Obj("AttributeName", "g", "KeyType", "HASH"), Obj("AttributeName", "sk", "KeyType", "RANGE")),
			"Projection", Obj("ProjectionType", "ALL"))),
	))

	for _, it := range [][2]string{{"c", "1"}, {"c", "x.y"}, {"b", "y"}, {"c", "y"}} {
		capPut(p, name, Obj("pk", capStr(it[0]), "sk", capStr(it[1]), "g", capStr("g1")))
	}

	walk := func(label, cond string, vals Raw, limit int, forward bool) {
		var start Raw
		var pages []string

		for i := range 12 {
			body := []any{
				"TableName", name, "IndexName", "by-g", "KeyConditionExpression", cond,
				"ExpressionAttributeValues", vals, "ScanIndexForward", forward,
			}
			if limit > 0 {
				body = append(body, "Limit", limit)
			}

			if start != "" {
				body = append(body, "ExclusiveStartKey", start)
			}

			r := p.Call("Query", Obj(body...))
			if !r.OK() {
				pages = append(pages, r.Short())

				break
			}

			pages = append(pages, fmt.Sprintf("page%d %s LEK=%s", i+1, capKeys(r), Pretty(r.JSON["LastEvaluatedKey"])))

			lek, ok := r.JSON["LastEvaluatedKey"]
			if !ok {
				break
			}

			start = capJSON(lek)
		}

		p.Note("%s limit=%d forward=%v: %s", label, limit, forward, strings.Join(pages, " || "))
	}

	between := Obj(":g", capStr("g1"), ":lo", capStr("1"), ":hi", capStr("y"))
	cond := "g = :g AND sk BETWEEN :lo AND :hi"

	walk("unpaged BETWEEN 1 AND y", cond, between, 0, true)

	for _, lim := range []int{3, 2, 1} {
		walk("BETWEEN 1 AND y", cond, between, lim, true)
	}

	for _, lim := range []int{3, 2, 1} {
		walk("BETWEEN 1 AND y", cond, between, lim, false)
	}

	le := Obj(":g", capStr("g1"), ":hi", capStr("y"))
	for _, lim := range []int{3, 2, 1} {
		walk("sk <= y", "g = :g AND sk <= :hi", le, lim, true)
	}

	eq := Obj(":g", capStr("g1"), ":hi", capStr("y"))
	for _, lim := range []int{2, 1} {
		walk("sk = y (two tied items)", "g = :g AND sk = :hi", eq, lim, true)
	}

	// no range condition, for reference
	all := Obj(":g", capStr("g1"))
	for _, lim := range []int{3, 2, 1} {
		walk("g = g1 only", "g = :g", all, lim, true)
	}
}

package main

import (
	"fmt"
	"slices"
	"sort"
	"strings"
)

// Fourth round (#463): the pairs of a request enum and another error that R2OrderConsumedCapacityFOO
// and R2OrderRVOCCF do not have.
func init() {
	register(Case{Name: "R4RequestEnumOrder", Issue: "#463 request enums against the errors round 2 left out, 3 repeats per pair", Run: r4RequestEnumOrder})
}

// r4enumWinners names the errors an answer reports: the enums among them, or OTHER. A ReturnValues has
// two wordings, the second one next to a missing TableName. The record was made before the second was
// matched, so its PAIR lines of "no TableName + RV" say OTHER: read the answers above them.
func r4enumWinners(answer string) string {
	var won []string

	for _, e := range []struct {
		name  string
		texts []string
	}{
		{"RCC", []string{"'returnConsumedCapacity'"}},
		{"RV", []string{"[ALL_OLD, UPDATED_OLD, ALL_NEW, UPDATED_NEW, NONE]", "'returnValues'"}},
		{"RVOCCF", []string{"eturnValuesOnConditionCheckFailure'"}},
	} {
		if slices.ContainsFunc(e.texts, func(text string) bool { return strings.Contains(answer, text) }) {
			won = append(won, e.name)
		}
	}

	if len(won) == 0 {
		return "OTHER"
	}

	if strings.Contains(answer, "validation errors detected") {
		won = append(won, "aggregated")
	}

	return strings.Join(won, "+")
}

// r4enumPair sends the other error alone, which must fail, and then with each invalid enum.
func r4enumPair(p *Probe, label, op string, enums []string, body func(enum string) Raw) {
	control := p.Call(op, body(""))
	if control.OK() {
		p.Note("BAD CONTROL %s %s -> 200", op, label)

		return
	}

	p.Note("[control] %s %s -> %s", op, label, r2oSum(control))

	for _, enum := range enums {
		tally := p.Repeat(3, 0, op+" "+label+" + "+enum, op, body(enum), nil)
		winners := map[string]int{}

		for answer, n := range tally {
			winners[r4enumWinners(answer)] += n
		}

		parts := make([]string, 0, len(winners))
		for who, n := range winners {
			parts = append(parts, fmt.Sprintf("%s x%d", who, n))
		}

		sort.Strings(parts)
		p.Note("PAIR %s %s + %s => %s", op, label, enum, strings.Join(parts, ", "))
	}
}

// r4enumFields are the members that make each enum invalid.
func r4enumFields(enum string) []any {
	var out []any

	for _, name := range strings.Split(enum, "&") {
		switch name {
		case "RCC":
			out = append(out, "ReturnConsumedCapacity", "FOO")
		case "RV":
			out = append(out, "ReturnValues", "BOGUS")
		case "RVOCCF":
			out = append(out, "ReturnValuesOnConditionCheckFailure", "BOGUS")
		}
	}

	return out
}

// r4enumBody is a body with the members kv and the invalid enum.
func r4enumBody(kv ...any) func(string) Raw {
	return func(enum string) Raw {
		return Obj(append(append([]any{}, kv...), r4enumFields(enum)...)...)
	}
}

func r4RequestEnumOrder(p *Probe) {
	t := capIDTable(p, "t")
	capPut(p, t, Obj("id", capStr("k1"), "name", capStr("x")))

	r4enumWrites(p, t)
	r4enumTransactions(p, t)
	r4enumReads(p, t)
}

func r4enumWrites(p *Probe, t string) {
	all, both := []string{"RCC", "RV", "RVOCCF"}, []string{"RV", "RVOCCF"}
	big, longName := strings.Repeat("x", 410*1024), strings.Repeat("n", 64*1024)
	key, missing := capID("k1"), "m224-does-not-exist"
	exists := "attribute_exists(id)"
	expected := Obj("name", Obj("Exists", false))

	put := func(label string, enums []string, item Raw, more ...any) {
		r4enumPair(p, label, "PutItem", enums, r4enumBody(append([]any{"TableName", t, "Item", item}, more...)...))
	}

	r4enumPair(p, "missing table", "PutItem", both, r4enumBody("TableName", missing, "Item", key))
	put("item without key", all, Obj("name", capStr("x")))
	put("wrong key type", all, Obj("id", N("1")))
	put("bad number", all, Obj("id", capStr("k1"), "n", N("abc")))
	put("oversized item", all, Obj("id", capStr("k1"), "d", capStr(big)))
	put("empty attribute name", all, Obj("id", capStr("k1"), "", capStr("x")))
	put("attribute name of 64 KB", all, Obj("id", capStr("k1"), longName, capStr("x")))
	put("empty name in ExpressionAttributeNames", all, key, "ConditionExpression", "attribute_exists(#n)", "ExpressionAttributeNames", Obj("#n", ""))
	put("Expected with ConditionExpression", all, key, "ConditionExpression", exists, "Expected", expected)
	put("condition syntax error", both, key, "ConditionExpression", "attribute_exists(")
	put("condition fails", both, key, "ConditionExpression", "attribute_not_exists(id)")

	del := func(label string, enums []string, key Raw, more ...any) {
		r4enumPair(p, label, "DeleteItem", enums, r4enumBody(append([]any{"TableName", t, "Key", key}, more...)...))
	}

	r4enumPair(p, "missing table", "DeleteItem", all, r4enumBody("TableName", missing, "Key", key))
	del("wrong key type", all, Obj("id", N("1")))
	del("Expected with ConditionExpression", all, key, "ConditionExpression", exists, "Expected", expected)
	del("condition syntax error", both, key, "ConditionExpression", "attribute_exists(")
	del("unused name", both, key, "ConditionExpression", exists, "ExpressionAttributeNames", Obj("#u", "u"))

	update := func(label string, enums []string, key Raw, expr string, vals Raw, more ...any) {
		body := []any{"TableName", t, "Key", key, "UpdateExpression", expr, "ExpressionAttributeValues", vals}
		r4enumPair(p, label, "UpdateItem", enums, r4enumBody(append(body, more...)...))
	}

	value := Obj(":v", capStr("y"))

	r4enumPair(p, "missing table", "UpdateItem", all,
		r4enumBody("TableName", missing, "Key", key, "UpdateExpression", "SET a = :v", "ExpressionAttributeValues", value))
	update("wrong key type", all, Obj("id", N("1")), "SET a = :v", value)
	update("bad number", all, key, "SET a = :v", Obj(":v", N("abc")))
	update("oversized value", all, key, "SET a = :v", Obj(":v", capStr(big)))
	update("empty name in ExpressionAttributeNames", all, key, "SET #n = :v", value, "ExpressionAttributeNames", Obj("#n", ""))
	update("AttributeUpdates with UpdateExpression", all, key, "SET a = :v", value,
		"AttributeUpdates", Obj("a", Obj("Value", capStr("z"), "Action", "PUT")))
	update("update of the key", all, key, "SET id = :v", value)
	update("update syntax error", both, key, "SET a = ", value)
	update("unused value", both, key, "SET a = :v", Obj(":v", capStr("y"), ":w", capStr("w")))

	// The enums against each other, and against the table name.
	for _, op := range []string{"PutItem", "DeleteItem", "UpdateItem"} {
		member := "Key"
		if op == "PutItem" {
			member = "Item"
		}

		for _, enum := range []string{"RV&RVOCCF", "RCC&RV&RVOCCF"} {
			p.Repeat(3, 0, op+" "+enum, op, r4enumBody("TableName", t, member, key)(enum), nil)
		}

		r4enumPair(p, "no TableName", op, all, r4enumBody(member, key))
		r4enumPair(p, "empty TableName", op, all, r4enumBody("TableName", "", member, key))
		r4enumPair(p, "TableName ab", op, all, r4enumBody("TableName", "ab", member, key))
	}
}

func r4enumTransactions(p *Probe, t string) {
	key := capID("k1")
	filler := Obj("Put", Obj("TableName", t, "Item", capID("k2")))
	put := func(table string, item Raw, enum string) Raw {
		return Obj("Put", r4enumBody("TableName", table, "Item", item)(enum))
	}

	// Same item: the enum with the other error. Earlier item: the other error, then the enum.
	for _, other := range []struct {
		label, table string
		item         Raw
	}{
		{"missing table", "m224-does-not-exist", key},
		{"item without key", t, Obj("name", capStr("x"))},
		{"bad number", t, Obj("id", capStr("k1"), "n", N("abc"))},
		{"empty attribute name", t, Obj("id", capStr("k1"), "", capStr("x"))},
		{"oversized item", t, Obj("id", capStr("k1"), "d", capStr(strings.Repeat("x", 410*1024)))},
	} {
		r4enumPair(p, other.label+", same item", "TransactWriteItems", []string{"RVOCCF"}, func(enum string) Raw {
			return Obj("TransactItems", Arr(put(other.table, other.item, enum), filler))
		})
		r4enumPair(p, other.label+", item before", "TransactWriteItems", []string{"RVOCCF"}, func(enum string) Raw {
			return Obj("TransactItems", Arr(put(other.table, other.item, ""), put(t, capID("k3"), enum)))
		})
		r4enumPair(p, other.label+", item after", "TransactWriteItems", []string{"RVOCCF"}, func(enum string) Raw {
			return Obj("TransactItems", Arr(put(t, capID("k3"), enum), put(other.table, other.item, "")))
		})
	}

	r4enumPair(p, "same target twice", "TransactWriteItems", []string{"RVOCCF"}, func(enum string) Raw {
		return Obj("TransactItems", Arr(put(t, key, enum), put(t, key, "")))
	})

	used := t[max(0, len(t)-30):] // a token of this run
	p.MustCall("TransactWriteItems", Obj("ClientRequestToken", used, "TransactItems", Arr(filler)))
	r4enumPair(p, "token used with other items", "TransactWriteItems", []string{"RVOCCF"}, func(enum string) Raw {
		return Obj("ClientRequestToken", used, "TransactItems", Arr(put(t, capID("k4"), enum)))
	})

	for _, length := range []int{0, 37} {
		r4enumPair(p, fmt.Sprintf("token of %d characters", length), "TransactWriteItems", []string{"RCC"},
			r4enumBody("ClientRequestToken", strings.Repeat("t", length), "TransactItems", Arr(filler)))
	}

	r4enumPair(p, "TableName ab", "TransactWriteItems", []string{"RCC"}, r4enumBody("TransactItems", Arr(put("ab", key, ""))))
	r4enumPair(p, "item without Get", "TransactGetItems", []string{"RCC"}, r4enumBody("TransactItems", Arr(Obj())))
}

func r4enumReads(p *Probe, t string) {
	rcc := []string{"RCC"}
	value := Obj(":v", capStr("k1"))
	filter := Obj("name", Obj("AttributeValueList", Arr(capStr("x")), "ComparisonOperator", "EQ"))

	r4enumPair(p, "Segment not under TotalSegments", "Scan", rcc, r4enumBody("TableName", t, "Segment", 2, "TotalSegments", 2))
	r4enumPair(p, "Segment without TotalSegments", "Scan", rcc, r4enumBody("TableName", t, "Segment", 0))
	r4enumPair(p, "TotalSegments 0", "Scan", rcc, r4enumBody("TableName", t, "Segment", 0, "TotalSegments", 0))
	r4enumPair(p, "ScanFilter with FilterExpression", "Scan", rcc,
		r4enumBody("TableName", t, "ScanFilter", filter, "FilterExpression", "id = :v", "ExpressionAttributeValues", value))
	r4enumPair(p, "QueryFilter with KeyConditionExpression", "Query", rcc,
		r4enumBody("TableName", t, "KeyConditionExpression", "id = :v", "ExpressionAttributeValues", value, "QueryFilter", filter))
	r4enumPair(p, "AttributesToGet with ProjectionExpression", "GetItem", rcc,
		r4enumBody("TableName", t, "Key", capID("k1"), "AttributesToGet", Arr("id"), "ProjectionExpression", "id"))

	for _, name := range []string{"", "ab"} {
		r4enumPair(p, fmt.Sprintf("TableName %q", name), "Query", rcc,
			r4enumBody("TableName", name, "KeyConditionExpression", "id = :v", "ExpressionAttributeValues", value))
	}

	r4enumPair(p, "no TableName", "Query", rcc, r4enumBody("KeyConditionExpression", "id = :v", "ExpressionAttributeValues", value))
	r4enumPair(p, "empty TableName", "GetItem", rcc, r4enumBody("TableName", "", "Key", capID("k1")))
	r4enumPair(p, "empty TableName", "Scan", rcc, r4enumBody("TableName", ""))

	keys := make([]any, 101)
	for i := range keys {
		keys[i] = capID(fmt.Sprintf("k%d", i))
	}

	batch := func(label, table string, entry Raw) {
		r4enumPair(p, label, "BatchGetItem", rcc, r4enumBody("RequestItems", Obj(table, entry)))
	}

	batch("101 keys", t, Obj("Keys", Arr(keys...)))
	batch("no keys", t, Obj("Keys", Arr()))
	batch("TableName ab", "ab", Obj("Keys", Arr(capID("k1"))))
	batch("AttributesToGet with ProjectionExpression", t,
		Obj("Keys", Arr(capID("k1")), "AttributesToGet", Arr("id"), "ProjectionExpression", "id"))
	batch("names without an expression", t, Obj("Keys", Arr(capID("k1")), "ExpressionAttributeNames", Obj("#n", "name")))
}

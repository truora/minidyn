package main

import (
	"crypto/rand"
	"encoding/hex"
	"fmt"
	"strings"
	"time"
)

func init() {
	register(
		Case{Name: "TxnReturnValuesInvalid", Issue: "#224 txn: invalid ReturnValuesOnConditionCheckFailure in TransactWriteItems", Run: txnRVInvalid},
		Case{Name: "TxnReturnValuesOrder", Issue: "#439: bad ReturnValuesOnConditionCheckFailure vs expression errors", Run: txnRVOrder},
		Case{Name: "TxnNullEntry", Issue: "null entry in TransactItems", Run: txnNullEntry},
		Case{Name: "TxnEmptyToken", Issue: "empty / too long ClientRequestToken", Run: txnEmptyToken},
		Case{Name: "TxnUpdateOfKey", Issue: "#414/#181: Update of a key attribute in a transaction", Run: txnUpdateOfKey},
		Case{Name: "TxnTokenReplayCapacity", Issue: "#345/#384/#392: replay bills every item", Run: txnTokenReplayCapacity},
		Case{Name: "TxnTokenMismatchVsUnusedName", Issue: "#345: mismatch vs unused names / bad placeholder keys", Run: txnTokenMismatch},
		Case{Name: "TxnTokenTableARN", Issue: "#345/#348: token with table ARN vs name", Run: txnTokenARN},
		Case{Name: "TxnTokenReplayInvalidCapacity", Issue: "#448: replay with ReturnConsumedCapacity FOO", Run: txnTokenFoo},
		Case{Name: "TxnTokenExpiry", Issue: "token reused after 10 minutes", Slow: true, Run: txnTokenExpiry},
		Case{Name: "TxnTableARN", Issue: "#348/#385: table ARN as TableName in transactions, malformed ARNs", Run: txnTableARN},
	)
}

func txnHex() string {
	b := make([]byte, 6)
	_, _ = rand.Read(b)

	return hex.EncodeToString(b)
}

func txnTok(prefix string) string { return prefix + "-" + txnHex() }

func txnBody(r Resp) string {
	if r.OK() {
		return "200 " + clip(r.Raw)
	}

	return r.Short()
}

// txnItem builds one TransactWriteItem. kind is Put, Update, Delete or ConditionCheck.
func txnItem(kind, tbl, id string, kv ...any) Raw {
	field := "Key"
	if kind == "Put" {
		field = "Item"
	}

	all := append([]any{"TableName", tbl, field, Obj("pk", S(id))}, kv...)

	return Obj(kind, Obj(all...))
}

func txnWrite(items ...any) Raw { return Obj("TransactItems", Arr(items...)) }

func txnWriteWith(items Raw, kv ...any) Raw {
	all := append([]any{"TransactItems", items}, kv...)

	return Obj(all...)
}

var txnKinds = []string{"Put", "Update", "Delete", "ConditionCheck"}

// txnKV builds the fields of an item of a kind with a variant of expression problem and a
// ReturnValuesOnConditionCheckFailure value (empty means absent).
func txnKV(kind, variant, bad string) []any {
	cond, upd := "", ""

	var vals []any

	switch kind {
	case "Update":
		upd = "SET n = :v"
		vals = []any{":v", N("1")}
	case "ConditionCheck":
		cond = "attribute_exists(pk)"
	}

	switch variant {
	case "cond":
		cond = "attribute_not_exists("
	case "upd":
		upd = "SET = :v"
	case "unused":
		vals = append(vals, ":x", N("1"))
	case "undef":
		if kind == "Update" {
			upd = "SET n = :zz"
			vals = nil
		} else {
			cond = "pk = :zz"
			vals = nil
		}
	}

	var kv []any

	if cond != "" {
		kv = append(kv, "ConditionExpression", cond)
	}

	if upd != "" {
		kv = append(kv, "UpdateExpression", upd)
	}

	if vals != nil {
		kv = append(kv, "ExpressionAttributeValues", Obj(vals...))
	}

	if bad != "" {
		kv = append(kv, "ReturnValuesOnConditionCheckFailure", bad)
	}

	return kv
}

func txnRVInvalid(p *Probe) {
	tbl := p.SimpleTable("t", false)

	for _, kind := range txnKinds {
		for _, pos := range []int{1, 2} {
			badItem := txnItem(kind, tbl, "bad-"+kind, txnKV(kind, "", "BOGUS")...)
			filler := txnItem("Put", tbl, "filler-"+kind)

			items := []any{badItem}
			if pos == 2 {
				items = []any{filler, badItem}
			}

			r := p.Call("TransactWriteItems", txnWrite(items...))
			p.Note("%s with BOGUS at position %d -> %s", kind, pos, txnBody(r))
		}
	}

	for _, v := range []string{"all_old", "", "NONE", "ALL_NEW", "ALL_OLD"} {
		r := p.Call("TransactWriteItems", txnWrite(txnItem("Put", tbl, "v-"+v, "ConditionExpression", "attribute_not_exists(pk)", "ReturnValuesOnConditionCheckFailure", v)))
		p.Note("Put with value %q -> %s", v, txnBody(r))
	}
}

func txnRVOrder(p *Probe) {
	tbl := p.SimpleTable("t", false)

	for _, kind := range txnKinds {
		for _, variant := range []string{"cond", "upd", "unused", "undef"} {
			if variant == "upd" && kind != "Update" {
				continue
			}

			ctrl := p.Call("TransactWriteItems", txnWrite(txnItem(kind, tbl, "o1", txnKV(kind, variant, "")...)))
			p.Note("[control, no bad value] %s/%s -> %s", kind, variant, txnBody(ctrl))

			r := p.Call("TransactWriteItems", txnWrite(txnItem(kind, tbl, "o1", txnKV(kind, variant, "BOGUS")...)))
			p.Note("%s/%s + BOGUS -> %s", kind, variant, txnBody(r))
		}
	}

	// Bad value in item 2, expression error in item 1.
	for _, kind := range txnKinds {
		variant := "cond"
		if kind == "Update" {
			variant = "upd"
		}

		first := txnItem(kind, tbl, "o1", txnKV(kind, variant, "")...)
		second := txnItem("Put", tbl, "o2", "ConditionExpression", "attribute_not_exists(pk)", "ReturnValuesOnConditionCheckFailure", "BOGUS")
		r := p.Call("TransactWriteItems", txnWrite(first, second))
		p.Note("item1 %s/%s (expression error), item2 Put BOGUS -> %s", kind, variant, txnBody(r))
	}

	// Single-item operations.
	key := Obj("pk", S("s1"))

	for _, bad := range []string{"", "BOGUS"} {
		label := "bad=" + bad
		if bad == "" {
			label = "control (no bad value)"
		}

		extra := []any{}
		if bad != "" {
			extra = []any{"ReturnValuesOnConditionCheckFailure", bad}
		}

		build := func(kv ...any) Raw { return Obj(append(kv, extra...)...) }

		r := p.Call("UpdateItem", build("TableName", tbl, "Key", key, "UpdateExpression", "SET = :v", "ExpressionAttributeValues", Obj(":v", N("1"))))
		p.Note("UpdateItem update syntax error, %s -> %s", label, txnBody(r))

		r = p.Call("UpdateItem", build("TableName", tbl, "Key", key, "UpdateExpression", "SET n = :v", "ConditionExpression", "attribute_not_exists(", "ExpressionAttributeValues", Obj(":v", N("1"))))
		p.Note("UpdateItem condition syntax error, %s -> %s", label, txnBody(r))

		r = p.Call("UpdateItem", build("TableName", tbl, "Key", key, "UpdateExpression", "SET n = :v", "ExpressionAttributeValues", Obj(":v", N("1"), ":x", N("2"))))
		p.Note("UpdateItem unused value, %s -> %s", label, txnBody(r))

		r = p.Call("UpdateItem", build("TableName", tbl, "Key", key, "UpdateExpression", "SET n = :zz"))
		p.Note("UpdateItem undefined value, %s -> %s", label, txnBody(r))

		r = p.Call("PutItem", build("TableName", tbl, "Item", key, "ConditionExpression", "attribute_not_exists("))
		p.Note("PutItem condition syntax error, %s -> %s", label, txnBody(r))

		r = p.Call("PutItem", build("TableName", tbl, "Item", key, "ConditionExpression", "attribute_not_exists(pk)", "ExpressionAttributeValues", Obj(":x", N("1"))))
		p.Note("PutItem unused value, %s -> %s", label, txnBody(r))

		r = p.Call("PutItem", build("TableName", tbl, "Item", key, "ConditionExpression", "pk = :zz"))
		p.Note("PutItem undefined value, %s -> %s", label, txnBody(r))

		r = p.Call("DeleteItem", build("TableName", tbl, "Key", key, "ConditionExpression", "attribute_not_exists("))
		p.Note("DeleteItem condition syntax error, %s -> %s", label, txnBody(r))

		r = p.Call("DeleteItem", build("TableName", tbl, "Key", key, "ConditionExpression", "attribute_not_exists(pk)", "ExpressionAttributeValues", Obj(":x", N("1"))))
		p.Note("DeleteItem unused value, %s -> %s", label, txnBody(r))

		r = p.Call("DeleteItem", build("TableName", tbl, "Key", key, "ConditionExpression", "pk = :zz"))
		p.Note("DeleteItem undefined value, %s -> %s", label, txnBody(r))
	}
}

func txnNullEntry(p *Probe) {
	tbl := p.SimpleTable("t", false)
	put := txnItem("Put", tbl, "n1")
	null := Raw("null")

	for _, c := range []struct {
		name  string
		items []any
	}{
		{"[Put, null]", []any{put, null}},
		{"[null, Put]", []any{null, put}},
		{"[null]", []any{null}},
		{"[{}]", []any{Raw("{}")}},
	} {
		r := p.Call("TransactWriteItems", txnWrite(c.items...))
		p.Note("TransactWriteItems %s -> %s", c.name, txnBody(r))
	}

	get := Obj("Get", Obj("TableName", tbl, "Key", Obj("pk", S("n1"))))

	for _, c := range []struct {
		name  string
		items []any
	}{
		{"[Get, null]", []any{get, null}},
		{"[null, Get]", []any{null, get}},
		{"[null]", []any{null}},
	} {
		r := p.Call("TransactGetItems", Obj("TransactItems", Arr(c.items...)))
		p.Note("TransactGetItems %s -> %s", c.name, txnBody(r))
	}
}

func txnEmptyToken(p *Probe) {
	tbl := p.SimpleTable("t", false)

	for _, tok := range []string{"", strings.Repeat("a", 24) + txnHex(), strings.Repeat("a", 37), strings.Repeat("b", 52) + txnHex()} {
		r := p.Call("TransactWriteItems", txnWriteWith(Arr(txnItem("Put", tbl, "e-"+txnHex())), "ClientRequestToken", tok))
		p.Note("ClientRequestToken %q (len %d) -> %s", tok, len(tok), txnBody(r))
	}
}

func txnUpdateOfKey(p *Probe) {
	tbl := p.SimpleTable("t", false)

	check := func(id string) Raw {
		return txnItem("ConditionCheck", tbl, id, "ConditionExpression", "attribute_exists(zz)")
	}
	update := func(id string) Raw {
		return txnItem("Update", tbl, id, "UpdateExpression", "SET pk = :v", "ExpressionAttributeValues", Obj(":v", S("x")))
	}
	put := func(id string) Raw { return txnItem("Put", tbl, id) }

	for _, filler := range []string{"failing-checks", "puts"} {
		mk := func(id string) Raw {
			if filler == "puts" {
				return put(id)
			}

			return check(id)
		}

		for pos := 1; pos <= 3; pos++ {
			items := []any{}

			for i := 1; i <= 3; i++ {
				if i == pos {
					items = append(items, update("u"+fmt.Sprint(i)))
				} else {
					items = append(items, mk("f"+fmt.Sprint(i)))
				}
			}

			r := p.Call("TransactWriteItems", txnWrite(items...))
			p.Note("filler=%s, Update of key at position %d of 3 -> %s", filler, pos, txnBody(r))
		}
	}
}

func txnTokenReplayCapacity(p *Probe) {
	tbl := p.SimpleTable("t", false)
	tok := txnTok("replay")
	items := Arr(txnItem("Put", tbl, "1"), txnItem("Put", tbl, "2"), txnItem("Put", tbl, "3"))

	first := p.Call("TransactWriteItems", txnWriteWith(items, "ClientRequestToken", tok, "ReturnConsumedCapacity", "TOTAL"))
	p.Note("first call, 3 puts, TOTAL -> %s", txnBody(first))

	repeat := p.Call("TransactWriteItems", txnWriteWith(items, "ClientRequestToken", tok, "ReturnConsumedCapacity", "TOTAL"))
	p.Note("repeat, same params, TOTAL -> %s", txnBody(repeat))

	repeat = p.Call("TransactWriteItems", txnWriteWith(items, "ClientRequestToken", tok, "ReturnConsumedCapacity", "INDEXES"))
	p.Note("repeat, same params, INDEXES -> %s", txnBody(repeat))

	tok2 := txnTok("replay-first-none")
	p.Call("TransactWriteItems", txnWriteWith(items, "ClientRequestToken", tok2))
	repeat = p.Call("TransactWriteItems", txnWriteWith(items, "ClientRequestToken", tok2, "ReturnConsumedCapacity", "TOTAL"))
	p.Note("first call with no ReturnConsumedCapacity, repeat with TOTAL -> %s", txnBody(repeat))
}

func txnTokenMismatch(p *Probe) {
	tbl := p.SimpleTable("t", false)
	tok := txnTok("mm")

	first := p.Call("TransactWriteItems", txnWriteWith(Arr(txnItem("Put", tbl, "1")), "ClientRequestToken", tok))
	p.Note("first call -> %s", txnBody(first))

	other := func(extra ...any) Raw {
		kv := append([]any{"ConditionExpression", "attribute_not_exists(pk)"}, extra...)

		return txnWriteWith(Arr(txnItem("Put", tbl, "2", kv...)), "ClientRequestToken", tok)
	}

	r := p.Call("TransactWriteItems", other("ExpressionAttributeNames", Obj("#n", "name")))
	p.Note("repeat, other params + unused name #n -> %s", txnBody(r))

	r = p.Call("TransactWriteItems", other("ExpressionAttributeNames", Obj("n", "name")))
	p.Note("repeat, other params + name key without # -> %s", txnBody(r))

	r = p.Call("TransactWriteItems", other("ExpressionAttributeValues", Obj("v", N("1"))))
	p.Note("repeat, other params + value key without : -> %s", txnBody(r))

	r = p.Call("TransactWriteItems", other())
	p.Note("repeat, other params only -> %s", txnBody(r))

	// Baselines on a fresh token.
	for _, c := range []struct {
		name string
		kv   []any
	}{
		{"unused name #n", []any{"ExpressionAttributeNames", Obj("#n", "name")}},
		{"name key without #", []any{"ExpressionAttributeNames", Obj("n", "name")}},
		{"value key without :", []any{"ExpressionAttributeValues", Obj("v", N("1"))}},
	} {
		kv := append([]any{"ConditionExpression", "attribute_not_exists(pk)"}, c.kv...)
		r = p.Call("TransactWriteItems", txnWriteWith(Arr(txnItem("Put", tbl, "3", kv...)), "ClientRequestToken", txnTok("mm-fresh")))
		p.Note("baseline fresh token, %s -> %s", c.name, txnBody(r))
	}
}

func txnTokenARN(p *Probe) {
	tbl := p.SimpleTable("t", false)
	arn := p.TableARN(tbl)
	p.Note("table %s arn %s", tbl, arn)

	for _, c := range []struct{ name, a, b string }{
		{"name then ARN", tbl, arn},
		{"ARN then name", arn, tbl},
		{"ARN twice", arn, arn},
	} {
		tok := txnTok("arn")

		for i, ref := range []string{c.a, c.b} {
			r := p.Call("TransactWriteItems", txnWriteWith(Arr(txnItem("Put", ref, "1")), "ClientRequestToken", tok, "ReturnConsumedCapacity", "TOTAL"))
			p.Note("%s: call %d (%s) -> %s", c.name, i+1, ref, txnBody(r))
		}
	}
}

func txnTokenFoo(p *Probe) {
	tbl := p.SimpleTable("t", false)
	items := Arr(txnItem("Put", tbl, "1"))

	tok := txnTok("foo")
	r := p.Call("TransactWriteItems", txnWriteWith(items, "ClientRequestToken", tok))
	p.Note("first call -> %s", txnBody(r))

	r = p.Call("TransactWriteItems", txnWriteWith(items, "ClientRequestToken", tok, "ReturnConsumedCapacity", "FOO"))
	p.Note("replay same items + FOO -> %s", txnBody(r))

	r = p.Call("TransactWriteItems", txnWriteWith(Arr(txnItem("Put", tbl, "2")), "ClientRequestToken", tok, "ReturnConsumedCapacity", "FOO"))
	p.Note("repeat different items + FOO -> %s", txnBody(r))

	r = p.Call("TransactWriteItems", txnWriteWith(items, "ClientRequestToken", txnTok("foo-fresh"), "ReturnConsumedCapacity", "FOO"))
	p.Note("fresh token + FOO -> %s", txnBody(r))
}

func txnGet(p *Probe, tbl, id string) string {
	r := p.Call("GetItem", Obj("TableName", tbl, "Key", Obj("pk", S(id)), "ConsistentRead", true))

	return txnBody(r)
}

func txnTokenExpiry(p *Probe) {
	tbl := p.SimpleTable("t", false)
	same := Arr(txnItem("Put", tbl, "same", "ConditionExpression", "attribute_not_exists(pk)"))
	tokSame := txnTok("exp-same")
	tokOther := txnTok("exp-other")

	r := p.Call("TransactWriteItems", txnWriteWith(same, "ClientRequestToken", tokSame))
	p.Note("T1 first call (put same) -> %s", txnBody(r))

	r = p.Call("TransactWriteItems", txnWriteWith(Arr(txnItem("Put", tbl, "first")), "ClientRequestToken", tokOther))
	p.Note("T2 first call (put first) -> %s", txnBody(r))

	r = p.Call("DeleteItem", Obj("TableName", tbl, "Key", Obj("pk", S("same"))))
	p.Note("deleted item same -> %s", txnBody(r))

	r = p.Call("DeleteItem", Obj("TableName", tbl, "Key", Obj("pk", S("first"))))
	p.Note("deleted item first -> %s", txnBody(r))

	p.Note("sleeping 10.5 minutes from %s", time.Now().UTC().Format(time.RFC3339))
	time.Sleep(10*time.Minute + 30*time.Second)

	r = p.Call("TransactWriteItems", txnWriteWith(same, "ClientRequestToken", tokSame))
	p.Note("T1 repeat after 10.5 min, same params -> %s", txnBody(r))
	p.Note("GetItem same after T1 repeat -> %s", txnGet(p, tbl, "same"))

	r = p.Call("TransactWriteItems", txnWriteWith(Arr(txnItem("Put", tbl, "second")), "ClientRequestToken", tokOther))
	p.Note("T2 repeat after 10.5 min, other params (put second) -> %s", txnBody(r))
	p.Note("GetItem second after T2 repeat -> %s", txnGet(p, tbl, "second"))
	p.Note("GetItem first (deleted before; not re-applied unless replayed as new) -> %s", txnGet(p, tbl, "first"))
}

func txnTableARN(p *Probe) {
	tbl := p.SimpleTable("t", false)
	arn := p.TableARN(tbl)
	p.Note("table %s arn %s", tbl, arn)

	parts := strings.Split(arn, ":")
	if len(parts) != 6 {
		p.Fatalf("unexpected ARN %s", arn)
	}

	region, account, res := parts[3], parts[4], parts[5]
	mk := func(r, a string) string { return fmt.Sprintf("arn:aws:dynamodb:%s:%s:%s", r, a, res) }

	p.MustCall("PutItem", Obj("TableName", tbl, "Item", Obj("pk", S("a"))))

	// Real ARN in every operation.
	r := p.Call("TransactWriteItems", txnWrite(
		txnItem("Put", arn, "b"),
		txnItem("Update", arn, "a", "UpdateExpression", "SET n = :n", "ExpressionAttributeValues", Obj(":n", N("2")))))
	p.Note("TransactWriteItems Put+Update by ARN -> %s", txnBody(r))

	r = p.Call("TransactWriteItems", txnWrite(txnItem("ConditionCheck", arn, "a", "ConditionExpression", "attribute_exists(pk)")))
	p.Note("TransactWriteItems ConditionCheck by ARN -> %s", txnBody(r))

	r = p.Call("TransactWriteItems", txnWrite(txnItem("Delete", arn, "b")))
	p.Note("TransactWriteItems Delete by ARN -> %s", txnBody(r))

	r = p.Call("TransactGetItems", Obj("TransactItems", Arr(Obj("Get", Obj("TableName", arn, "Key", Obj("pk", S("a")))))))
	p.Note("TransactGetItems by ARN -> %s", txnBody(r))

	r = p.Call("GetItem", Obj("TableName", arn, "Key", Obj("pk", S("a"))))
	p.Note("GetItem by ARN (reference) -> %s", txnBody(r))

	// Wrong region / account / empty.
	other := "us-west-2"
	if region == other {
		other = "us-east-1"
	}

	for _, v := range []struct{ name, ref string }{
		{"empty region", mk("", account)},
		{"empty account", mk(region, "")},
		{"empty region and account", mk("", "")},
		{"other region " + other, mk(other, account)},
		{"us-west-2 region", mk("us-west-2", account)},
		{"wrong account 123456789012", mk(region, "123456789012")},
		{"empty region, wrong account", mk("", "123456789012")},
		{"wrong region and wrong account", mk("us-west-2", "123456789012")},
	} {
		w := p.Call("TransactWriteItems", txnWrite(txnItem("Put", v.ref, "w-"+txnHex())))
		p.Note("%s: TransactWriteItems Put -> %s [%s]", v.name, txnBody(w), v.ref)

		g := p.Call("TransactGetItems", Obj("TransactItems", Arr(Obj("Get", Obj("TableName", v.ref, "Key", Obj("pk", S("a")))))))
		p.Note("%s: TransactGetItems -> %s", v.name, txnBody(g))

		gi := p.Call("GetItem", Obj("TableName", v.ref, "Key", Obj("pk", S("a"))))
		p.Note("%s: GetItem -> %s", v.name, txnBody(gi))
	}
}

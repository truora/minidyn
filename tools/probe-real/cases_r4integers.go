package main

import (
	"fmt"
	"time"
)

// Fourth round (#466): what an integer parameter of a read accepts besides an integer.
func init() {
	register(Case{Name: "R4IntegerValues", Issue: "#466 JSON values of Limit, Segment and TotalSegments", Run: r4IntegerValues})
}

func r4IntegerValues(p *Probe) {
	t := pgCreate(p, "t", []string{"pk", "sk"}, nil, nil)

	for _, sk := range []string{"1", "2", "3", "4"} {
		pgPut(p, t, pgS("pk", "a", "sk", sk))
	}

	time.Sleep(3 * time.Second)
	p.Note("data: a/1..4. n is Count, key says whether the page has a LastEvaluatedKey")

	page := func(r Resp) string {
		if !r.OK() {
			return r.Short()
		}

		_, key := r.JSON["LastEvaluatedKey"]

		return fmt.Sprintf("OK n=%v key=%v", r.JSON["Count"], key)
	}
	names := func(r Resp) string {
		if !r.OK() {
			return r.Short()
		}

		list, _ := r.JSON["TableNames"].([]any)

		return fmt.Sprintf("OK n=%d", len(list))
	}

	for _, v := range []Raw{
		"2", "2.0", "1.5", "1.999", "0.5", "-0.5", "2e0", "15e-1", "1E400", `"2"`, `"x"`, `""`, "null", "true", "false", "[]", "[1]", "{}",
		"2147483647", "2147483648", "2147483648.5", "4294967296", "4294967297", "-2147483649", "-4294967295",
		"9223372036854775807", "9223372036854775808", "18446744073709551617",
	} {
		p.Repeat(2, 0, fmt.Sprintf("Query Limit %s", v), "Query",
			Obj("TableName", t, "KeyConditionExpression", "pk = :p", "ExpressionAttributeValues", pgS(":p", "a"), "Limit", v), page)
	}

	for _, v := range []Raw{"1.5", `"2"`, `"x"`, `""`, "true", "[]", "{}", "4294967297"} {
		p.Repeat(2, 0, fmt.Sprintf("Scan Limit %s", v), "Scan", Obj("TableName", t, "Limit", v), page)
		// Names after zzzz only: the record must not list the tables of the account.
		p.Repeat(2, 0, fmt.Sprintf("ListTables Limit %s", v), "ListTables", Obj("ExclusiveStartTableName", "zzzz", "Limit", v), names)
	}

	for _, v := range []Raw{"0", "0.5", "-0.5", "1.5", `"0"`, "true", "null", "4294967296"} {
		p.Repeat(2, 0, fmt.Sprintf("Scan Segment %s of 1", v), "Scan", Obj("TableName", t, "Segment", v, "TotalSegments", 1), page)
	}

	for _, v := range []Raw{"1", "1.5", "0.5", `"1"`, "true", "null", "4294967297"} {
		p.Repeat(2, 0, fmt.Sprintf("Scan Segment 0 of %s", v), "Scan", Obj("TableName", t, "Segment", 0, "TotalSegments", v), page)
	}

	// A value that cannot be read against the errors of the rest of the request.
	for _, c := range []struct {
		label string
		body  Raw
	}{
		{"no TableName", Obj("Limit", Raw(`"2"`))},
		{"a table that does not exist", Obj("TableName", "m224-missing", "Limit", Raw(`"2"`))},
		{"a filter with a syntax error", Obj("TableName", t, "FilterExpression", "((", "Limit", Raw(`"2"`))},
		{"Segment a list", Obj("TableName", t, "Limit", Raw(`"2"`), "Segment", Raw("[]"), "TotalSegments", 1)},
		{"Segment a list, sent first", Obj("TableName", t, "Segment", Raw("[]"), "TotalSegments", 1, "Limit", Raw(`"2"`))},
	} {
		p.Repeat(2, 0, `Scan Limit "2" and `+c.label, "Scan", c.body, page)
	}
}

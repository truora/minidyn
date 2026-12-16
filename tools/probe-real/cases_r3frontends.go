package main

import (
	"fmt"
)

// Cases for the differences between the two front ends (#507, #508, #510).
func init() {
	register(Case{
		Name:  "R3DescribeLSI",
		Issue: "#507 ItemCount of a local secondary index; #510 LocalSecondaryIndexes of a table without one",
		Run: func(p *Probe) {
			plain := p.SimpleTable("nolsi", true)

			d := p.Describe(plain)
			_, has := d["LocalSecondaryIndexes"]
			p.Note("DescribeTable of a table without an LSI: LocalSecondaryIndexes present=%v value=%s", has, Pretty(d["LocalSecondaryIndexes"]))

			n := p.TableName("lsi")
			lsi := fmt.Sprintf(`[{"IndexName":"byx","KeySchema":%s,"Projection":{"ProjectionType":"ALL"}}]`, tblKeys("pk:HASH", "x:RANGE"))
			r := p.CreateTable(n, fmt.Sprintf(`{"TableName":%q,"AttributeDefinitions":%s,"KeySchema":%s,"LocalSecondaryIndexes":%s,"BillingMode":"PAY_PER_REQUEST"}`,
				n, tblAttrs("pk", "sk", "x"), tblKeys("pk:HASH", "sk:RANGE"), lsi))

			created, _ := r.JSON["TableDescription"].(map[string]any)
			p.Note("CreateTable with an LSI: LocalSecondaryIndexes=%s", Pretty(created["LocalSecondaryIndexes"]))

			for i := 1; i <= 3; i++ {
				p.MustCall("PutItem", fmt.Sprintf(`{"TableName":%q,"Item":{"pk":{"S":"a"},"sk":{"S":"%d"},"x":{"S":"v%d"}}}`, n, i, i))
			}

			p.MustCall("PutItem", fmt.Sprintf(`{"TableName":%q,"Item":{"pk":{"S":"a"},"sk":{"S":"9"}}}`, n))

			d = p.Describe(n)
			p.Note("after 3 indexed and 1 unindexed puts: table ItemCount=%s TableSizeBytes=%s LocalSecondaryIndexes=%s",
				Pretty(d["ItemCount"]), Pretty(d["TableSizeBytes"]), Pretty(d["LocalSecondaryIndexes"]))
		},
	})

	register(Case{
		Name:  "R3NoTableName",
		Issue: "#508 a request without TableName",
		Run: func(p *Probe) {
			for _, c := range []struct{ op, body string }{
				{"PutItem", `{"Item":{"pk":{"S":"a"}}}`},
				{"GetItem", `{"Key":{"pk":{"S":"a"}}}`},
				{"DeleteItem", `{"Key":{"pk":{"S":"a"}}}`},
				{"UpdateItem", `{"Key":{"pk":{"S":"a"}}}`},
				{"Query", `{"KeyConditionExpression":"pk = :a","ExpressionAttributeValues":{":a":{"S":"a"}}}`},
				{"Scan", `{}`},
				{"DescribeTable", `{}`},
				{"DeleteTable", `{}`},
				{"UpdateTable", `{"BillingMode":"PAY_PER_REQUEST"}`},
				{"CreateTable", fmt.Sprintf(`{"AttributeDefinitions":%s,"KeySchema":%s,"BillingMode":"PAY_PER_REQUEST"}`, tblAttrs("pk"), tblKeys("pk:HASH"))},
			} {
				r := p.Call(c.op, c.body)
				p.Note("%s without TableName -> %s", c.op, r.Short())
			}
		},
	})
}

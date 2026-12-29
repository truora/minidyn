package main

import (
	"fmt"
	"strings"
	"time"
)

// Fourth round (#464): what a transactional write bills to each secondary index.
func init() {
	register(Case{Name: "R4TransactIndexBilling", Issue: "#464 index units of a TransactWriteItems", Run: r4TransactIndexBilling})
}

func r4TransactIndexBilling(p *Probe) {
	name := p.TableName("t")
	index := `{"IndexName":%q,"KeySchema":[{"AttributeName":%q,"KeyType":"HASH"}%s],"Projection":{"ProjectionType":"ALL"}}`

	p.CreateTable(name, fmt.Sprintf(`{"TableName":%q,"BillingMode":"PAY_PER_REQUEST","AttributeDefinitions":[`+
		`{"AttributeName":"pk","AttributeType":"S"},{"AttributeName":"sk","AttributeType":"S"},`+
		`{"AttributeName":"g","AttributeType":"S"},{"AttributeName":"l","AttributeType":"S"}],`+
		`"KeySchema":[{"AttributeName":"pk","KeyType":"HASH"},{"AttributeName":"sk","KeyType":"RANGE"}],`+
		`"GlobalSecondaryIndexes":[`+index+`],"LocalSecondaryIndexes":[`+index+`]}`,
		name, "by-g", "g", "", "by-l", "pk", `,{"AttributeName":"l","KeyType":"RANGE"}`))

	// 2.5 KB bills 3 write units, so a doubled index (6) differs from two index writes of other sizes.
	data := strings.Repeat("x", 2500)
	key := `{"pk":{"S":"a"},"sk":{"S":"1"}}`
	item := func(attrs string) string {
		return `{"pk":{"S":"a"},"sk":{"S":"1"},` + attrs + `"data":{"S":"` + data + `"}}`
	}
	put := func(attrs string) string {
		return fmt.Sprintf(`"Put":{"TableName":%q,"Item":%s}`, name, item(attrs))
	}
	update := func(expr, vals string) string {
		return withVals(fmt.Sprintf(`"Update":{"TableName":%q,"Key":%s,"UpdateExpression":%q`, name, key, expr), vals)
	}

	const g, l = `"g":{"S":"g1"},`, `"l":{"S":"l1"},`

	for _, attr := range []struct{ index, name, attrs string }{{"GSI", "g", g}, {"LSI", "l", l}, {"both", "g", g + l}} {
		for _, c := range []struct{ label, before, write string }{
			{"Put that enters", "", put(attr.attrs)},
			{"Put that keeps the entry", attr.attrs, put(attr.attrs)},
			{"Put that leaves", attr.attrs, put("")},
			{"Delete", attr.attrs, fmt.Sprintf(`"Delete":{"TableName":%q,"Key":%s}`, name, key)},
			{"Update that moves the key", attr.attrs, update("SET "+attr.name+" = :v", `{":v":{"S":"moved"}}`)},
		} {
			p.MustCall("DeleteItem", fmt.Sprintf(`{"TableName":%q,"Key":%s}`, name, key))

			if c.before != "" {
				p.MustCall("PutItem", fmt.Sprintf(`{"TableName":%q,"Item":%s}`, name, item(c.before)))
				time.Sleep(time.Second)
			}

			r := p.Call("TransactWriteItems", `{"ReturnConsumedCapacity":"INDEXES","TransactItems":[{`+c.write+`}]}`)
			itemNote(p, attr.index+": "+c.label, r)
		}
	}
}

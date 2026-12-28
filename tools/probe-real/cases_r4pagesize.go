package main

import (
	"fmt"
	"strings"
	"time"
)

// Fourth round (#466): the exact size a page is cut at, and how index reads are weighed.
func init() {
	register(
		Case{Name: "R4PageSizeBigItems", Issue: "#466 the threshold of the 1 MB page cut, 3 items", Run: func(p *Probe) {
			r4Threshold(p, "2 items of 350000 and one more", 2, 350000)
		}},
		Case{Name: "R4PageSizeSmallItems", Issue: "#466 the threshold of the 1 MB page cut, 99 items", Run: func(p *Probe) {
			r4Threshold(p, "98 items of 10000 and one more", 98, 10000)
		}},
		Case{Name: "R4PageSizeIndex", Issue: "#466 what an index read weighs for the 1 MB page cut", Run: r4PageSizeIndex},
	)
}

// r4Item is an item of partition a that weighs size bytes, names and values.
func r4Item(sk string, size int) Raw {
	return Obj("pk", S("a"), "sk", S(sk), "pad", S(strings.Repeat("x", size-len("pk"+"a"+"sk"+"pad")-len(sk))))
}

// r4Counts summarizes a walk: the ScannedCount of each page, and whether the last one had a key.
func r4Counts(p *Probe, q pgQ) string {
	var pages []string

	for range 30 {
		r := pgCall(p, q)
		if !r.OK() {
			return strings.Join(append(pages, r.Short()), " | ")
		}

		n, _ := r.JSON["ScannedCount"].(float64)
		pages = append(pages, fmt.Sprint(int(n)))

		lek, ok := r.JSON["LastEvaluatedKey"]
		if !ok {
			return strings.Join(pages, " | ")
		}

		q.Start = jsonValue(lek)
	}

	return strings.Join(append(pages, "(stopped)"), " | ")
}

// r4Threshold finds the smallest total of the first items of a partition that ends the page
// after them. fixed items are written once; the item "m" that follows them is rewritten to move
// the total, and "z" is the item left out when the page is cut.
func r4Threshold(p *Probe, label string, count, size int) {
	t := pgCreate(p, "t", []string{"pk", "sk"}, nil, nil)

	for i := range count {
		pgPut(p, t, r4Item(fmt.Sprintf("a%03d", i), size))
	}

	pgPut(p, t, r4Item("z", 1000))

	query := pgQ{Table: t, Cond: "pk = :p", Vals: pgS(":p", "a"), Cons: true}
	scan := pgQ{Table: t, Cons: true, Scan: true}

	setTotal := func(total int) { pgPut(p, t, r4Item("m", total-count*size)) }
	cut := func(q pgQ) bool {
		n, _ := pgCall(p, q).JSON["ScannedCount"].(float64)

		return int(n) == count+1
	}

	low, high := 990000, 1060000

	setTotal(low)
	lowCut := cut(query)

	setTotal(high)

	if lowCut || !cut(query) {
		p.Note("%s: the threshold is not between %d and %d", label, low, high)

		return
	}

	for high-low > 1 {
		mid := (low + high) / 2
		setTotal(mid)

		if cut(query) {
			high = mid
		} else {
			low = mid
		}
	}

	p.Note("%s: Query cuts at a total of %d bytes (1 MiB%+d), not at %d", label, high, high-1048576, low)

	for _, total := range []int{low, high} {
		setTotal(total)

		for _, q := range []struct {
			op string
			q  pgQ
		}{{"Query", query}, {"Scan", scan}} {
			for range 3 {
				p.Note("%s: %s at %d bytes: pages %s", label, q.op, total, r4Counts(p, q.q))
			}
		}
	}
}

func r4PageSizeIndex(p *Probe) {
	t := pgCreate(p, "i", []string{"pk", "sk", "g", "l"}, []Raw{
		r4Index("g-ko", "g", "sk", Obj("ProjectionType", "KEYS_ONLY")),
		r4Index("g-inc", "g", "sk", Obj("ProjectionType", "INCLUDE", "NonKeyAttributes", Arr("mid"))),
	}, []Raw{r4Index("l-ko", "pk", "l", Obj("ProjectionType", "KEYS_ONLY"))})

	mid, pad := S(strings.Repeat("m", 50000)), S(strings.Repeat("x", 100000))

	for i := range 30 {
		k := fmt.Sprintf("%03d", i)
		pgPut(p, t, Obj("pk", S("a"), "sk", S(k), "g", S("g"), "l", S(k), "mid", mid, "pad", pad))
	}

	small := S(strings.Repeat("x", 4100))

	for i := range 300 {
		k := fmt.Sprintf("%03d", i)
		pgPut(p, t, Obj("pk", S("r"), "sk", S(k), "l", S(k), "pad", small))
	}

	time.Sleep(15 * time.Second)
	p.Note("indexes, pk a: 30 items of about 150 KB, with mid (50000 bytes) in g-inc. Whole items: 7 a page. " +
		"Entries: 30 a page of g-ko and l-ko, 21 of g-inc")
	p.Note("indexes, pk r: 300 items of about 4.1 KB. Whole items: about 254 a page. Each rounded up to 4 KB: about 128")

	a, r, g := pgS(":p", "a"), pgS(":p", "r"), pgS(":p", "g")

	for _, c := range []struct {
		label string
		q     pgQ
	}{
		{"table Query a", pgQ{Cond: "pk = :p", Vals: a}},
		{"table Query r", pgQ{Cond: "pk = :p", Vals: r}},
		{"g-ko Query", pgQ{Index: "g-ko", Cond: "g = :p", Vals: g}},
		{"g-ko Scan", pgQ{Index: "g-ko", Scan: true}},
		{"g-inc Query", pgQ{Index: "g-inc", Cond: "g = :p", Vals: g}},
		{"g-inc Scan", pgQ{Index: "g-inc", Scan: true}},
		{"l-ko Query a", pgQ{Index: "l-ko", Cond: "pk = :p", Vals: a}},
		{"l-ko Scan", pgQ{Index: "l-ko", Scan: true}},
		{"l-ko Query a ALL_ATTRIBUTES (fetches)", pgQ{Index: "l-ko", Cond: "pk = :p", Vals: a, Select: "ALL_ATTRIBUTES"}},
		{"l-ko Query a Projection mid (fetches)", pgQ{Index: "l-ko", Cond: "pk = :p", Vals: a, Proj: "mid"}},
		{"l-ko Query r", pgQ{Index: "l-ko", Cond: "pk = :p", Vals: r}},
		{"l-ko Query r ALL_ATTRIBUTES (fetches)", pgQ{Index: "l-ko", Cond: "pk = :p", Vals: r, Select: "ALL_ATTRIBUTES"}},
	} {
		c.q.Table = t

		for range 3 {
			p.Note("%s: pages %s", c.label, r4Counts(p, c.q))
		}
	}
}

func r4Index(name, hash, rng string, projection Raw) Raw {
	return Obj("IndexName", name,
		"KeySchema", Arr(Obj("AttributeName", hash, "KeyType", "HASH"), Obj("AttributeName", rng, "KeyType", "RANGE")),
		"Projection", projection)
}

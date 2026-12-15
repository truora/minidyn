# Benchmarks

Per-operation cost of minidyn as tables grow, through the in-process `aws-v2`
client. Each benchmark runs on tables of 100, 1,000 and 10,000 items with 10
items per partition and per GSI group, so point operations and one-partition
queries should cost about the same at every size.

```bash
go test ./benchmarks -run '^$' -bench . -benchmem                 # everything
go test ./benchmarks -run '^$' -bench 'Ops/Query' -benchmem       # a subset
go test ./benchmarks -run '^$' -bench 'SingleUse' -benchmem       # cold / uncached expressions
MINIDYN_BENCH_SCALING=1 go test ./benchmarks -run TestScaling -v  # scaling check
go test ./interpreter -run '^$' -bench '^BenchmarkColdParse$' -benchmem  # parsing alone
```

`BenchmarkOps` reuses the same expression text across iterations (measuring steady-state cost
with warm expression caches). `BenchmarkSingleUse` generates a distinct expression on every call
(at 100 items) so every operation pays the full cold / uncached parse and validation cost. Each
call builds its own placeholder names and expression text, which adds about 3 to 9 allocations
per operation: they cancel out in a before-and-after comparison of a change, but not when you set
`BenchmarkSingleUse` beside `BenchmarkOps`.

`BenchmarkColdParse`, in `interpreter`, parses a new condition, update and projection, and scans
a new expression for its placeholders, on every iteration. Its expressions are built before the
loop and the caches cleared, so it reports the parser's allocations alone.

## Comparing a change

Use [benchstat](https://pkg.go.dev/golang.org/x/perf/cmd/benchstat) on 10 runs
before and after:

```bash
go test ./benchmarks -run '^$' -bench . -benchmem -count 10 > /tmp/old.txt
# ...apply the change...
go test ./benchmarks -run '^$' -bench . -benchmem -count 10 > /tmp/new.txt
go run golang.org/x/perf/cmd/benchstat@latest /tmp/old.txt /tmp/new.txt
```

Profile one case with
`go test ./benchmarks -run '^$' -bench 'Ops/QueryPartition/items=10000' -cpuprofile cpu.out`
and `go tool pprof -top -cum benchmarks.test cpu.out`.

## The server front end

`BenchmarkServerOps` (`server_bench_test.go`) runs the same operations on
`server.Client`, the engine behind the HTTP server, called directly: no HTTP
and no JSON. Its sub-benchmarks have the names of their `BenchmarkOps`
counterparts (`PutItemOverwrite`, `GetItem`, `UpdateItemCounter`,
`PutItemNewThenDelete`, `QueryPartition`, `QueryGSI`, `ScanFilterFullTable`,
`BatchGetItem25`, `TransactWritePutUpdate`), so the two outputs pair up once
the `BenchmarkOps` and `BenchmarkServerOps` prefix is made the same before
benchstat reads them; `BatchWriteItem25` and `TransactGet` exist only here.
They are the baseline for unifying the two front ends (#456): the allocs/op
and B/op of a refactoring must not rise on either.

```bash
go test ./benchmarks -run '^$' -bench ServerOps -benchmem -count 10
```

`TestServerOpsRun` keeps them working in the normal test suite.

## Scaling check

`TestScaling` measures every operation on 1,000 and 10,000 items and fails if
an operation that should not depend on the table size gets more than 3x slower
(full-table operations are compared per item). It is opt-in because it measures
wall time. Operations with a known issue below are expected to stay slow: the
check skips them while they are, and **fails once they grow less than 1.5x**, so the
issue gets closed and the expectation tightened (remove the `knownIssue` in
`scaling_test.go` and the section here). `TestScalingExpectationsDocumented`
runs in the normal test suite and keeps this file and the expectations in sync.

Benchmark times are measured on an Apple M-series laptop (`-benchtime 300ms`)
and are per operation. `TestAllocationsDoNotGrow` (normal test suite) also
fails when a point operation or one-partition query starts allocating more on
a larger table; allocation counts are deterministic, so it is safe to run in
CI.

## Known performance issues

None open.

## Fixed

### P1 — `Query` scanned the whole table (#158)

`Query` walked every key of the table or index and evaluated the
`KeyConditionExpression` on each one, re-parsing the expression for every
item. Now the partition key equality is taken from the (cached) parsed key
condition and the search binary-searches to that partition; GSI queries
binary-search a sorted copy of the index entries that is rebuilt only after a
write. Condition expressions are parsed once per distinct text, which also
makes `Scan` and filters ~45% cheaper per item.

| Benchmark at 10,000 items | Before | After |
|---------------------------|--------|-------|
| `QueryPartition` | 26 ms, 580k allocs | 23 µs, 396 allocs |
| `QueryRangeLimit` | 18 ms | 16 µs |
| `QueryWithFilter` | 33 ms | 46 µs |
| `QueryGSI` | 28 ms | 26 µs |
| `ScanFilterFullTable` | 35 ms | 21 ms |

### P2 — Transactions copied every table they touched (#158)

| `TransactWritePutUpdate` (2 items) | 100 items | 1,000 | 10,000 |
|-----------|-----------|-------|--------|
| Before | 0.13 ms | 1.2 ms | 15.8 ms |
| After | 23 µs | 30 µs | 46 µs |

Each transaction took a snapshot of every table it touched, deep-copying every
item and index. It now watches the tables with a `core.Undo`: the first write
to each key records the item as it was and the index entries it held, and a
rewind puts only those keys back. The cost depends on the items the
transaction writes, not on the table size.

### P3 — Inserting a new key re-sorted all keys (#158)

| Benchmark | 100 items | 1,000 | 10,000 |
|-----------|-----------|-------|--------|
| `PutItemNewThenDelete` before | 7.4 µs | 10.5 µs | 37.5 µs |
| `PutItemNewThenDelete` after | 7.0 µs | 7.5 µs | 7.3 µs |
| `UpdateItemIndexKey` before (moves an item to another GSI key) | 9.6 µs | 10.5 µs | 12.1 µs |
| `UpdateItemIndexKey` after | 9.9 µs | 11.2 µs | 13.7 µs |
| `QueryGSIAfterWrite` before (a write moving an item to another GSI key, then a GSI query) | 37 µs | 49 µs | 1.96 ms |
| `QueryGSIAfterWrite` after | 48 µs | 47 µs | 53 µs |

Medians of three runs of `-bench 'Ops/...' -count=3`, before and after with the
same benchmarks. `UpdateItemIndexKey` was already flat; it stays for the
scaling check. The 100-item `QueryGSIAfterWrite` "after" run was noisy (41 to
54 µs).

Adding a key to the table appended it to `sortedKeys` and called
`sort.Strings` on the whole slice, so loading n items was O(n² log n). A write
that changed an index entry discarded the index's sorted copy of its entries
(`index.ordered`), and the next GSI query re-sorted every entry. The table now
inserts at the `sort.SearchStrings` position (`Table.setItem`; the index's
`sortedKeys` already did), and `index.setRef` moves the entry inside
`ordered` once it is built, so no write throws it away. The remaining cost is
the O(n) copy of a slice, small next to the rest of a write. The
`QueryGSIAfterWrite` benchmark used to overwrite an item with the same GSI key,
which does not touch the index; it now moves the item to another GSI key.

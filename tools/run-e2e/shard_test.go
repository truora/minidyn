package main

import (
	"bytes"
	"path/filepath"
	"reflect"
	"strings"
	"testing"
)

func TestParseOptions(t *testing.T) {
	tests := map[string]struct {
		argv    []string
		want    options
		wantErr bool
	}{
		"defaults": {
			argv: nil,
			want: options{pattern: "TestE2E_", timingsFile: defaultTimingsFile},
		},
		"pattern and go test flags": {
			argv: []string{"TestE2E_Item", "-count=1"},
			want: options{pattern: "TestE2E_Item", goTestArgs: []string{"-count=1"}, timingsFile: defaultTimingsFile},
		},
		"own flags first, spaced and joined": {
			argv: []string{"-timings", "5", "-shards=4", "TestE2E_X", "-count=1"},
			want: options{
				pattern: "TestE2E_X", goTestArgs: []string{"-count=1"}, timings: 5, shards: 4,
				timingsFile: defaultTimingsFile,
			},
		},
		"shard": {
			argv: []string{"-shard", "2/5", "-count=1"},
			want: options{
				pattern: "TestE2E_", goTestArgs: []string{"-count=1"}, shardIndex: 2, shardTotal: 5,
				timingsFile: defaultTimingsFile,
			},
		},
		"write timings with file": {
			argv: []string{"--write-timings", "-timings-file", "t.json"},
			want: options{pattern: "TestE2E_", writeTimings: true, timingsFile: "t.json"},
		},
		"value of a go test flag is not a pattern": {
			argv: []string{"-run", "x", "TestE2E_Y"},
			want: options{pattern: "TestE2E_", goTestArgs: []string{"-run", "x", "TestE2E_Y"}, timingsFile: defaultTimingsFile},
		},
		"both shard flags":   {argv: []string{"-shards", "2", "-shard", "1/2"}, wantErr: true},
		"shard out of range": {argv: []string{"-shard", "3/2"}, wantErr: true},
		"shard malformed":    {argv: []string{"-shard", "2"}, wantErr: true},
		"shards zero":        {argv: []string{"-shards", "0"}, wantErr: true},
		"timings missing":    {argv: []string{"-timings"}, wantErr: true},
		"timings negative":   {argv: []string{"-timings=-1"}, wantErr: true},
	}

	for name, tt := range tests {
		t.Run(name, func(t *testing.T) {
			got, err := parseOptions(tt.argv)
			if (err != nil) != tt.wantErr {
				t.Fatalf("parseOptions(%v) error = %v, wantErr %v", tt.argv, err, tt.wantErr)
			}

			if !tt.wantErr && !reflect.DeepEqual(got, tt.want) {
				t.Fatalf("parseOptions(%v) = %+v, want %+v", tt.argv, got, tt.want)
			}
		})
	}
}

func TestParseOptionsShardsAuto(t *testing.T) {
	got, err := parseOptions([]string{"-shards", "auto"})
	if err != nil || got.shards < 1 || got.shards > 4 {
		t.Fatalf("auto: shards = %d, err = %v, want 1..4", got.shards, err)
	}
}

func TestAutoShards(t *testing.T) {
	for cpus, want := range map[int]int{1: 1, 2: 1, 4: 2, 8: 4, 16: 4, 64: 4} {
		if got := autoShards(cpus); got != want {
			t.Errorf("autoShards(%d) = %d, want %d", cpus, got, want)
		}
	}
}

func TestWithCount1(t *testing.T) {
	tests := map[string]struct{ extra, want []string }{
		"none":     {nil, []string{"-count=1"}},
		"other":    {[]string{"-v"}, []string{"-count=1", "-v"}},
		"count=3":  {[]string{"-count=3"}, []string{"-count=3"}},
		"count 2":  {[]string{"-count", "2"}, []string{"-count", "2"}},
		"test.cnt": {[]string{"-test.count=1"}, []string{"-test.count=1"}},
	}

	for name, tt := range tests {
		t.Run(name, func(t *testing.T) {
			if got := withCount1(tt.extra); !reflect.DeepEqual(got, tt.want) {
				t.Fatalf("withCount1(%v) = %v, want %v", tt.extra, got, tt.want)
			}
		})
	}
}

func TestShardEnv(t *testing.T) {
	t.Setenv(traceOutEnv, "")

	if got := shardEnv(2); got != nil {
		t.Fatalf("shardEnv without a trace file = %v, want nil", got)
	}

	t.Setenv(traceOutEnv, "/tmp/trace.jsonl")

	if got, want := shardEnv(2), []string{traceOutEnv + "=/tmp/trace.jsonl.shard2"}; !reflect.DeepEqual(got, want) {
		t.Fatalf("shardEnv(2) = %v, want %v", got, want)
	}
}

func TestParseList(t *testing.T) {
	out := "TestE2E_B\nTestE2E_A\n\nok  \tgithub.com/truora/minidyn/e2e\t0.012s\n"
	if got, want := parseList(out), []string{"TestE2E_B", "TestE2E_A"}; !reflect.DeepEqual(got, want) {
		t.Fatalf("parseList = %v, want %v", got, want)
	}
}

func TestShardPattern(t *testing.T) {
	tests := map[string]struct {
		group   []string
		pattern string
		want    string
	}{
		"plain":      {[]string{"TestA", "TestB"}, "TestE2E_", "^(TestA|TestB)$"},
		"subtest":    {[]string{"TestA"}, "TestA/Put.*", "^(TestA)$/Put.*"},
		"quote meta": {[]string{"Test.A"}, "Test", `^(Test\.A)$`},
	}

	for name, tt := range tests {
		t.Run(name, func(t *testing.T) {
			if got := shardPattern(tt.group, tt.pattern); got != tt.want {
				t.Fatalf("shardPattern = %q, want %q", got, tt.want)
			}
		})
	}
}

func TestSplitTests(t *testing.T) {
	timings := map[string]float64{"TestA": 10, "TestB": 8, "TestC": 7, "TestD": 5, "TestE": 5, "TestGone": 99}
	tests := []string{"TestE", "TestZ", "TestA", "TestC", "TestY", "TestB", "TestD"}

	// Longest first onto the lightest group: A (10), B (8) and C (7) fill the three groups; D (5)
	// goes to C (7 -> 12) and E (5) to B (8 -> 13), the lightest at each step. The unknown tests Y
	// and Z go round-robin from group 0. TestGone is in the file but not in the list: ignored.
	want := [][]string{
		{"TestA", "TestY"},
		{"TestB", "TestE", "TestZ"},
		{"TestC", "TestD"},
	}

	got := splitTests(tests, timings, 3)
	if !reflect.DeepEqual(got, want) {
		t.Fatalf("splitTests = %v, want %v", got, want)
	}

	// The input order does not matter.
	reversed := []string{"TestD", "TestB", "TestY", "TestC", "TestA", "TestZ", "TestE"}
	if again := splitTests(reversed, timings, 3); !reflect.DeepEqual(again, want) {
		t.Fatalf("splitTests of a reordered list = %v, want %v", again, want)
	}
}

func TestSplitTestsWithoutTimings(t *testing.T) {
	got := splitTests([]string{"TestC", "TestA", "TestD", "TestB", "TestE"}, nil, 2)
	want := [][]string{{"TestA", "TestC", "TestE"}, {"TestB", "TestD"}}

	if !reflect.DeepEqual(got, want) {
		t.Fatalf("splitTests = %v, want %v", got, want)
	}
}

func TestSplitTestsCoversEveryTestOnce(t *testing.T) {
	var tests []string

	timings := map[string]float64{}

	for _, n := range strings.Split("a b c d e f g h i j k", " ") {
		tests = append(tests, "Test"+n)

		if n < "f" {
			timings["Test"+n] = float64(len(n)) + float64(n[0]%7)
		}
	}

	for n := 1; n <= 13; n++ {
		seen := map[string]int{}

		for _, g := range splitTests(tests, timings, n) {
			for _, name := range g {
				seen[name]++
			}
		}

		if len(seen) != len(tests) {
			t.Fatalf("n=%d: %d tests placed, want %d", n, len(seen), len(tests))
		}

		for name, c := range seen {
			if c != 1 {
				t.Fatalf("n=%d: %s placed %d times", n, name, c)
			}
		}
	}
}

func feed(t *testing.T, events string) *jsonlCollector {
	t.Helper()

	c := newJSONLCollector()
	if err := c.scan(strings.NewReader(events)); err != nil {
		t.Fatal(err)
	}

	return c
}

const shardAEvents = `{"Action":"run","Package":"p","Test":"TestA"}
{"Action":"output","Package":"p","Test":"TestA/x/minidyn","Output":"boom\n"}
{"Action":"fail","Package":"p","Test":"TestA/x/minidyn","Elapsed":0.5}
{"Action":"pass","Package":"p","Test":"TestA/x/dynamodb-local","Elapsed":1.5}
{"Action":"fail","Package":"p","Test":"TestA/x","Elapsed":2}
{"Action":"fail","Package":"p","Test":"TestA","Elapsed":2}
`

const shardBEvents = `{"Action":"pass","Package":"p","Test":"TestB/y","Elapsed":4}
{"Action":"skip","Package":"p","Test":"TestB/z","Elapsed":0}
{"Action":"pass","Package":"p","Test":"TestB","Elapsed":4.2}
{"Action":"output","Package":"p","Output":"pkg trouble\n"}
{"Action":"fail","Package":"p"}
`

func TestCollectorMerge(t *testing.T) {
	a, b := feed(t, shardAEvents), feed(t, shardBEvents)
	a.merge(b)

	if a.nPass != 3 || a.nFail != 3 || a.nSkip != 1 {
		t.Fatalf("counts pass/fail/skip = %d/%d/%d, want 3/3/1", a.nPass, a.nFail, a.nSkip)
	}

	if !a.pkgFailed || a.pkgOut["p"].String() != "pkg trouble\n" {
		t.Fatalf("package failure lost: failed=%v out=%q", a.pkgFailed, a.pkgOut["p"])
	}

	if len(a.failedTests) != 3 || a.failedTests[0].out != "boom\n" {
		t.Fatalf("failedTests = %+v, want 3 with the first holding its output", a.failedTests)
	}

	if a.elapsed["TestB"] != 4.2 || a.elapsed["TestA/x/minidyn"] != 0.5 || !a.parents["TestB"] {
		t.Fatalf("timings not merged: %v %v", a.elapsed, a.parents)
	}
}

func TestPrintTimings(t *testing.T) {
	c := feed(t, shardAEvents+shardBEvents)

	var buf bytes.Buffer

	printTimings(&buf, c, 2)

	out := buf.String()

	// Top-level: TestB (4.2) then TestA (2). Leaves: TestB/y (4) then TestA/x/dynamodb-local (1.5);
	// TestA/x and TestB are parents, not leaves.
	for _, want := range []string{"Slowest 2 top-level tests", "Slowest 2 leaf subtests"} {
		if !strings.Contains(out, want) {
			t.Fatalf("missing %q in:\n%s", want, out)
		}
	}

	top, leaves, _ := strings.Cut(out, "Slowest 2 leaf subtests")
	assertOrder(t, top, "TestB", "TestA")
	assertOrder(t, leaves, "TestB/y", "TestA/x/dynamodb-local")

	if strings.Contains(leaves, "TestA/x\n") || strings.Contains(leaves, "TestA/x/minidyn") {
		t.Fatalf("a parent or a slower-than-cut leaf was printed:\n%s", leaves)
	}
}

func assertOrder(t *testing.T, s, first, second string) {
	t.Helper()

	i, j := strings.Index(s, first), strings.Index(s, second)
	if i < 0 || j < 0 || i > j {
		t.Fatalf("want %q before %q in:\n%s", first, second, s)
	}
}

func TestTimingsFileRoundTrip(t *testing.T) {
	path := filepath.Join(t.TempDir(), "timings.json")

	missing, err := readTimings(path)
	if err != nil || len(missing) != 0 {
		t.Fatalf("readTimings of a missing file = %v, %v, want empty", missing, err)
	}

	if err = writeTimings(path, feed(t, shardAEvents+shardBEvents)); err != nil {
		t.Fatal(err)
	}

	// A later partial run updates its tests and keeps the others.
	partial := feed(t, `{"Action":"pass","Package":"p","Test":"TestB","Elapsed":9.04}`)
	if err = writeTimings(path, partial); err != nil {
		t.Fatal(err)
	}

	got, err := readTimings(path)
	if err != nil {
		t.Fatal(err)
	}

	if want := (map[string]float64{"TestA": 2, "TestB": 9}); !reflect.DeepEqual(got, want) {
		t.Fatalf("timings = %v, want %v", got, want)
	}
}

func TestListPattern(t *testing.T) {
	tests := map[string]string{
		"TestE2E_":                 "TestE2E_",
		"TestE2E_Item/PutWithGSI":  "TestE2E_Item",
		"TestE2E_Item/Put/Nested":  "TestE2E_Item",
		"^TestE2E_(Item|Query)$/x": "^TestE2E_(Item|Query)$",
	}
	for pattern, want := range tests {
		if got := listPattern(pattern); got != want {
			t.Errorf("listPattern(%q) = %q, want %q", pattern, got, want)
		}
	}
}

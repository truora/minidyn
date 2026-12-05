package main

import (
	"fmt"
	"os"
	"os/exec"
	"regexp"
	"runtime"
	"sort"
	"strconv"
	"strings"
)

const defaultTimingsFile = "e2e/timings.json"

type options struct {
	pattern      string
	goTestArgs   []string
	timings      int  // -timings N: how many slow tests to print; 0 prints none
	shards       int  // -shards N: processes to run at once; 0 means unsharded
	shardIndex   int  // -shard i/N: 1-based index
	shardTotal   int  // -shard i/N: N; 0 when the flag is absent
	writeTimings bool // -write-timings
	timingsFile  string
}

// parseOptions splits argv (without the program name) into run-e2e's own flags, the optional
// leading test pattern, and the rest, which goes to go test.
func parseOptions(argv []string) (options, error) {
	opts := options{pattern: "TestE2E_", timingsFile: defaultTimingsFile}

	var rest []string

	for i := 0; i < len(argv); i++ {
		arg := argv[i]
		name, value, hasValue := strings.Cut(strings.TrimLeft(arg, "-"), "=")

		if !strings.HasPrefix(arg, "-") || !isOwnFlag(name) {
			rest = append(rest, arg)

			continue
		}

		if name == "write-timings" {
			opts.writeTimings = true

			continue
		}

		if !hasValue {
			if i+1 >= len(argv) {
				return opts, fmt.Errorf("-%s needs a value", name)
			}

			i++
			value = argv[i]
		}

		if err := opts.set(name, value); err != nil {
			return opts, err
		}
	}

	if opts.shards > 0 && opts.shardTotal > 0 {
		return opts, fmt.Errorf("-shards and -shard cannot be combined")
	}

	if len(rest) > 0 && !strings.HasPrefix(rest[0], "-") {
		opts.pattern = rest[0]
		rest = rest[1:]
	}

	opts.goTestArgs = rest

	return opts, nil
}

func isOwnFlag(name string) bool {
	switch name {
	case "timings", "shards", "shard", "write-timings", "timings-file":
		return true
	}

	return false
}

func (o *options) set(name, value string) error {
	switch name {
	case "timings":
		n, err := strconv.Atoi(value)
		if err != nil || n < 0 {
			return fmt.Errorf("-timings %q: want a count of 0 or more", value)
		}

		o.timings = n
	case "shards":
		if value == "auto" {
			o.shards = autoShards(runtime.NumCPU())

			return nil
		}

		n, err := strconv.Atoi(value)
		if err != nil || n < 1 {
			return fmt.Errorf("-shards %q: want a number of 1 or more, or auto", value)
		}

		o.shards = n
	case "shard":
		i, n, err := parseShard(value)
		if err != nil {
			return err
		}

		o.shardIndex, o.shardTotal = i, n
	case "timings-file":
		o.timingsFile = value
	}

	return nil
}

// autoShards is min(4, cpus/2), at least 1: each shard runs a DynamoDB Local container too.
func autoShards(cpus int) int {
	return max(1, min(4, cpus/2))
}

func parseShard(s string) (index, total int, err error) {
	is, ns, ok := strings.Cut(s, "/")

	index, err1 := strconv.Atoi(is)
	total, err2 := strconv.Atoi(ns)

	if !ok || err1 != nil || err2 != nil || total < 1 || index < 1 || index > total {
		return 0, 0, fmt.Errorf("-shard %q: want i/N with 1 <= i <= N", s)
	}

	return index, total, nil
}

// withCount1 adds -count=1 unless the caller sets -count: shards must run, not replay cached
// results.
func withCount1(extra []string) []string {
	for _, arg := range extra {
		name, _, _ := strings.Cut(strings.TrimLeft(arg, "-"), "=")
		if name == "count" || name == "test.count" {
			return extra
		}
	}

	return append([]string{"-count=1"}, extra...)
}

// traceOutEnv is the e2e tests' trace file variable (see e2e/trace_test.go).
const traceOutEnv = "MINIDYN_E2E_TRACE_OUT"

// shardEnv returns the environment additions for shard i (1-based): each shard writes its own
// trace file, so concurrent shards do not interleave lines in one.
func shardEnv(i int) []string {
	out := os.Getenv(traceOutEnv)
	if out == "" {
		return nil
	}

	return []string{traceOutEnv + "=" + out + ".shard" + strconv.Itoa(i)}
}

// listTests returns the top-level tests that -run pattern selects, as go test -list names them.
func listTests(pattern string) ([]string, error) {
	cmd := exec.Command("go", "test", "./e2e/...", "-list", listPattern(pattern)) //nolint:gosec // variable args are required here
	cmd.Stderr = os.Stderr

	out, err := cmd.Output()
	if err != nil {
		return nil, fmt.Errorf("listing tests: %w", err)
	}

	return parseList(string(out)), nil
}

// listPattern is the top-level part of a -run pattern (TestX/sub gives TestX): unlike -run,
// -list matches its whole pattern against top-level names. Like shardPattern, it splits at
// the first "/", so only the plain Top/sub form is supported, not a "/" inside brackets.
func listPattern(pattern string) string {
	top, _, _ := strings.Cut(pattern, "/")

	return top
}

// parseList keeps the test names of go test -list output, dropping the "ok pkg 0.1s" line.
func parseList(out string) []string {
	var tests []string

	for line := range strings.SplitSeq(out, "\n") {
		line = strings.TrimSpace(line)
		if line == "" || strings.ContainsAny(line, " \t") {
			continue
		}

		tests = append(tests, line)
	}

	return tests
}

// splitTests divides tests into n groups. Tests with a recorded time go longest first onto the
// group with the least time so far; the others, in alphabetical order, go round-robin. The
// result depends only on the inputs, and every group is sorted by name.
func splitTests(tests []string, timings map[string]float64, n int) [][]string {
	groups := make([][]string, n)
	load := make([]float64, n)

	var known, unknown []string

	for _, t := range tests {
		if _, ok := timings[t]; ok {
			known = append(known, t)
		} else {
			unknown = append(unknown, t)
		}
	}

	sort.Slice(known, func(i, j int) bool {
		a, b := timings[known[i]], timings[known[j]]
		if a != b {
			return a > b
		}

		return known[i] < known[j]
	})

	for _, t := range known {
		lightest := 0

		for i := 1; i < n; i++ {
			if load[i] < load[lightest] {
				lightest = i
			}
		}

		groups[lightest] = append(groups[lightest], t)
		load[lightest] += timings[t]
	}

	sort.Strings(unknown)

	for i, t := range unknown {
		groups[i%n] = append(groups[i%n], t)
	}

	for _, g := range groups {
		sort.Strings(g)
	}

	return groups
}

// shardPattern is the -run pattern for one group: its tests by exact name, followed by the
// subtest part of the caller's pattern, if it has one (TestX/sub).
func shardPattern(group []string, pattern string) string {
	names := make([]string, len(group))
	for i, t := range group {
		names[i] = regexp.QuoteMeta(t)
	}

	p := "^(" + strings.Join(names, "|") + ")$"
	if _, sub, ok := strings.Cut(pattern, "/"); ok {
		p += "/" + sub
	}

	return p
}

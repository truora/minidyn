// Command run-e2e runs e2e parity tests via go test -json and prints only failures, or OK
// with a test-case count (pass/fail/skip events from test2json).
//
// Flags, written before or after the optional test pattern; any other flag goes to go test.
// A flag's value is the next argument (-shards 4) or follows "=" (-shards=4):
//
//	-timings N         after the summary, print the N slowest tests and leaf subtests
//	-shards N|auto     run N go test processes at once, each with its own DynamoDB Local
//	-shard i/N         run only shard i of N (CI runs one shard per job)
//	-write-timings     after a passing run, record each top-level test's time in the timings file
//	-timings-file path timings file (default e2e/timings.json)
package main

import (
	"bufio"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"os"
	"os/exec"
	"strings"
	"sync"
)

// testEvent matches go test -json output lines.
// See: go doc test2json
type testEvent struct {
	Action  string `json:"Action"`
	Package string `json:"Package"`
	Test    string `json:"Test"`
	Output  string `json:"Output"`
	// Elapsed is in seconds, set on pass, fail and skip events.
	Elapsed float64 `json:"Elapsed"`
}

func main() {
	opts, err := parseOptions(os.Args[1:])
	if err != nil {
		fmt.Fprintf(os.Stderr, "run-e2e: %v\n", err)
		os.Exit(2)
	}

	res, err := run(opts)
	if err != nil {
		fmt.Fprintf(os.Stderr, "run-e2e: %v\n", err)
		os.Exit(1)
	}

	col := res.col
	code := report(col, res.waitErr)

	if opts.timings > 0 {
		printTimings(os.Stdout, col, opts.timings)
	}

	if opts.writeTimings && code == 0 {
		if err := writeTimings(opts.timingsFile, col); err != nil {
			fmt.Fprintf(os.Stderr, "run-e2e: %v\n", err)

			code = 1
		}
	}

	os.Exit(code)
}

// runResult is what a go test process, or all the shards together, produced: the collected
// events and the first error go test exited with.
type runResult struct {
	col     *jsonlCollector
	waitErr error
}

// run starts go test (one process, or one per shard) and returns the merged result.
func run(opts options) (runResult, error) {
	if opts.shards == 0 && opts.shardTotal == 0 {
		return runProcess(opts.pattern, opts.goTestArgs, nil)
	}

	tests, err := listTests(opts.pattern)
	if err != nil {
		return runResult{}, err
	}

	if len(tests) == 0 {
		return runResult{}, fmt.Errorf("no tests match %q", opts.pattern)
	}

	timings, err := readTimings(opts.timingsFile)
	if err != nil {
		return runResult{}, err
	}

	n := opts.shards
	if opts.shardTotal > 0 {
		n = opts.shardTotal
	}

	// More shards than tests would only start containers that have nothing to run.
	if opts.shards > len(tests) {
		n = len(tests)
	}

	groups := splitTests(tests, timings, n)

	if opts.shardTotal > 0 {
		group := groups[opts.shardIndex-1]
		if len(group) == 0 {
			fmt.Printf("shard %d/%d has no tests\n", opts.shardIndex, n)

			return runResult{col: newJSONLCollector()}, nil
		}

		return runProcess(shardPattern(group, opts.pattern), withCount1(opts.goTestArgs), shardEnv(opts.shardIndex))
	}

	return runShards(groups, opts)
}

// runShards runs one go test process per group at the same time and merges their collectors.
func runShards(groups [][]string, opts options) (runResult, error) {
	results := make([]runResult, len(groups))
	errs := make([]error, len(groups))

	var wg sync.WaitGroup

	for i, group := range groups {
		wg.Add(1)

		go func() {
			defer wg.Done()

			results[i], errs[i] = runProcess(shardPattern(group, opts.pattern), withCount1(opts.goTestArgs), shardEnv(i+1))
		}()
	}

	wg.Wait()

	merged := newJSONLCollector()

	var firstWait error

	for i, r := range results {
		if errs[i] != nil {
			return runResult{}, errs[i]
		}

		merged.merge(r.col)

		if firstWait == nil {
			firstWait = r.waitErr
		}
	}

	return runResult{merged, firstWait}, nil
}

// runProcess runs one go test and collects its events. extraEnv is added to the environment.
func runProcess(pattern string, extra, extraEnv []string) (runResult, error) {
	cmd, stdout, err := startGoTest(pattern, extra, extraEnv)
	if err != nil {
		return runResult{}, err
	}

	col := newJSONLCollector()
	if err := col.scan(stdout); err != nil {
		_ = cmd.Process.Kill()
		_ = cmd.Wait()

		return runResult{}, fmt.Errorf("reading test output: %w", err)
	}

	return runResult{col, cmd.Wait()}, nil
}

// defaultTimeout bounds a run. The full parity suite takes longer than go test's default of
// 10m, so without it a passing run is killed and reported as a failure.
const defaultTimeout = "45m"

// withDefaultTimeout prepends -timeout defaultTimeout to extra unless it already sets one.
func withDefaultTimeout(extra []string) []string {
	for _, arg := range extra {
		name, _, _ := strings.Cut(strings.TrimLeft(arg, "-"), "=")
		if name == "timeout" || name == "test.timeout" {
			return extra
		}
	}

	return append([]string{"-timeout", defaultTimeout}, extra...)
}

// requireDockerEnv is read by the e2e tests: set to 1, a missing Docker fails them instead of
// skipping them, so a parity run that compared nothing is reported as a failure.
const requireDockerEnv = "MINIDYN_E2E_REQUIRE_DOCKER"

// goTestEnv is environ with requireDockerEnv=1 added, unless the caller already set it (0 opts
// out, e.g. to check that the suite compiles and runs on a machine without Docker).
func goTestEnv(environ []string) []string {
	for _, kv := range environ {
		if strings.HasPrefix(kv, requireDockerEnv+"=") {
			return environ
		}
	}

	return append(environ, requireDockerEnv+"=1")
}

func startGoTest(pattern string, extra, extraEnv []string) (*exec.Cmd, io.ReadCloser, error) {
	args := append([]string{"test", "./e2e/...", "-json", "-run", pattern}, withDefaultTimeout(extra)...)
	cmd := exec.Command("go", args...) //nolint:gosec // variable args are required here

	cmd.Env = append(goTestEnv(os.Environ()), extraEnv...)
	cmd.Stderr = os.Stderr

	stdout, err := cmd.StdoutPipe()
	if err != nil {
		return nil, nil, err
	}

	if err := cmd.Start(); err != nil {
		return nil, nil, err
	}

	return cmd, stdout, nil
}

func eventKey(pkg, test string) string {
	return pkg + "\x00" + test
}

type failureRecord struct {
	key, name string
	out       string
}

type jsonlCollector struct {
	testOut     map[string]*strings.Builder
	pkgOut      map[string]*strings.Builder
	failedTests []failureRecord
	pkgFailed   bool
	nPass       int
	nFail       int
	nSkip       int
	elapsed     map[string]float64 // seconds per test, by full name
	parents     map[string]bool    // names that have subtests
}

func newJSONLCollector() *jsonlCollector {
	return &jsonlCollector{
		testOut: make(map[string]*strings.Builder),
		pkgOut:  make(map[string]*strings.Builder),
		elapsed: make(map[string]float64),
		parents: make(map[string]bool),
	}
}

func (c *jsonlCollector) scan(r io.Reader) error {
	sc := bufio.NewScanner(r)
	for sc.Scan() {
		var ev testEvent
		if err := json.Unmarshal(sc.Bytes(), &ev); err != nil {
			continue
		}

		c.handle(ev)
	}

	return sc.Err()
}

func (c *jsonlCollector) handle(ev testEvent) {
	if ev.Test != "" && (ev.Action == "pass" || ev.Action == "fail" || ev.Action == "skip") {
		c.recordElapsed(ev)
	}

	switch ev.Action {
	case "output":
		c.recordOutput(ev)
	case "fail":
		c.recordFail(ev)
	case "pass":
		if ev.Test != "" {
			c.nPass++
			delete(c.testOut, eventKey(ev.Package, ev.Test))
		}
	case "skip":
		if ev.Test != "" {
			c.nSkip++
			delete(c.testOut, eventKey(ev.Package, ev.Test))
		}
	}
}

func (c *jsonlCollector) recordOutput(ev testEvent) {
	if ev.Test != "" {
		k := eventKey(ev.Package, ev.Test)
		if c.testOut[k] == nil {
			c.testOut[k] = &strings.Builder{}
		}
		_, _ = c.testOut[k].WriteString(ev.Output)

		return
	}

	if ev.Package == "" {
		return
	}

	if c.pkgOut[ev.Package] == nil {
		c.pkgOut[ev.Package] = &strings.Builder{}
	}
	_, _ = c.pkgOut[ev.Package].WriteString(ev.Output)
}

func (c *jsonlCollector) recordFail(ev testEvent) {
	if ev.Test != "" {
		c.nFail++
		k := eventKey(ev.Package, ev.Test)

		out := ""
		if b := c.testOut[k]; b != nil {
			out = b.String()
		}
		name := ev.Package + " " + ev.Test
		c.failedTests = append(c.failedTests, failureRecord{k, name, out})

		return
	}

	c.pkgFailed = true
}

func report(c *jsonlCollector, waitErr error) int {
	totalCases := c.nPass + c.nFail + c.nSkip

	if len(c.failedTests) == 0 && !c.pkgFailed {
		if waitErr != nil {
			fmt.Fprintln(os.Stderr, "FAIL")

			return exitCode(waitErr)
		}

		printOKSummary(totalCases, c.nPass, c.nSkip)

		return 0
	}

	nFailedUnique := printFailureDetails(c)
	printFailureSummary(c, totalCases, nFailedUnique)

	if waitErr != nil {
		return exitCode(waitErr)
	}

	if len(c.failedTests) > 0 || c.pkgFailed {
		return 1
	}

	return 0
}

func printOKSummary(totalCases, nPass, nSkip int) {
	fmt.Printf("OK (%d test cases: %d passed", totalCases, nPass)

	if nSkip > 0 {
		fmt.Printf(", %d skipped", nSkip)
	}

	fmt.Println(")")
}

func printFailureDetails(c *jsonlCollector) (nFailedUnique int) {
	seen := make(map[string]bool)
	for _, f := range c.failedTests {
		if seen[f.key] {
			continue
		}
		seen[f.key] = true
		nFailedUnique++

		fmt.Printf("--- FAIL: %s\n%s", f.name, f.out)

		if f.out != "" && !strings.HasSuffix(f.out, "\n") {
			fmt.Println()
		}
	}

	if c.pkgFailed {
		for pkg, b := range c.pkgOut {
			if b.Len() == 0 {
				continue
			}

			s := b.String()

			fmt.Printf("--- FAIL: %s (package)\n%s", pkg, s)

			if !strings.HasSuffix(s, "\n") {
				fmt.Println()
			}
		}
	}

	return nFailedUnique
}

func printFailureSummary(c *jsonlCollector, totalCases, nFailedUnique int) {
	if len(c.failedTests) > 0 {
		fmt.Printf("\n%d failed (%d test cases total: %d passed", nFailedUnique, totalCases, c.nPass)

		if c.nSkip > 0 {
			fmt.Printf(", %d skipped", c.nSkip)
		}

		fmt.Println(")")

		return
	}

	if c.pkgFailed && totalCases > 0 {
		fmt.Printf("\n0 failed (%d test cases total: %d passed", totalCases, c.nPass)

		if c.nSkip > 0 {
			fmt.Printf(", %d skipped", c.nSkip)
		}

		fmt.Println(")")
	}
}

func exitCode(err error) int {
	if err == nil {
		return 0
	}

	if ee, ok := errors.AsType[*exec.ExitError](err); ok {
		return ee.ExitCode()
	}

	return 1
}

//go:build !tinygo

// Allocation counts measure the gc toolchain's runtime; TinyGo's allocator differs.

package client_test

import (
	"flag"
	"fmt"
	"os"
	"path/filepath"
	"regexp"
	"runtime"
	"sort"
	"strconv"
	"strings"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// The exact allocation count of every operation is kept in testdata/allocs.golden, one line per
// "<GOARCH>-<Go minor version> <operation> <count>": a count differs between 386 and amd64 and
// between Go versions, so it is only compared where the file has the lines for the toolchain that
// runs the test. A toolchain with no lines is skipped with a log, and so is a race build, whose
// instrumentation allocates. With CI set a toolchain with no lines fails instead, so that CI
// cannot pass without checking anything. Once a toolchain has lines, an operation without one
// fails.
//
// A change that lowers a count runs `go test ./aws-v2/client -run TestAllocationCounts -update`
// and shows the drop in the diff of the golden file; a change that raises one has to justify the
// diff. The same goes for a new Go version or architecture: run -update there and add its lines.
var updateGolden = flag.Bool("update", false, "rewrite the lines of this toolchain in testdata/allocs.golden")

const goldenFile = "testdata/allocs.golden"

const goldenHeader = "# Allocations per operation, by toolchain. Regenerate the lines of yours with\n" +
	"# go test ./aws-v2/client -run TestAllocationCounts -update\n" +
	"# For another architecture: GOARCH=amd64 go test ./aws-v2/client -run TestAllocationCounts -update\n"

var unsafeKeyChars = regexp.MustCompile(`[^A-Za-z0-9._-]+`)

// goldenKey names the toolchain: "arm64-go1.27".
func goldenKey() string { return goldenKeyOf(runtime.GOARCH, runtime.Version()) }

// goldenKeyOf is goldenKey for an architecture and a runtime.Version(). A development toolchain
// reports "devel go1.28-4b8c1a2 Thu Dec 10 ...", and the key must be one word.
func goldenKeyOf(arch, version string) string {
	version = strings.TrimPrefix(version, "devel ")
	if fields := strings.Fields(version); len(fields) > 0 {
		version = fields[0]
	}

	if parts := strings.SplitN(version, ".", 3); len(parts) >= 2 {
		version = parts[0] + "." + parts[1]
	}

	return unsafeKeyChars.ReplaceAllString(arch+"-"+version, "_")
}

// readGolden returns the counts of a golden file by "<key> <operation>". A file that is not
// there is an empty one.
func readGolden(t *testing.T, file string) map[string]float64 {
	t.Helper()

	raw, err := os.ReadFile(file) //nolint:gosec // a fixed path or one of the test's temporary files
	if os.IsNotExist(err) {
		return map[string]float64{}
	}

	require.NoError(t, err)

	counts := map[string]float64{}

	for _, line := range strings.Split(string(raw), "\n") {
		line = strings.TrimSpace(line)
		if line == "" || strings.HasPrefix(line, "#") {
			continue
		}

		fields := strings.Fields(line)
		require.Len(t, fields, 3, "malformed line %q of %s", line, file)

		n, err := strconv.ParseFloat(fields[2], 64)
		require.NoError(t, err)

		counts[fields[0]+" "+fields[1]] = n
	}

	return counts
}

// writeGolden replaces the lines of key in a golden file with measured, and keeps the others.
func writeGolden(t *testing.T, file, key string, measured map[string]float64) {
	t.Helper()

	counts := readGolden(t, file)
	for k := range counts {
		if strings.HasPrefix(k, key+" ") {
			delete(counts, k)
		}
	}

	for op, n := range measured {
		counts[key+" "+op] = n
	}

	lines := make([]string, 0, len(counts))
	for k, n := range counts {
		lines = append(lines, fmt.Sprintf("%s %.0f", k, n))
	}

	sort.Strings(lines)

	require.NoError(t, os.MkdirAll(filepath.Dir(file), 0o750))
	require.NoError(t, os.WriteFile(file, []byte(goldenHeader+strings.Join(lines, "\n")+"\n"), 0o600))
}

// TestGoldenKeyOfADevelopmentToolchainIsOneWordThatRoundTrips checks the key of every spelling of
// runtime.Version(): written by -update and read back by the comparison.
func TestGoldenKeyOfADevelopmentToolchainIsOneWordThatRoundTrips(t *testing.T) {
	for version, want := range map[string]string{
		"go1.27":      "arm64-go1.27",
		"go1.27.3":    "arm64-go1.27",
		"go1.28rc1":   "arm64-go1.28rc1",
		"go1.28-4b8c": "arm64-go1.28-4b8c",
		"devel go1.28-4b8c1a2 Thu Dec 10 14:46:17 2026 +0000": "arm64-go1.28-4b8c1a2",
		"devel +4b8c1a2 Thu Dec 10 14:46:17 2026 +0000":       "arm64-_4b8c1a2",
	} {
		key := goldenKeyOf("arm64", version)
		require.Equal(t, want, key, version)
		require.NotContains(t, key, " ")

		file := t.TempDir() + "/sub/allocs.golden"
		writeGolden(t, file, key, map[string]float64{"PutItem": 7})
		require.Equal(t, map[string]float64{key + " PutItem": 7}, readGolden(t, file), version)
	}
}

// TestAllocationCounts asserts that every operation allocates exactly what the golden file says
// for this toolchain.
func TestAllocationCounts(t *testing.T) {
	if raceEnabled {
		t.Skip("the race detector instruments allocations: counts are only compared without it")
	}

	key := goldenKey()
	measured := map[string]float64{}

	for _, op := range allocOps {
		n := 2
		if batched[op.name] {
			n = allocBatchMax
		}

		measured[op.name] = op.measure(t, allocSmall, n)
	}

	if *updateGolden {
		writeGolden(t, goldenFile, key, measured)

		return
	}

	golden := readGolden(t, goldenFile)

	known := 0

	for op := range measured {
		if _, ok := golden[key+" "+op]; ok {
			known++
		}
	}

	if known == 0 {
		msg := fmt.Sprintf("no golden counts for %s: run go test ./aws-v2/client -run TestAllocationCounts -update to add them", key)
		if os.Getenv("CI") != "" {
			t.Fatal(msg)
		}

		t.Skip(msg)
	}

	for _, op := range allocOps {
		want, ok := golden[key+" "+op.name]
		if !assert.True(t, ok, "no golden count for %s on %s: run -update", op.name, key) {
			continue
		}

		assert.Equal(t, want, measured[op.name], "%s allocates a different number of times on %s: -update if the change is on purpose", op.name, key)
	}
}

package main

import (
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"io/fs"
	"math"
	"os"
	"sort"
	"strings"
)

func (c *jsonlCollector) recordElapsed(ev testEvent) {
	c.elapsed[ev.Test] = ev.Elapsed

	if i := strings.LastIndex(ev.Test, "/"); i >= 0 {
		c.parents[ev.Test[:i]] = true
	}
}

// merge adds the results of o, a collector for a disjoint set of tests, to c.
func (c *jsonlCollector) merge(o *jsonlCollector) {
	c.nPass += o.nPass
	c.nFail += o.nFail
	c.nSkip += o.nSkip
	c.pkgFailed = c.pkgFailed || o.pkgFailed
	c.failedTests = append(c.failedTests, o.failedTests...)

	for k, b := range o.pkgOut {
		if c.pkgOut[k] == nil {
			c.pkgOut[k] = &strings.Builder{}
		}

		_, _ = c.pkgOut[k].WriteString(b.String())
	}

	for k, v := range o.elapsed {
		c.elapsed[k] = v
	}

	for k := range o.parents {
		c.parents[k] = true
	}
}

type timed struct {
	name    string
	seconds float64
}

// slowest returns the n slowest tests that satisfy keep, slowest first; ties go by name.
func (c *jsonlCollector) slowest(n int, keep func(name string) bool) []timed {
	var all []timed

	for name, s := range c.elapsed {
		if keep(name) {
			all = append(all, timed{name, s})
		}
	}

	sort.Slice(all, func(i, j int) bool {
		if all[i].seconds != all[j].seconds {
			return all[i].seconds > all[j].seconds
		}

		return all[i].name < all[j].name
	})

	if len(all) > n {
		all = all[:n]
	}

	return all
}

func printTimings(w io.Writer, c *jsonlCollector, n int) {
	top := c.slowest(n, func(name string) bool { return !strings.Contains(name, "/") })
	leaves := c.slowest(n, func(name string) bool { return !c.parents[name] && strings.Contains(name, "/") })

	_, _ = fmt.Fprintf(w, "\nSlowest %d top-level tests:\n", len(top))

	for _, t := range top {
		_, _ = fmt.Fprintf(w, "  %8.1fs  %s\n", t.seconds, t.name)
	}

	_, _ = fmt.Fprintf(w, "\nSlowest %d leaf subtests:\n", len(leaves))

	for _, t := range leaves {
		_, _ = fmt.Fprintf(w, "  %8.1fs  %s\n", t.seconds, t.name)
	}
}

// readTimings reads a {"TestName": seconds} file. A missing file is an empty map: every test
// then takes the alphabetical fallback.
func readTimings(path string) (map[string]float64, error) {
	data, err := os.ReadFile(path) //nolint:gosec // the path is a flag
	if errors.Is(err, fs.ErrNotExist) {
		return map[string]float64{}, nil
	}

	if err != nil {
		return nil, err
	}

	m := map[string]float64{}
	if err := json.Unmarshal(data, &m); err != nil {
		return nil, fmt.Errorf("%s: %w", path, err)
	}

	return m, nil
}

// writeTimings records the time of each top-level test the run executed in path, keeping the
// entries of tests it did not run. Keys are sorted, so the file diffs cleanly.
func writeTimings(path string, c *jsonlCollector) error {
	m, err := readTimings(path)
	if err != nil {
		return err
	}

	for name, s := range c.elapsed {
		if !strings.Contains(name, "/") {
			m[name] = math.Round(s*10) / 10
		}
	}

	data, err := json.MarshalIndent(m, "", "  ")
	if err != nil {
		return err
	}

	return os.WriteFile(path, append(data, '\n'), 0o644) //nolint:gosec // a committed text file
}

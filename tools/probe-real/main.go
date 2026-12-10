package main

import (
	"context"
	"flag"
	"fmt"
	"os"
	"os/exec"
	"regexp"
	"sort"
	"strings"
	"time"
)

// Case is one probe: Run sends its requests through p and records what it saw with p.Note.
type Case struct {
	Name string
	// Issue names the item of #224 the case checks, in a few words.
	Issue string
	Run   func(p *Probe)
	// Slow marks a case that waits several minutes (index backfill, token expiry); it runs
	// only when -slow is given.
	Slow bool
}

var registry []Case

// register adds cases; each cases_*.go file calls it from init.
func register(cs ...Case) {
	registry = append(registry, cs...)
}

func main() {
	profile := flag.String("profile", "minidyn-user", "AWS shared config profile")
	region := flag.String("region", "us-east-2", "AWS region")
	engine := flag.String("engine", engineReal,
		"where to send the requests: real (DynamoDB through -profile), minidyn (in process) or local (DynamoDB Local at -endpoint)")
	endpoint := flag.String("endpoint", "", "DynamoDB Local's URL for -engine local (default http://localhost:8000/)")
	out := flag.String("out", "probe-results", "directory for the JSON records, one per case")
	pattern := flag.String("case", "", "regexp of case names to run (required unless -list or -cleanup)")
	list := flag.Bool("list", false, "list the registered cases and exit")
	cleanup := flag.Bool("cleanup", false, "delete the m224- tables older than -cleanup-age and exit")
	cleanupAge := flag.Duration("cleanup-age", time.Hour,
		"with -cleanup, delete only tables created at least this long ago, so a running probe keeps its tables")
	slow := flag.Bool("slow", false, "also run cases marked Slow")

	flag.Parse()

	sort.Slice(registry, func(i, j int) bool { return registry[i].Name < registry[j].Name })

	if *list {
		listCases()

		return
	}

	ctx := context.Background()
	runEngine = *engine
	toolVersion = gitVersion()

	cl, stop, err := newEngineClient(ctx, *engine, *profile, *region, *endpoint)
	if err != nil {
		fmt.Fprintln(os.Stderr, "client:", err)
		os.Exit(1)
	}

	if *cleanup {
		deleteLeftovers(ctx, cl, *cleanupAge)

		return
	}

	if *pattern == "" {
		fmt.Fprintln(os.Stderr, "-case is required")
		os.Exit(2)
	}

	re, err := regexp.Compile(*pattern)
	if err != nil {
		fmt.Fprintln(os.Stderr, "bad -case:", err)
		os.Exit(2)
	}

	err = os.MkdirAll(*out, 0o750)
	if err != nil {
		fmt.Fprintln(os.Stderr, err)
		os.Exit(1)
	}

	ran, failed := runCases(ctx, cl, re, *slow, *out)

	stop()

	if ran == 0 {
		fmt.Fprintln(os.Stderr, "no case matches", *pattern)
		os.Exit(2)
	}

	if failed > 0 {
		os.Exit(1)
	}
}

func listCases() {
	for _, c := range registry {
		slowMark := ""
		if c.Slow {
			slowMark = " (slow)"
		}

		fmt.Printf("%-60s %s%s\n", c.Name, c.Issue, slowMark)
	}
}

// runCases runs every registered case whose name matches re and saves its record in out.
func runCases(ctx context.Context, cl *client, re *regexp.Regexp, slow bool, out string) (ran, failed int) {
	for _, c := range registry {
		if !re.MatchString(c.Name) {
			continue
		}

		if c.Slow && !slow {
			fmt.Printf("SKIP %s (slow; pass -slow)\n", c.Name)

			continue
		}

		ran++

		if !runCase(ctx, cl, c, out) {
			failed++
		}
	}

	return ran, failed
}

func runCase(ctx context.Context, cl *client, c Case, out string) bool {
	start := time.Now()
	p := newProbe(ctx, cl, c)
	ok := p.run()

	err := p.save(out)
	if err != nil {
		fmt.Fprintln(os.Stderr, "save:", err)
	}

	status := "DONE"
	if !ok {
		status = "FAIL"
	}

	fmt.Printf("%s %s (%s, %d calls)\n", status, c.Name, time.Since(start).Round(time.Second), len(p.rec.Exchanges))

	for _, n := range p.rec.Notes {
		fmt.Printf("    %s\n", strings.ReplaceAll(n, "\n", "\n    "))
	}

	return ok
}

// gitVersion names the commit of the probe tool, with "-dirty" when its files have
// uncommitted changes, so a record says which code produced it.
func gitVersion() string {
	out, err := exec.Command("git", "describe", "--always", "--dirty", "--abbrev=12").Output()
	if err != nil {
		return "unknown"
	}

	return strings.TrimSpace(string(out))
}

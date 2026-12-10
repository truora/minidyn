// Command dupcount measures how much of the two front ends is the same code. It parses a pair
// of Go files (by default server/ and aws-v2/client/ client.go, mapper.go and capacity.go),
// rewrites type and package names so the two spellings of a line match, and counts, function
// by function, the lines the two files have in common.
//
// Usage (from the repository root):
//
//	go run ./tools/dupcount                       # the three default pairs
//	go run ./tools/dupcount -v                    # also print the per-function table
//	go run ./tools/dupcount a/client.go b/client.go  # pairs of files given as arguments
//
// A function is paired with the function of the same name in the other file (methods match by
// method name, whatever the receiver). Only code lines count: blank lines and comments are left
// out. "Identical" is the longest common subsequence of the normalized lines of a pair, so
// code that moved inside a function still counts but a line is never counted twice.
// The mappers do not share names: aws-v2 has mapDynamoToTypesProjection where server has
// mapProjection. namePairs lists the functions that do the same work under two names, aws-v2's
// name first, and compare pairs them. A pair with no paired function is reported as a warning, so
// a renamed function does not silently drop out of the count.
// The numbers are a measure to follow a refactor, not a verdict: a line that is identical here
// may still differ in meaning, and a rename the normalizer does not know shows as a difference.
//
// This tool lives through step 1 of #456 (unifying the two front ends) and is deleted in PR 7:
// once the duplication is gone there is nothing left to count.
package main

import (
	"bytes"
	"flag"
	"fmt"
	"go/ast"
	"go/parser"
	"go/token"
	"io"
	"os"
	"path"
	"regexp"
	"sort"
	"strings"
)

// defaultPairs are the files the two front ends duplicate, aws-v2 first.
var defaultPairs = [][2]string{
	{"aws-v2/client/client.go", "server/client.go"},
	{"aws-v2/client/mapper.go", "server/mapper.go"},
	{"aws-v2/client/capacity.go", "server/capacity.go"},
}

// namePairs maps the name of an aws-v2 function to the name of the server function that does the
// same work, for the functions of the two mapper files whose names differ. The function that
// converts a list of strings has two aws-v2 spellings for each direction; only one is paired.
var namePairs = map[string]string{
	"mapDynamoToTypesAttributeDefinitionSlice":         "mapAttributeDefinitions",
	"mapDynamoToTypesKeySchemaElements":                "mapKeySchema",
	"mapDynamoToTypesProjection":                       "mapProjection",
	"mapDynamoToTypesProvisionedThroughput":            "mapProvisionedThroughput",
	"mapDynamoToTypesOnDemandThroughput":               "mapOnDemandThroughput",
	"mapDynamoToTypesGlobalSecondaryIndexes":           "mapGSI",
	"mapDynamoToTypesLocalSecondaryIndexes":            "mapLSI",
	"mapDynamoToTypesCreateGlobalSecondaryIndexAction": "mapCreateGSI",
	"mapDynamoToTypesDeleteGlobalSecondaryIndexAction": "mapDeleteGSI",
	"mapDynamoToTypesUpdateGlobalSecondaryIndexAction": "mapUpdateGSI",
	"mapDynamoToTypesStringSlice":                      "toStringPtrs",
	"mapDynamoToTypesItem":                             "mapAttributeValueToTypes",
	"mapDynamoToTypesSliceItem":                        "mapAttributeValueListToTypes",
	"mapDynamoToTypesMapItem":                          "mapAttributeValueMapToTypes",
	"toString":                                         "toStringPtr",
	"mapTypesToDynamoTableDescription":                 "mapTableDescriptionToDDB",
	"mapTypesToDynamoAttributeDefinitions":             "mapTypesAttributeDefinitions",
	"mapTypesToDynamoBillingModeSummary":               "mapTypesBillingModeSummary",
	"mapTypesToDynamoOnDemandThroughput":               "mapTypesOnDemandThroughput",
	"mapTypesToDynamoKeySchemaElements":                "mapTypesKeySchema",
	"mapTypesToDynamoTableThroughput":                  "mapTypesTableThroughput",
	"mapTypesToDynamoProvisionedThroughput":            "mapTypesProvisionedThroughput",
	"mapTypesToDynamoTypesGlobalSecondaryIndexes":      "mapTypesGSI",
	"mapTypesToDynamoLocalSecondaryIndexes":            "mapTypesLSI",
	"mapTypesToDynamoStringSlice":                      "fromStringPtrs",
	"mapTypesToDynamoItem":                             "mapTypesToDDBAttributeValue",
	"mapTypesToDynamoMapItem":                          "mapTypesMapToDDBAttributeValue",
}

const (
	sdkTypesPath  = "github.com/aws/aws-sdk-go-v2/service/dynamodb/types"
	sdkClientPath = "github.com/aws/aws-sdk-go-v2/service/dynamodb"
	coreTypesPath = "github.com/truora/minidyn/types"
)

// funcStat is the comparison of one function name across the two files.
type funcStat struct {
	Name      string
	A, B      int // code lines in each file; 0 when the function is missing there
	Identical int
}

// paired reports whether both files have the function.
func (f funcStat) paired() bool { return f.A > 0 && f.B > 0 }

// report is the comparison of one pair of files.
type report struct {
	FileA, FileB string
	Funcs        []funcStat
}

// totals sums the lines of the paired functions and the identical ones among them.
func (r report) totals() (a, b, identical int) {
	for _, f := range r.Funcs {
		if f.paired() {
			a += f.A
			b += f.B
			identical += f.Identical
		}
	}

	return a, b, identical
}

// unpaired sums the lines of the functions only one file has.
func (r report) unpaired() (onlyA, onlyB int) {
	for _, f := range r.Funcs {
		switch {
		case f.paired():
		case f.A > 0:
			onlyA += f.A
		default:
			onlyB += f.B
		}
	}

	return onlyA, onlyB
}

func main() {
	verbose := flag.Bool("v", false, "print the per-function table")

	flag.Parse()

	pairs := defaultPairs

	if args := flag.Args(); len(args) > 0 {
		if len(args)%2 != 0 {
			fmt.Fprintln(os.Stderr, "dupcount: files come in pairs")
			os.Exit(2)
		}

		pairs = nil
		for i := 0; i < len(args); i += 2 {
			pairs = append(pairs, [2]string{args[i], args[i+1]})
		}
	}

	if err := run(os.Stdout, pairs, *verbose); err != nil {
		fmt.Fprintf(os.Stderr, "dupcount: %v\n", err)
		os.Exit(2)
	}
}

func run(w io.Writer, pairs [][2]string, verbose bool) error {
	var sumA, sumB, sumIdentical int

	for _, p := range pairs {
		r, err := compareFiles(p[0], p[1])
		if err != nil {
			return err
		}

		printReport(w, r, verbose)

		a, b, identical := r.totals()
		sumA += a
		sumB += b
		sumIdentical += identical
	}

	_, err := fmt.Fprintf(w, "\ntotal: %d identical lines in paired functions (%d and %d code lines)\n", sumIdentical, sumA, sumB)

	return err
}

func printReport(w io.Writer, r report, verbose bool) {
	a, b, identical := r.totals()
	onlyA, onlyB := r.unpaired()

	out := func(format string, args ...any) { _, _ = fmt.Fprintf(w, format, args...) }

	out("%s vs %s\n", r.FileA, r.FileB)

	if verbose {
		out("  %-36s %6s %6s %9s\n", "function", "A", "B", "identical")

		for _, f := range r.Funcs {
			if f.paired() {
				out("  %-36s %6d %6d %9d\n", f.Name, f.A, f.B, f.Identical)
			}
		}
	}

	out("  paired functions: %d, code lines %d and %d, identical %d\n", countPaired(r), a, b, identical)
	out("  functions in one file only: %d lines in A, %d lines in B\n", onlyA, onlyB)

	if countPaired(r) == 0 {
		out("  WARNING: no function of %s is paired with one of %s; are the names in namePairs right?\n", r.FileA, r.FileB)
	}
}

func countPaired(r report) int {
	n := 0

	for _, f := range r.Funcs {
		if f.paired() {
			n++
		}
	}

	return n
}

func compareFiles(fileA, fileB string) (report, error) {
	a, err := loadFuncs(fileA)
	if err != nil {
		return report{}, err
	}

	b, err := loadFuncs(fileB)
	if err != nil {
		return report{}, err
	}

	return compare(fileA, fileB, a, b), nil
}

// compare pairs the functions of two files by name.
func compare(fileA, fileB string, a, b map[string][]string) report {
	names := map[string]bool{}
	// the functions of the first file are known by the name of their counterpart in the second
	renamed := make(map[string][]string, len(a))

	for n, lines := range a {
		if other, ok := namePairs[n]; ok {
			n = other
		}

		renamed[n] = append(renamed[n], lines...)
	}

	a = renamed

	for n := range a {
		names[n] = true
	}

	for n := range b {
		names[n] = true
	}

	r := report{FileA: fileA, FileB: fileB}

	for n := range names {
		la, lb := a[n], b[n]
		f := funcStat{Name: n, A: len(la), B: len(lb)}

		if f.paired() {
			f.Identical = lcs(la, lb)
		}

		r.Funcs = append(r.Funcs, f)
	}

	sort.Slice(r.Funcs, func(i, j int) bool { return r.Funcs[i].Name < r.Funcs[j].Name })

	return r
}

// lcs is the length of the longest common subsequence of two line lists.
func lcs(a, b []string) int {
	prev := make([]int, len(b)+1)
	cur := make([]int, len(b)+1)

	for i := range a {
		for j := range b {
			switch {
			case a[i] == b[j]:
				cur[j+1] = prev[j] + 1
			case prev[j+1] >= cur[j]:
				cur[j+1] = prev[j+1]
			default:
				cur[j+1] = cur[j]
			}
		}

		prev, cur = cur, prev
	}

	return prev[len(b)]
}

// loadFuncs returns, by function name, the normalized code lines of every function of a file.
// Two functions of the same name (methods of different receivers) are joined.
func loadFuncs(file string) (map[string][]string, error) {
	src, err := os.ReadFile(file) //nolint:gosec // the files to compare are the tool's arguments
	if err != nil {
		return nil, err
	}

	return parseFuncs(file, src)
}

func parseFuncs(file string, src []byte) (map[string][]string, error) {
	fset := token.NewFileSet()

	f, err := parser.ParseFile(fset, file, src, parser.ParseComments)
	if err != nil {
		return nil, err
	}

	norm := newNormalizer(f)
	lines := bytes.Split(src, []byte("\n"))
	funcs := map[string][]string{}

	for _, d := range f.Decls {
		fn, ok := d.(*ast.FuncDecl)
		if !ok {
			continue
		}

		start := fset.Position(fn.Pos()).Line
		end := fset.Position(fn.End()).Line
		code := codeLines(lines[start-1:end], norm)
		funcs[fn.Name.Name] = append(funcs[fn.Name.Name], code...)
	}

	return funcs, nil
}

// codeLines normalizes the lines and drops blank and comment-only ones.
func codeLines(lines [][]byte, norm *normalizer) []string {
	var out []string

	inBlock := false

	for _, raw := range lines {
		line := strings.TrimSpace(string(raw))

		switch {
		case inBlock:
			inBlock = !strings.Contains(line, "*/")

			continue
		case strings.HasPrefix(line, "/*"):
			inBlock = !strings.Contains(line, "*/")

			continue
		case line == "", strings.HasPrefix(line, "//"):
			continue
		}

		out = append(out, norm.line(line))
	}

	return out
}

// normalizer rewrites the spellings that differ between the two front ends: the import
// aliases of the SDK and minidyn type packages, the SDK client package, the receiver name and
// the AttributeValue type.
type normalizer struct {
	replacements []replacement
}

type replacement struct {
	re   *regexp.Regexp
	with string
}

var (
	receiverRe = regexp.MustCompile(`\b(fd|c)\b`)
	attrValRe  = regexp.MustCompile(`(\*|ddbtypes\.)?\bAttributeValue\b`)
)

func newNormalizer(f *ast.File) *normalizer {
	n := &normalizer{}

	for _, imp := range f.Imports {
		p := strings.Trim(imp.Path.Value, `"`)

		alias := path.Base(p)
		if imp.Name != nil {
			alias = imp.Name.Name
		}

		switch p {
		case sdkTypesPath:
			n.add(`\b`+alias+`\.`, "ddbtypes.")
		case coreTypesPath:
			n.add(`\b`+alias+`\.`, "mtypes.")
		case sdkClientPath:
			// dynamodb.PutItemInput is spelled PutItemInput in the server package.
			n.add(`\b`+alias+`\.`, "")
		}
	}

	return n
}

func (n *normalizer) add(pattern, with string) {
	n.replacements = append(n.replacements, replacement{re: regexp.MustCompile(pattern), with: with})
}

// line applies the replacements. The two type aliases are rewritten in one pass each, through
// a placeholder, so that a front end whose alias for the SDK is the other's alias for minidyn
// (aws-v2 calls the SDK types "types", server calls its minidyn types "types") is not rewritten twice.
func (n *normalizer) line(s string) string {
	const (
		sdkMark  = "\x00sdk."
		coreMark = "\x00core."
	)

	for _, r := range n.replacements {
		with := r.with

		switch with {
		case "ddbtypes.":
			with = sdkMark
		case "mtypes.":
			with = coreMark
		}

		s = r.re.ReplaceAllString(s, with)
	}

	s = strings.ReplaceAll(s, sdkMark, "ddbtypes.")
	s = strings.ReplaceAll(s, coreMark, "mtypes.")
	s = receiverRe.ReplaceAllString(s, "c")

	return attrValRe.ReplaceAllString(s, "AttributeValue")
}

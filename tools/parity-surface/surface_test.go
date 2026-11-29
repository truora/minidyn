package main

import (
	"bytes"
	"errors"
	"go/ast"
	"go/parser"
	"go/token"
	"go/types"
	"os"
	"strings"
	"testing"

	"github.com/stretchr/testify/require"
)

const repoRoot = "../.."

func TestParseAllowlist(t *testing.T) {
	allow, err := parseAllowlist(strings.NewReader(`
# comment
request QueryInput.Select   # 004

operation ListTables
`))
	require.NoError(t, err)
	require.Equal(t, map[string]bool{
		"request QueryInput.Select": true,
		"operation ListTables":      true,
	}, allow)

	_, err = parseAllowlist(strings.NewReader("request\n"))
	require.ErrorContains(t, err, "line 1")
}

func TestRunCheck(t *testing.T) {
	findings := []finding{
		{Kind: kindRequest, Name: "QueryInput.Select", Detail: "decoded but never read"},
		{Kind: kindOperation, Name: "ListTables", Detail: "not dispatched"},
	}

	var buf bytes.Buffer

	ok := runCheck(&buf, findings, map[string]bool{
		"request QueryInput.Select": true,
		"operation ListTables":      true,
	}, nil)
	require.True(t, ok)
	require.Contains(t, buf.String(), "OK (2 known gaps allowlisted)")

	buf.Reset()

	ok = runCheck(&buf, findings, map[string]bool{
		"request QueryInput.Select":  true,
		"response QueryOutput.Count": true,
	}, nil)
	require.False(t, ok)
	require.Contains(t, buf.String(), "NEW GAP   operation ListTables")
	require.Contains(t, buf.String(), "COVERED   response QueryOutput.Count")
	require.NotContains(t, buf.String(), "OK (")

	buf.Reset()

	ok = runCheck(&buf, findings, map[string]bool{
		"request QueryInput.Select": true,
		"operation ListTables":      true,
	}, errors.New("out of date"))
	require.False(t, ok)
	require.Contains(t, buf.String(), "DOCS      out of date")
	require.NotContains(t, buf.String(), "OK (", "the surface passes but the docs fail")
}

func TestAnalyzeServer(t *testing.T) {
	findings, err := analyze(repoRoot)
	require.NoError(t, err)

	keys := map[string]bool{}
	for _, f := range findings {
		keys[f.key()] = true
	}

	// Gaps that are known to exist.
	require.True(t, keys["operation CreateBackup"], "CreateBackup is not dispatched")

	// Surface that is implemented must not be reported.
	require.False(t, keys["operation Query"])
	require.False(t, keys["operation ListTables"])
	require.False(t, keys["request QueryInput.KeyConditionExpression"])
	require.False(t, keys["request UpdateItemInput.ReturnValuesOnConditionCheckFailure"])
	require.False(t, keys["request PutItemInput.ReturnValuesOnConditionCheckFailure"])
	require.False(t, keys["request DeleteItemInput.ReturnValuesOnConditionCheckFailure"])
	require.False(t, keys["request Put.ReturnValuesOnConditionCheckFailure"])
	require.False(t, keys["request Delete.ReturnValuesOnConditionCheckFailure"])
	require.False(t, keys["response QueryOutput.LastEvaluatedKey"])
	require.False(t, keys["request QueryInput.Select"])
	require.False(t, keys["response QueryOutput.ScannedCount"])
	require.False(t, keys["response TableDescription.KeySchema"])
	require.False(t, keys["response TableDescription.TableStatus"])
}

// TestAllowlistUpToDate is `go run ./tools/parity-surface -check` as a unit test, so CI
// fails when a gap appears that nobody triaged, or when a fixed gap is still allowlisted.
func TestAllowlistUpToDate(t *testing.T) {
	findings, err := analyze(repoRoot)
	require.NoError(t, err)

	allow, err := readAllowlist("allowlist.txt")
	require.NoError(t, err)

	var buf bytes.Buffer
	if !runCheck(&buf, findings, allow, nil) {
		t.Fatalf("tools/parity-surface/allowlist.txt is out of date:\n%s", buf.String())
	}
}

func TestCollectFieldUses_assignmentIsNotARead(t *testing.T) {
	const src = `package p

type In struct{ A, B, C int }

func f(i *In) int {
	i.A = 1
	i.C++

	return i.B
}

var _ = In{C: 2}
`
	fset := token.NewFileSet()
	f, err := parser.ParseFile(fset, "p.go", src, 0)
	require.NoError(t, err)

	info := &types.Info{Types: map[ast.Expr]types.TypeAndValue{}, Selections: map[*ast.SelectorExpr]*types.Selection{}}
	_, err = (&types.Config{}).Check("p", fset, []*ast.File{f}, info)
	require.NoError(t, err)

	reads, uses := fieldUses{}, fieldUses{}
	collectFieldUses(f, info, reads, uses)

	require.Equal(t, map[string]bool{"B": true}, reads["p.In"], "only i.B is read")
	require.Equal(t, map[string]bool{"A": true, "B": true, "C": true}, uses["p.In"], "all three are used")
}

func TestParseOperationGroups(t *testing.T) {
	groups, err := parseOperationGroups(strings.NewReader(`
# header of the file
#
# more header

# legacy parameters (#156)
request A.B

# not emulated: PartiQL
operation ExecuteStatement   # trailing comment
operation BatchExecuteStatement
request C.D

# out of scope: backups,
# streams
#
# second paragraph, not in the title
operation CreateBackup
response E.F
operation DescribeBackup

# not emulated: bulk operations (#253)
#
# second paragraph
operation StartBulkPutItems

# not emulated: titleless after a blank line
operation Commented

operation Uncommented

# étagère
operation Accented
`))
	require.NoError(t, err)
	require.Equal(t, []operationGroup{
		{Title: "PartiQL", Operations: []string{"BatchExecuteStatement", "ExecuteStatement"}},
		{Title: "Backups, streams", Operations: []string{"CreateBackup", "DescribeBackup"}},
		{Title: "Bulk operations", Operations: []string{"StartBulkPutItems"}},
		{Title: "Titleless after a blank line", Operations: []string{"Commented"}},
		{Title: "Other", Operations: []string{"Uncommented"}},
		{Title: "Étagère", Operations: []string{"Accented"}},
	}, groups)
}

func TestDocsMarkerEdgeCases(t *testing.T) {
	groups := []operationGroup{{Title: "TTL", Operations: []string{"UpdateTimeToLive"}}}
	want := "- TTL: `UpdateTimeToLive`\n"

	// An END marker quoted before the BEGIN marker is not the section's end.
	doc := "see " + docsEnd + " below\n" + docsBegin + "\nold\n" + docsEnd + "\nafter\n"
	updated, err := replaceDocs(doc, groups)
	require.NoError(t, err)
	require.Equal(t, "see "+docsEnd+" below\n"+docsBegin+"\n"+want+docsEnd+"\nafter\n", updated)
	require.NoError(t, checkDocs(updated, groups))

	// Both markers on one line: the section starts on its own line.
	updated, err = replaceDocs("a "+docsBegin+docsEnd+" b\n", groups)
	require.NoError(t, err)
	require.Equal(t, "a "+docsBegin+"\n"+want+docsEnd+" b\n", updated)
	require.NoError(t, checkDocs(updated, groups))
}

func TestCheckDocs(t *testing.T) {
	groups := []operationGroup{{Title: "PartiQL", Operations: []string{"ExecuteStatement"}}}
	section := renderOperationGroups(groups)
	require.Contains(t, section, "- PartiQL: `ExecuteStatement`")

	doc := "intro\n" + docsBegin + "\n" + section + docsEnd + "\noutro\n"

	require.NoError(t, checkDocs(doc, groups))

	updated, err := replaceDocs(doc, []operationGroup{{Title: "TTL", Operations: []string{"UpdateTimeToLive"}}})
	require.NoError(t, err)
	require.Contains(t, updated, "- TTL: `UpdateTimeToLive`")
	require.True(t, strings.HasPrefix(updated, "intro\n"))
	require.True(t, strings.HasSuffix(updated, "\noutro\n"))

	require.ErrorContains(t, checkDocs(updated, groups), "out of date")
	require.ErrorContains(t, checkDocs("no markers", groups), "markers")
}

func TestCheckDocsCRLF(t *testing.T) {
	groups := []operationGroup{{Title: "PartiQL", Operations: []string{"ExecuteStatement"}}}
	section := strings.ReplaceAll(renderOperationGroups(groups), "\n", "\r\n")
	doc := "intro\r\n" + docsBegin + "\r\n" + section + docsEnd + "\r\noutro\r\n"

	require.NoError(t, checkDocs(doc, groups))

	updated, err := replaceDocs(doc, []operationGroup{{Title: "TTL", Operations: []string{"UpdateTimeToLive"}}})
	require.NoError(t, err)
	require.Contains(t, updated, docsBegin+"\r\n- TTL: `UpdateTimeToLive`\r\n"+docsEnd)
	require.NotContains(t, strings.ReplaceAll(updated, "\r\n", ""), "\n", "no bare LF is introduced")
	require.ErrorContains(t, checkDocs(updated, groups), "out of date")
	require.NoError(t, checkDocs(updated, []operationGroup{{Title: "TTL", Operations: []string{"UpdateTimeToLive"}}}))
}

func TestOperationsDocIsCurrent(t *testing.T) {
	f, err := os.Open(repoRoot + "/tools/parity-surface/allowlist.txt")
	require.NoError(t, err)

	defer func() { _ = f.Close() }()

	groups, err := parseOperationGroups(f)
	require.NoError(t, err)

	doc, err := os.ReadFile(repoRoot + "/docs/operations.md")
	require.NoError(t, err)
	require.NoError(t, checkDocs(string(doc), groups))
}

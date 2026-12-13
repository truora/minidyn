package importguard

import (
	"go/ast"
	"go/parser"
	"go/token"
	"io/fs"
	"path/filepath"
	"strconv"
	"strings"
	"testing"

	"github.com/stretchr/testify/require"
)

// accessorsFile is the file that declares the transitional accessors of the engine. It is the only
// production file that may name them.
const accessorsFile = "internal/frontend/accessors.go"

// accessorUses lists the uses of the accessors of the engine (internal/frontend/accessors.go) that the
// file at path makes, as "file:line Name". They exist for the white-box tests of the front ends, and step
// 3 of #456 removes them. The match is by name, with no type information, so it sees every use, not only
// calls: a local variable, a parameter, a method value, a defer, a parenthesized receiver or a getter
// all end in a selector. The names are the keys of testOnlyEngineMethods, which
// TestTheGuardedAccessorsAreTheOnesOfAccessorsGo keeps equal to the methods of accessors.go. A selector
// with one of those names is a use, but an Unlock or a TryLock whose receiver is a mutex of the front
// end: the identifier mu, or a selector that ends in .mu.
func accessorUses(t *testing.T, path string) []string {
	t.Helper()

	fset := token.NewFileSet()

	f, err := parser.ParseFile(fset, path, nil, parser.SkipObjectResolution)
	require.NoError(t, err)

	var out []string

	ast.Inspect(f, func(n ast.Node) bool {
		sel, ok := n.(*ast.SelectorExpr)
		if !ok {
			return true
		}

		name := sel.Sel.Name
		if _, ok := testOnlyEngineMethods[name]; !ok {
			return true
		}

		if (name == "Unlock" || name == "TryLock") && isMutex(sel.X) {
			return true
		}

		out = append(out, path+":"+strconv.Itoa(fset.Position(sel.Pos()).Line)+" "+sel.Sel.Name)

		return true
	})

	return out
}

// isMutex reports whether x names a mutex of the front end: the identifier mu, or a selector of a field
// named mu.
func isMutex(x ast.Expr) bool {
	for {
		paren, ok := x.(*ast.ParenExpr)
		if !ok {
			break
		}

		x = paren.X
	}

	switch x := x.(type) {
	case *ast.Ident:
		return x.Name == "mu"
	case *ast.SelectorExpr:
		return x.Sel.Name == "mu"
	}

	return false
}

// productionFiles are the .go files of the module that are not tests. The directories named testdata
// hold fixtures, and .git, node_modules and vendor hold no code of the module, so they are skipped;
// every other non-test file is checked, e2e's doc.go and setup.go included.
func productionFiles(t *testing.T) []string {
	t.Helper()

	var files []string

	err := filepath.WalkDir(repoRoot, func(path string, d fs.DirEntry, err error) error {
		if err != nil {
			return err
		}

		if d.IsDir() {
			switch d.Name() {
			case "testdata", ".git", "node_modules", "vendor":
				return filepath.SkipDir
			}

			return nil
		}

		if strings.HasSuffix(path, ".go") && !strings.HasSuffix(path, "_test.go") {
			files = append(files, path)
		}

		return nil
	})
	require.NoError(t, err)
	require.NotEmpty(t, files)

	return files
}

// The accessors of internal/frontend/accessors.go are for tests. A production file that uses one is
// reaching into the engine around its lock.
func TestNoProductionCodeUsesTheEngineAccessors(t *testing.T) {
	var found []string

	skipped := 0

	for _, path := range productionFiles(t) {
		rel, err := filepath.Rel(repoRoot, path)
		require.NoError(t, err)

		if filepath.ToSlash(rel) == accessorsFile {
			skipped++

			continue
		}

		found = append(found, accessorUses(t, path)...)
	}

	require.Equal(t, 1, skipped, "%s is the one file that declares the accessors", accessorsFile)
	require.Empty(t, found, "production code uses an accessor that is for tests only")
}

// The accessors the guard looks for are the keys of testOnlyEngineMethods. The sharing test requires
// every exported method of the engine that server never reaches to be in that list or in
// awsOnlyEngineMethods; this test requires the list to be exactly the methods that accessors.go
// declares, so an accessor added or removed changes what the guard looks for or fails here.
func TestTheGuardedAccessorsAreTheOnesOfAccessorsGo(t *testing.T) {
	f, err := parser.ParseFile(token.NewFileSet(), filepath.Join(repoRoot, accessorsFile), nil, parser.SkipObjectResolution)
	require.NoError(t, err)

	declared := map[string]bool{}

	for _, d := range f.Decls {
		if fd, ok := d.(*ast.FuncDecl); ok && fd.Recv != nil && fd.Name.IsExported() {
			declared[fd.Name.Name] = true
		}
	}

	listed := map[string]bool{}
	for name := range testOnlyEngineMethods {
		listed[name] = true
	}

	require.Equal(t, listed, declared, "the accessors of %s and the keys of testOnlyEngineMethods", accessorsFile)
}

// The control of TestNoProductionCodeUsesTheEngineAccessors: it finds the uses of a fixture that makes
// them, in every shape, and nothing in one that only locks as it should.
func TestAccessorGuardCatchesAViolation(t *testing.T) {
	cases := []struct {
		path string
		want int
		why  string
	}{
		{"testdata/accessors/violation.go", 10, "the four accessors called on c.engine, then a local variable, " +
			"a parameter, a method value, a defer, a parenthesized receiver and a getter"},
		{"testdata/accessors/frontend_violation.go", 2, "a receiver of package frontend that is not named e"},
		{"testdata/accessors/clean.go", 0, "a mutex named mu, however it is locked, including through " +
			"parentheses, is not the engine's"},
	}

	for _, tc := range cases {
		got := accessorUses(t, tc.path)

		require.Len(t, got, tc.want, "%s: %s: %v", tc.path, tc.why, got)
	}

	got := accessorUses(t, "testdata/accessors/violation.go")

	for name := range testOnlyEngineMethods {
		var n int

		for _, s := range got {
			if strings.HasSuffix(s, " "+name) {
				n++
			}
		}

		require.NotZero(t, n, "a use of %s is found", name)
	}
}

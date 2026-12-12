package importguard

import (
	"go/ast"
	"go/parser"
	"go/token"
	"os"
	"path/filepath"
	"slices"
	"strconv"
	"strings"
	"testing"

	"github.com/stretchr/testify/require"
)

const sdkmapPath = "github.com/truora/minidyn/internal/sdkmap"

// parseDir parses the production files of the package in dir: test files do not count.
func parseDir(t *testing.T, dir string) []*ast.File {
	t.Helper()

	entries, err := os.ReadDir(dir)
	require.NoError(t, err)

	fset := token.NewFileSet()

	var files []*ast.File

	for _, e := range entries {
		name := e.Name()
		if e.IsDir() || !strings.HasSuffix(name, ".go") || strings.HasSuffix(name, "_test.go") {
			continue
		}

		f, err := parser.ParseFile(fset, filepath.Join(dir, name), nil, parser.SkipObjectResolution)
		require.NoError(t, err)

		files = append(files, f)
	}

	require.NotEmpty(t, files, dir)

	return files
}

// exportedFuncs are the exported top-level functions of the sdkmap package.
func exportedFuncs(files []*ast.File) map[string]bool {
	out := map[string]bool{}

	for _, f := range files {
		for _, d := range f.Decls {
			if fd, ok := d.(*ast.FuncDecl); ok && fd.Recv == nil && fd.Name.IsExported() {
				out[fd.Name.Name] = true
			}
		}
	}

	return out
}

// internalCalls maps each top-level function of sdkmap to the top-level functions of sdkmap its
// body mentions (a call, or a function passed as a value).
func internalCalls(files []*ast.File) map[string]map[string]bool {
	var decls []*ast.FuncDecl

	declared := map[string]bool{}

	for _, f := range files {
		for _, d := range f.Decls {
			if fd, ok := d.(*ast.FuncDecl); ok && fd.Recv == nil {
				decls = append(decls, fd)
				declared[fd.Name.Name] = true
			}
		}
	}

	out := map[string]map[string]bool{}

	for _, fd := range decls {
		out[fd.Name.Name] = mentions(fd, declared)
	}

	return out
}

// mentions are the names of declared that the body of fd refers to, other than fd itself.
func mentions(fd *ast.FuncDecl, declared map[string]bool) map[string]bool {
	out := map[string]bool{}

	if fd.Body == nil {
		return out
	}

	ast.Inspect(fd.Body, func(n ast.Node) bool {
		if id, ok := n.(*ast.Ident); ok && declared[id.Name] && id.Name != fd.Name.Name {
			out[id.Name] = true
		}

		return true
	})

	return out
}

// importName is the name the file imports internal/sdkmap under, or "" if it does not.
func importName(f *ast.File) string {
	for _, imp := range f.Imports {
		p, err := strconv.Unquote(imp.Path.Value)
		if err != nil || p != sdkmapPath {
			continue
		}

		if imp.Name != nil {
			return imp.Name.Name
		}

		return "sdkmap"
	}

	return ""
}

// sdkmapCalls are the sdkmap functions that the files call as sdkmap.Name, by the name the files
// import the package under.
func sdkmapCalls(files []*ast.File, funcs map[string]bool) map[string]bool {
	out := map[string]bool{}

	for _, f := range files {
		local := importName(f)
		if local == "" {
			continue
		}

		ast.Inspect(f, func(n ast.Node) bool {
			sel, ok := n.(*ast.SelectorExpr)
			if !ok {
				return true
			}

			if id, ok := sel.X.(*ast.Ident); ok && id.Name == local && funcs[sel.Sel.Name] {
				out[sel.Sel.Name] = true
			}

			return true
		})
	}

	return out
}

// reachable is the set of functions the roots call, directly or through the functions of calls.
func reachable(roots map[string]bool, calls map[string]map[string]bool) map[string]bool {
	seen := map[string]bool{}
	queue := make([]string, 0, len(roots))

	for r := range roots {
		queue = append(queue, r)
	}

	for len(queue) > 0 {
		fn := queue[0]
		queue = queue[1:]

		if seen[fn] {
			continue
		}

		seen[fn] = true

		for callee := range calls[fn] {
			queue = append(queue, callee)
		}
	}

	return seen
}

// unsharedCalls lists the exported sdkmap functions that the production code of the second front
// end calls and that the production code of the first does not, directly or through other sdkmap
// functions.
func unsharedCalls(sdkmapFiles, serverFiles, clientFiles []*ast.File) []string {
	funcs := exportedFuncs(sdkmapFiles)
	serverReach := reachable(sdkmapCalls(serverFiles, funcs), internalCalls(sdkmapFiles))

	var out []string

	for fn := range sdkmapCalls(clientFiles, funcs) {
		if !serverReach[fn] {
			out = append(out, fn)
		}
	}

	slices.Sort(out)

	return out
}

// Code in internal/sdkmap is a surface package of tools/parity-surface: a field it sets or reads
// counts as set or read by server. That is only true while server calls everything aws-v2/client
// calls there, so a function only aws-v2/client uses belongs in aws-v2/client.
func TestAWSV2CallsNothingInSDKMapThatServerDoesNot(t *testing.T) {
	got := unsharedCalls(
		parseDir(t, repoRoot+"/internal/sdkmap"),
		parseDir(t, repoRoot+"/server"),
		parseDir(t, repoRoot+"/aws-v2/client"),
	)

	require.Empty(t, got, "aws-v2/client calls these internal/sdkmap functions, which server never calls")
}

func writeFiles(t *testing.T, files map[string]string) string {
	t.Helper()

	dir := t.TempDir()

	for name, src := range files {
		require.NoError(t, os.WriteFile(filepath.Join(dir, name), []byte(src), 0o600))
	}

	return dir
}

// The positive control of the check above: it reports a function only the client calls, follows
// calls inside sdkmap, and ignores test files and a different package under the same name.
func TestUnsharedCallsFindsWhatOnlyTheClientCalls(t *testing.T) {
	sdkmap := writeFiles(t, map[string]string{
		"a.go": `package sdkmap

func Shared() { helper() }
func helper() { Deep() }
func Deep()   {}
func OnlyClient() {}
func OnlyServerTest() {}
func Both() {}
`,
	})

	server := writeFiles(t, map[string]string{
		"s.go": `package server

import "github.com/truora/minidyn/internal/sdkmap"

func f() { sdkmap.Shared(); sdkmap.Both() }
`,
		"s_test.go": `package server

import "github.com/truora/minidyn/internal/sdkmap"

func g() { sdkmap.OnlyClient() }
`,
	})

	client := writeFiles(t, map[string]string{
		"c.go": `package client

import "github.com/truora/minidyn/internal/sdkmap"

func f() { sdkmap.Deep(); sdkmap.Both(); sdkmap.OnlyClient() }
`,
		"other.go": `package client

import sdkmap "example.com/other"

func h() { sdkmap.OnlyServerTest() }
`,
	})

	got := unsharedCalls(parseDir(t, sdkmap), parseDir(t, server), parseDir(t, client))

	require.Equal(t, []string{"OnlyClient"}, got,
		"Deep is reached through Shared, a test file of server does not count, another package named sdkmap is not ours")
}

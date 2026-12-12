package importguard

import (
	"go/ast"
	"go/parser"
	"go/token"
	"os"
	pathpkg "path"
	"path/filepath"
	"slices"
	"strconv"
	"strings"
	"testing"

	"github.com/stretchr/testify/require"
)

const (
	sdkmapPath   = "github.com/truora/minidyn/internal/sdkmap"
	frontendPath = "github.com/truora/minidyn/internal/frontend"
)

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

// exportedFuncs are the exported top-level functions of the package, and its exported methods: the
// names a front end can call.
func exportedFuncs(files []*ast.File) map[string]bool {
	out := map[string]bool{}

	for _, f := range files {
		for _, d := range f.Decls {
			if fd, ok := d.(*ast.FuncDecl); ok && fd.Name.IsExported() {
				out[fd.Name.Name] = true
			}
		}
	}

	return out
}

// internalCalls maps each top-level function and method of the package to the ones of the package
// its body mentions (a call, or a function passed as a value), by name.
func internalCalls(files []*ast.File) map[string]map[string]bool {
	var decls []*ast.FuncDecl

	declared := map[string]bool{}

	for _, f := range files {
		for _, d := range f.Decls {
			if fd, ok := d.(*ast.FuncDecl); ok {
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

// mentions are the names of declared that the body of fd refers to, other than fd itself. A name
// counts as a plain identifier, or as the selected name of its own receiver (r.name); the key of a
// struct literal (Key: v) and a field or method of any other value are not references.
func mentions(fd *ast.FuncDecl, declared map[string]bool) map[string]bool {
	out := map[string]bool{}

	if fd.Body == nil {
		return out
	}

	recv := receiverName(fd)

	// skipped are the identifiers that name a field, not a function. A parent is visited before
	// its children, so it marks them first.
	skipped := map[*ast.Ident]bool{}

	ast.Inspect(fd.Body, func(n ast.Node) bool {
		switch n := n.(type) {
		case *ast.KeyValueExpr:
			if key, ok := n.Key.(*ast.Ident); ok {
				skipped[key] = true
			}
		case *ast.SelectorExpr:
			if x, ok := n.X.(*ast.Ident); !ok || recv == "" || x.Name != recv {
				skipped[n.Sel] = true
			}
		case *ast.Ident:
			if !skipped[n] && declared[n.Name] && n.Name != fd.Name.Name {
				out[n.Name] = true
			}
		}

		return true
	})

	return out
}

// receiverName is the name of the receiver of fd, or "" when it has none or does not name it.
func receiverName(fd *ast.FuncDecl) string {
	if fd.Recv == nil || len(fd.Recv.List) == 0 || len(fd.Recv.List[0].Names) == 0 {
		return ""
	}

	return fd.Recv.List[0].Names[0].Name
}

// importName is the name the file imports the package at path under, or "" if it does not.
func importName(f *ast.File, path string) string {
	for _, imp := range f.Imports {
		p, err := strconv.Unquote(imp.Path.Value)
		if err != nil || p != path {
			continue
		}

		if imp.Name != nil {
			return imp.Name.Name
		}

		return pathpkg.Base(path)
	}

	return ""
}

// pkgCalls are the functions of funcs that the files call as pkg.Name, by the name the files import
// the package at path under, and, when field is not empty, as x.field.Name: a method of the value
// that a field of that name holds, which is how a front end calls its engine.
func pkgCalls(files []*ast.File, funcs map[string]bool, path, field string) map[string]bool {
	out := map[string]bool{}

	for _, f := range files {
		local := importName(f, path)
		if local == "" && field == "" {
			continue
		}

		ast.Inspect(f, func(n ast.Node) bool {
			if sel, ok := n.(*ast.SelectorExpr); ok && funcs[sel.Sel.Name] && reaches(sel.X, local, field) {
				out[sel.Sel.Name] = true
			}

			return true
		})
	}

	return out
}

// reaches reports whether x is the package imported as local, or a selector of the field that holds
// the engine; an empty name matches nothing.
func reaches(x ast.Expr, local, field string) bool {
	switch x := x.(type) {
	case *ast.Ident:
		return local != "" && x.Name == local
	case *ast.SelectorExpr:
		return field != "" && x.Sel.Name == field
	}

	return false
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

// unsharedCalls lists the exported functions (and methods) of the package at path, whose files are
// pkgFiles, that the production code of the second front end calls and that the production code of
// the first does not, directly or through other functions of the package. field is the name of the
// field that holds the engine, "" for a package without one.
func unsharedCalls(pkgFiles, serverFiles, clientFiles []*ast.File, path, field string) []string {
	funcs := exportedFuncs(pkgFiles)
	serverReach := reachable(pkgCalls(serverFiles, funcs, path, field), internalCalls(pkgFiles))

	var out []string

	for fn := range pkgCalls(clientFiles, funcs, path, field) {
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
		sdkmapPath, "",
	)

	require.Empty(t, got, "aws-v2/client calls these internal/sdkmap functions, which server never calls")
}

// orphans lists the exported sdkmap functions that the production code of the first front end does
// not reach, directly or through other sdkmap functions: code that nothing uses, or that only the
// second front end does.
func orphans(sdkmapFiles, serverFiles []*ast.File) []string {
	funcs := exportedFuncs(sdkmapFiles)
	serverReach := reachable(pkgCalls(serverFiles, funcs, sdkmapPath, ""), internalCalls(sdkmapFiles))

	var out []string

	for fn := range funcs {
		if !serverReach[fn] {
			out = append(out, fn)
		}
	}

	slices.Sort(out)

	return out
}

// The other half of the guard above: every exported function of internal/sdkmap is reached from
// server, so none is dead code and none is only for aws-v2/client.
func TestEverySDKMapFunctionIsReachableFromServer(t *testing.T) {
	got := orphans(parseDir(t, repoRoot+"/internal/sdkmap"), parseDir(t, repoRoot+"/server"))

	require.Empty(t, got, "these internal/sdkmap functions are exported and server never reaches them")
}

// The positive control of the check above: a function nobody calls is reported, one reached through
// another sdkmap function is not.
func TestOrphansFindsAnExportedFunctionServerDoesNotReach(t *testing.T) {
	sdkmap := writeFiles(t, map[string]string{
		"a.go": `package sdkmap

func Shared() { helper() }
func helper() { Deep() }
func Deep()   {}
func Unused() {}
`,
	})

	server := writeFiles(t, map[string]string{
		"s.go": `package server

import "github.com/truora/minidyn/internal/sdkmap"

func f() { sdkmap.Shared() }
`,
	})

	require.Equal(t, []string{"Unused"}, orphans(parseDir(t, sdkmap), parseDir(t, server)))
}

// awsOnlyEngineMethods are the methods of the engine that only aws-v2/client calls, each with the
// reason it is allowed: none of them sets or reads a field of an SDK type, which is what the
// invariant protects (they are the interpreter knobs, which server does not offer). A method that
// is not listed and that only aws-v2/client calls fails the test, and so does a listed one that
// server calls too, so the list cannot go stale.
var awsOnlyEngineMethods = map[string]string{
	"ActivateDebug":             "interpreter knob: sets a flag of the language interpreter",
	"ActivateNativeInterpreter": "interpreter knob: sets a flag of the tables",
	"SetNativeInterpreter":      "interpreter knob: assigns the interpreter of the tables",
	"Native":                    "interpreter knob: returns the native interpreter",
}

// The engine of internal/frontend is a surface package of tools/parity-surface too, so the same
// holds for it: what aws-v2/client calls of the engine, server calls as well, but for the knobs
// above.
func TestAWSV2CallsNothingInTheEngineThatServerDoesNot(t *testing.T) {
	got := unsharedCalls(
		parseDir(t, repoRoot+"/internal/frontend"),
		parseDir(t, repoRoot+"/server"),
		parseDir(t, repoRoot+"/aws-v2/client"),
		frontendPath, "engine",
	)

	var unlisted []string

	for _, fn := range got {
		if _, ok := awsOnlyEngineMethods[fn]; !ok {
			unlisted = append(unlisted, fn)
		}
	}

	require.Empty(t, unlisted, "aws-v2/client calls these internal/frontend functions, which server never calls")

	for fn := range awsOnlyEngineMethods {
		require.Contains(t, got, fn, "server calls %s now, or nobody does: remove it from the list", fn)
	}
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

	got := unsharedCalls(parseDir(t, sdkmap), parseDir(t, server), parseDir(t, client), sdkmapPath, "")

	require.Equal(t, []string{"OnlyClient"}, got,
		"Deep is reached through Shared, a test file of server does not count, another package named sdkmap is not ours")
}

// The call graph follows what a body calls, not what it names: a struct key or a field with the name
// of a function is no call, and a method call counts only through the receiver of the function.
func TestInternalCallsIgnoreStructKeysAndForeignSelectors(t *testing.T) {
	const src = `package p

type opts struct{ Scan int }

func Scan()   {}
func Plain()  {}
func Method() {}

func keyed(o other) {
	_ = opts{Scan: 1}
	_ = o.Scan
}

func called() { Plain() }

type eng struct{}

func (e *eng) viaReceiver() { e.Method() }
`

	f, err := parser.ParseFile(token.NewFileSet(), "p.go", src, parser.SkipObjectResolution)
	require.NoError(t, err)

	declared := map[string]bool{"Scan": true, "Plain": true, "Method": true}
	got := map[string]map[string]bool{}

	for _, d := range f.Decls {
		if fd, ok := d.(*ast.FuncDecl); ok {
			got[fd.Name.Name] = mentions(fd, declared)
		}
	}

	require.Empty(t, got["keyed"], "a struct key and a field of another value are not calls")
	require.Equal(t, map[string]bool{"Plain": true}, got["called"])
	require.Equal(t, map[string]bool{"Method": true}, got["viaReceiver"])
}

// The same control for an engine: the methods a front end calls through the field that holds it
// are found, and so is a method that another method of the engine calls.
func TestUnsharedCallsFindsTheEngineMethodsOnlyTheClientCalls(t *testing.T) {
	engine := writeFiles(t, map[string]string{
		"e.go": `package frontend

type Engine struct{}

func New() *Engine { return &Engine{} }
func (e *Engine) Shared() { e.helper() }
func (e *Engine) helper() { e.Deep() }
func (e *Engine) Deep()   {}
func (e *Engine) OnlyClient() {}
func (e *Engine) Both() {}
`,
	})

	server := writeFiles(t, map[string]string{
		"s.go": `package server

import "github.com/truora/minidyn/internal/frontend"

type Client struct{ engine *frontend.Engine }

func f() *Client { return &Client{engine: frontend.New()} }
func (c *Client) g() { c.engine.Shared(); c.engine.Both() }
`,
	})

	client := writeFiles(t, map[string]string{
		"c.go": `package client

type Client struct{ engine interface{ Deep(); Both(); OnlyClient() } }

func (c *Client) g() { c.engine.Deep(); c.engine.Both(); c.engine.OnlyClient() }
`,
	})

	got := unsharedCalls(parseDir(t, engine), parseDir(t, server), parseDir(t, client), frontendPath, "engine")

	require.Equal(t, []string{"OnlyClient"}, got,
		"Deep is reached through Shared, and the client reaches the engine through its engine field")
}

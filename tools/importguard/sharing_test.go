package importguard

import (
	"go/ast"
	"go/parser"
	"go/token"
	"maps"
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

// funcKey names a top-level function or a method of the package in the call graph. A package-level
// function is its plain name and a method is its name after a dot: a package can have a function
// and a method of the same name (internal/frontend has a type and a method named CreateTable), and
// they are different things.
func funcKey(fd *ast.FuncDecl) string {
	if fd.Recv != nil {
		return "." + fd.Name.Name
	}

	return fd.Name.Name
}

// displayName is the name of a key as a person reads it: the method name without its dot.
func displayName(key string) string { return strings.TrimPrefix(key, ".") }

// declaredFuncs are the keys of all the top-level functions and methods of the package.
func declaredFuncs(files []*ast.File) map[string]bool {
	out := map[string]bool{}

	for _, f := range files {
		for _, d := range f.Decls {
			if fd, ok := d.(*ast.FuncDecl); ok {
				out[funcKey(fd)] = true
			}
		}
	}

	return out
}

// exportedFuncs are the keys of the exported top-level functions of the package, and of the exported
// methods of its exported types: the names a front end can call.
func exportedFuncs(files []*ast.File) map[string]bool {
	out := map[string]bool{}

	for _, f := range files {
		for _, d := range f.Decls {
			if fd, ok := d.(*ast.FuncDecl); ok && fd.Name.IsExported() && receiverExported(fd) {
				out[funcKey(fd)] = true
			}
		}
	}

	return out
}

// receiverType is the identifier of the type that fd is a method of, "" for a function. The receiver of
// a method of a generic type is written T[P] or T[P, Q].
func receiverType(fd *ast.FuncDecl) *ast.Ident {
	if fd.Recv == nil || len(fd.Recv.List) == 0 {
		return nil
	}

	typ := fd.Recv.List[0].Type
	if star, ok := typ.(*ast.StarExpr); ok {
		typ = star.X
	}

	switch generic := typ.(type) {
	case *ast.IndexExpr:
		typ = generic.X
	case *ast.IndexListExpr:
		typ = generic.X
	}

	id, _ := typ.(*ast.Ident)

	return id
}

// receiverExported reports whether fd is a function, or a method of an exported type.
func receiverExported(fd *ast.FuncDecl) bool {
	if fd.Recv == nil || len(fd.Recv.List) == 0 {
		return true
	}

	id := receiverType(fd)

	return id != nil && id.IsExported()
}

// internalCalls maps the key of each top-level function and method of the package to the keys of
// the ones of the package its body mentions (a call, or a function passed as a value).
func internalCalls(files []*ast.File) map[string]map[string]bool {
	declared := declaredFuncs(files)
	out := map[string]map[string]bool{}

	for _, f := range files {
		for _, d := range f.Decls {
			if fd, ok := d.(*ast.FuncDecl); ok {
				out[funcKey(fd)] = mentions(fd, declared)
			}
		}
	}

	return out
}

// mentions are the keys of declared that the body of fd refers to, other than fd itself. A plain
// identifier refers to a package-level function, and the selected name of its own receiver (r.name)
// to a method; the key of a struct literal (Key: v), a type of the same name as a method, and a
// field or method of any other value are not references.
func mentions(fd *ast.FuncDecl, declared map[string]bool) map[string]bool {
	out := map[string]bool{}

	if fd.Body == nil {
		return out
	}

	recv := receiverName(fd)
	self := funcKey(fd)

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
			skipped[n.Sel] = true

			if x, ok := n.X.(*ast.Ident); ok && recv != "" && x.Name == recv && declared["."+n.Sel.Name] && "."+n.Sel.Name != self {
				out["."+n.Sel.Name] = true
			}
		case *ast.Ident:
			if !skipped[n] && declared[n.Name] && n.Name != self {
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

// pkgCalls are the keys of funcs that the files call: a package-level function as pkg.Name, by the
// name the files import the package at path under, and, when field is not empty, a method as
// x.field.Name: a method of the value that a field of that name holds, which is how a front end
// calls its engine. A package-level function is never matched by x.field.Name, nor a method by
// pkg.Name.
func pkgCalls(files []*ast.File, funcs map[string]bool, path, field string) map[string]bool {
	out := map[string]bool{}

	for _, f := range files {
		maps.Copy(out, callsIn(f, f, funcs, path, field))
	}

	return out
}

// callsIn is pkgCalls for the part of the file f that is node: only what node calls.
func callsIn(f *ast.File, node ast.Node, funcs map[string]bool, path, field string) map[string]bool {
	out := map[string]bool{}

	local := importName(f, path)
	if local == "" && field == "" {
		return out
	}

	ast.Inspect(node, func(n ast.Node) bool {
		if sel, ok := n.(*ast.SelectorExpr); ok {
			if key := calledKey(sel, funcs, local, field); key != "" {
				out[key] = true
			}
		}

		return true
	})

	return out
}

// calledKey is the key of the function of funcs that sel calls, or "" if it calls none: pkg.Name,
// where pkg is local, names a package-level function, and x.field.Name a method.
func calledKey(sel *ast.SelectorExpr, funcs map[string]bool, local, field string) string {
	switch x := sel.X.(type) {
	case *ast.Ident:
		if local != "" && x.Name == local && funcs[sel.Sel.Name] {
			return sel.Sel.Name
		}
	case *ast.SelectorExpr:
		if field != "" && x.Sel.Name == field && funcs["."+sel.Sel.Name] {
			return "." + sel.Sel.Name
		}
	}

	return ""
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
			out = append(out, displayName(fn))
		}
	}

	slices.Sort(out)

	return out
}

// engineTypeUses lists the places of the files where the type frontend.Engine, by the name the files
// import internal/frontend under, appears other than as the type of a struct field named engine.
// The guards below see a call of the engine only as x.engine.Name, so an engine passed around as a
// parameter, a variable or a field of another name would hide its calls from them.
func engineTypeUses(files []*ast.File) []string {
	var out []string

	for _, f := range files {
		local := importName(f, frontendPath)
		if local == "" {
			continue
		}

		if local == "." {
			out = append(out, "a dot import in "+f.Name.Name)

			continue
		}

		allowed := engineFields(f, local)

		for _, d := range f.Decls {
			label := "a declaration of " + f.Name.Name
			if fd, ok := d.(*ast.FuncDecl); ok {
				label = fd.Name.Name
			}

			ast.Inspect(d, func(n ast.Node) bool {
				if sel, ok := n.(*ast.SelectorExpr); ok && isEngineType(sel, local) != nil && !allowed[sel] {
					out = append(out, label)
				}

				return true
			})
		}
	}

	slices.Sort(out)

	return out
}

// isEngineType returns e as the selector local.Engine, or nil if it is not one; a pointer to it
// counts as it.
func isEngineType(e ast.Expr, local string) *ast.SelectorExpr {
	if star, ok := e.(*ast.StarExpr); ok {
		e = star.X
	}

	sel, ok := e.(*ast.SelectorExpr)
	if !ok || sel.Sel.Name != "Engine" {
		return nil
	}

	if x, ok := sel.X.(*ast.Ident); !ok || x.Name != local {
		return nil
	}

	return sel
}

// engineFields are the selectors local.Engine that are the type of a struct field named engine, the
// one place the engine may be held.
func engineFields(f *ast.File, local string) map[*ast.SelectorExpr]bool {
	allowed := map[*ast.SelectorExpr]bool{}

	ast.Inspect(f, func(n ast.Node) bool {
		st, ok := n.(*ast.StructType)
		if !ok {
			return true
		}

		for _, field := range st.Fields.List {
			if sel := isEngineType(field.Type, local); sel != nil && len(field.Names) == 1 && field.Names[0].Name == "engine" {
				allowed[sel] = true
			}
		}

		return true
	})

	return allowed
}

// engineFieldEscapes lists the functions of the files where a field named engine is read other than
// to select a method of it (x.engine.Name): assigned to a variable, passed as an argument or
// returned. Such a copy needs no mention of frontend.Engine, so engineTypeUses cannot see it, and
// the calls made through it would be hidden from the guards below.
func engineFieldEscapes(files []*ast.File) []string {
	var out []string

	// every file: one that does not import internal/frontend can still read the field
	for _, f := range files {
		for _, d := range f.Decls {
			fd, ok := d.(*ast.FuncDecl)
			if !ok || fd.Body == nil {
				continue
			}

			if escapes(fd.Body) {
				out = append(out, fd.Name.Name)
			}
		}
	}

	slices.Sort(out)

	return out
}

// engineNewEscapes lists the functions of the files where the result of frontend.New is anything
// but the value of an engine key of a composite literal or the right side of an assignment to a
// field named engine: an engine kept in a variable, or used directly, names neither the field nor
// the type, so neither guard above would see the calls made on it.
func engineNewEscapes(files []*ast.File) []string {
	var out []string

	for _, f := range files {
		local := importName(f, frontendPath)
		if local == "" || local == "." {
			continue
		}

		for _, d := range f.Decls {
			fd, ok := d.(*ast.FuncDecl)
			if ok && fd.Body != nil && newEscapes(fd.Body, local) {
				out = append(out, fd.Name.Name)
			}
		}
	}

	slices.Sort(out)

	return out
}

// newEscapes reports whether body calls local.New other than to store the result in a field named
// engine.
func newEscapes(body *ast.BlockStmt, local string) bool {
	stored := map[ast.Node]bool{}
	found := false

	ast.Inspect(body, func(n ast.Node) bool {
		switch n := n.(type) {
		case *ast.KeyValueExpr:
			if key, ok := n.Key.(*ast.Ident); ok && key.Name == "engine" {
				stored[n.Value] = true
			}
		case *ast.AssignStmt:
			for i, lhs := range n.Lhs {
				if sel, ok := lhs.(*ast.SelectorExpr); ok && sel.Sel.Name == "engine" && i < len(n.Rhs) {
					stored[n.Rhs[i]] = true
				}
			}
		case *ast.CallExpr:
			if isPkgFunc(n.Fun, local, "New") && !stored[n] {
				found = true
			}
		}

		return true
	})

	return found
}

// isPkgFunc reports whether fun is local.name.
func isPkgFunc(fun ast.Expr, local, name string) bool {
	sel, ok := fun.(*ast.SelectorExpr)
	if !ok || sel.Sel.Name != name {
		return false
	}

	x, ok := sel.X.(*ast.Ident)

	return ok && x.Name == local
}

// escapes reports whether body reads a field named engine other than as x.engine.Name.
func escapes(body *ast.BlockStmt) bool {
	// selected are the x.engine selectors that a method is selected from. A parent is visited before
	// its children, so it marks them first.
	selected := map[ast.Node]bool{}
	found := false

	ast.Inspect(body, func(n ast.Node) bool {
		// setting the field (x.engine = New(...)) is not a copy of it
		if assign, ok := n.(*ast.AssignStmt); ok {
			for _, lhs := range assign.Lhs {
				selected[lhs] = true
			}
		}

		sel, ok := n.(*ast.SelectorExpr)
		if !ok {
			return true
		}

		if inner, ok := sel.X.(*ast.SelectorExpr); ok && inner.Sel.Name == "engine" {
			selected[inner] = true
		}

		if sel.Sel.Name == "engine" && !selected[sel] {
			found = true
		}

		return true
	})

	return found
}

// A front end holds the engine in a field named engine and nowhere else, and only selects methods
// from it: that is the only way the guards of this file see its calls.
func TestFrontEndsHoldTheEngineOnlyInTheEngineField(t *testing.T) {
	for _, dir := range []string{"/server", "/aws-v2/client"} {
		files := parseDir(t, repoRoot+dir)

		require.Empty(t, engineTypeUses(files), "%s uses frontend.Engine other than as the type of its engine field", dir)
		require.Empty(t, engineFieldEscapes(files), "%s copies its engine field instead of calling a method of it", dir)
		require.Empty(t, engineNewEscapes(files), "%s keeps an engine from frontend.New outside its engine field", dir)
	}
}

// The control of engineFieldEscapes: setting the field, a method call and a method value through it
// pass, and a copy to a variable, an argument and a return value are reported, also in a file that
// does not import internal/frontend, which can still read the field.
func TestEngineFieldEscapesFindsACopyOfTheEngine(t *testing.T) {
	dir := writeFiles(t, map[string]string{
		"c.go": `package server

import "github.com/truora/minidyn/internal/frontend"

type Client struct {
	engine *frontend.Engine
}

func (c *Client) set()   { c.engine = frontend.New(frontend.Options{}) }
func (c *Client) call()  { c.engine.Reset() }
func (c *Client) value() { f := c.engine.Reset; f() }
func (c *Client) local() { e := c.engine; e.Reset() }
func (c *Client) arg()   { helper(c.engine) }
func (c *Client) ret() any { return c.engine }

func helper(any) {}
`,
		"other.go": `package server

func (c *Client) noImport() { e := c.engine; e.Reset() }
`,
	})

	require.Equal(t, []string{"arg", "local", "noImport", "ret"}, engineFieldEscapes(parseDir(t, dir)))
}

// The control of engineNewEscapes: the result of frontend.New set as the engine key of a literal or
// assigned to an engine field passes, and one kept in a variable or used directly is reported.
func TestEngineNewEscapesFindsAnEngineOutsideTheField(t *testing.T) {
	dir := writeFiles(t, map[string]string{
		"c.go": `package server

import "github.com/truora/minidyn/internal/frontend"

type Client struct {
	engine *frontend.Engine
}

func NewClient() *Client        { return &Client{engine: frontend.New(frontend.Options{})} }
func (c *Client) set()          { c.engine = frontend.New(frontend.Options{}) }
func (c *Client) local()        { e := frontend.New(frontend.Options{}); e.Reset() }
func (c *Client) chained()      { frontend.New(frontend.Options{}).Reset() }
`,
	})

	require.Equal(t, []string{"chained", "local"}, engineNewEscapes(parseDir(t, dir)))
}

// A dot import of internal/frontend would name the engine without its package, out of sight of the
// guards, so it is reported.
func TestEngineTypeUsesReportsADotImport(t *testing.T) {
	dir := writeFiles(t, map[string]string{
		"c.go": `package server

import . "github.com/truora/minidyn/internal/frontend"

type Client struct {
	engine *Engine
}
`,
	})

	require.Equal(t, []string{"a dot import in server"}, engineTypeUses(parseDir(t, dir)))
}

// The control of the check above: the field named engine passes, and a parameter, a variable, a
// field of another name and a pointer to the engine are reported. A package that is not
// internal/frontend and has an Engine of its own is not.
func TestEngineTypeUsesFindsAnEngineOutsideTheEngineField(t *testing.T) {
	dir := writeFiles(t, map[string]string{
		"ok.go": `package server

import "github.com/truora/minidyn/internal/frontend"

type Client struct {
	engine *frontend.Engine
}
`,
		"bad.go": `package server

import "github.com/truora/minidyn/internal/frontend"

type Other struct {
	eng  *frontend.Engine
	a, b frontend.Engine
}

func param(e *frontend.Engine) {}

func local() { var e frontend.Engine; _ = e }
`,
		"other.go": `package server

import frontend "example.com/other"

func h(e *frontend.Engine) {}
`,
	})

	require.Equal(t,
		[]string{"a declaration of server", "a declaration of server", "local", "param"},
		engineTypeUses(parseDir(t, dir)),
		"the field eng, the field group a and b, the variable of local and the parameter of param",
	)
}

// Code in internal/sdkmap is a surface package of tools/parity-surface: a field it sets or reads
// counts as set or read by server. That is only true while server calls everything aws-v2/client
// calls there, so a function only aws-v2/client uses belongs in aws-v2/client. The engine of
// internal/frontend runs for server as it does for aws-v2/client, so what the engine functions that
// server reaches call of internal/sdkmap (the error mappers, since the operations moved into it)
// counts as called by server (serverReachOfSDKMap).
// That relies on TestAWSV2CallsNothingInTheEngineThatServerDoesNot, which bounds the calls that only
// aws-v2/client makes of the engine to the four interpreter knobs listed in awsOnlyEngineMethods.
func TestAWSV2CallsNothingInSDKMapThatServerDoesNot(t *testing.T) {
	sdkmapFiles := parseDir(t, repoRoot+"/internal/sdkmap")
	reach := serverReachOfSDKMap(sdkmapFiles, parseDir(t, repoRoot+"/server"), parseDir(t, repoRoot+"/internal/frontend"))

	var got []string

	for fn := range pkgCalls(parseDir(t, repoRoot+"/aws-v2/client"), exportedFuncs(sdkmapFiles), sdkmapPath, "") {
		if !reach[fn] {
			got = append(got, displayName(fn))
		}
	}

	slices.Sort(got)

	require.Empty(t, got, "aws-v2/client calls these internal/sdkmap functions, which server never calls")
}

// serverReachOfSDKMap are the exported functions of internal/sdkmap that server reaches: the ones its
// production files call, those that the functions of internal/frontend reached from server call (the
// engine methods server calls, and what they call in turn), and what each of those calls inside
// sdkmap. An engine function that server never reaches does not count: its sdkmap calls are as dead
// as the function.
func serverReachOfSDKMap(sdkmapFiles, serverFiles, frontendFiles []*ast.File) map[string]bool {
	sdkmapFuncs := exportedFuncs(sdkmapFiles)
	roots := pkgCalls(serverFiles, sdkmapFuncs, sdkmapPath, "")
	reached := engineReach(serverFiles, frontendFiles)

	for _, f := range frontendFiles {
		for _, d := range f.Decls {
			if fd, ok := d.(*ast.FuncDecl); ok && reached[typedKey(fd)] {
				maps.Copy(roots, callsIn(f, fd, sdkmapFuncs, sdkmapPath, ""))
			}
		}
	}

	return reachable(roots, internalCalls(sdkmapFiles))
}

// typedKey names a function by its name and a method by its receiver type and name (Engine.Run), so
// that two methods of one name on different types are two functions.
func typedKey(fd *ast.FuncDecl) string {
	if id := receiverType(fd); id != nil {
		return id.Name + "." + fd.Name.Name
	}

	return fd.Name.Name
}

// engineReach are the typed keys of the functions and methods of internal/frontend that server
// reaches: the methods of Engine it calls as x.engine.Name, the functions of the package it calls as
// frontend.Name, and what they call. A method calls a
// method of its own receiver (r.name), so of its own type. A method of an unexported type is not
// called by name (core's walk calls the methods of transactRun through an interface), so the methods
// of such a type count as reached once a reached function builds a value of it (&transactRun{...}).
// It follows names, not types: a call through a field (r.e.name) or a value built other than by a
// composite literal is not followed, which can only make the guards fail, never pass.
func engineReach(serverFiles, frontendFiles []*ast.File) map[string]bool {
	decls, edges, methodsOf := typedGraph(frontendFiles)

	var queue []string

	for name := range pkgCalls(serverFiles, exportedFuncs(frontendFiles), frontendPath, "engine") {
		// a method server calls is one of Engine (x.engine.Name), a function one of the package (frontend.Name)
		if method, ok := strings.CutPrefix(name, "."); ok {
			name = "Engine." + method
		}

		queue = append(queue, name)
	}

	reached := map[string]bool{}

	for len(queue) > 0 {
		key := queue[0]
		queue = queue[1:]

		fd, ok := decls[key]
		if !ok || reached[key] {
			continue
		}

		reached[key] = true

		queue = append(queue, edges[key]...)

		for _, typ := range builtTypes(fd) {
			queue = append(queue, methodsOf[typ]...)
		}
	}

	return reached
}

// typedGraph indexes the functions and methods of the files by typed key, with the typed keys each
// one mentions and the typed keys of the methods of each type.
func typedGraph(files []*ast.File) (decls map[string]*ast.FuncDecl, edges, methodsOf map[string][]string) {
	decls, edges, methodsOf = map[string]*ast.FuncDecl{}, map[string][]string{}, map[string][]string{}
	declared := declaredFuncs(files)

	for _, f := range files {
		for _, d := range f.Decls {
			if fd, ok := d.(*ast.FuncDecl); ok {
				decls[typedKey(fd)] = fd

				if id := receiverType(fd); id != nil {
					methodsOf[id.Name] = append(methodsOf[id.Name], typedKey(fd))
				}
			}
		}
	}

	for key, fd := range decls {
		edges[key] = typedMentions(fd, declared)
	}

	return decls, edges, methodsOf
}

// typedMentions are the typed keys of the functions and methods fd mentions. mentions counts a method
// only as r.name of fd's own receiver, so the method is one of fd's own type.
func typedMentions(fd *ast.FuncDecl, declared map[string]bool) []string {
	var out []string

	for m := range mentions(fd, declared) {
		name, ok := strings.CutPrefix(m, ".")
		if !ok {
			out = append(out, m)
		} else if id := receiverType(fd); id != nil {
			out = append(out, id.Name+"."+name)
		}
	}

	return out
}

// builtTypes are the names of the types fd builds a value of with a composite literal (T{...} or
// &T{...}).
func builtTypes(fd *ast.FuncDecl) []string {
	var out []string

	if fd.Body == nil {
		return out
	}

	ast.Inspect(fd.Body, func(n ast.Node) bool {
		if lit, ok := n.(*ast.CompositeLit); ok {
			if id, ok := lit.Type.(*ast.Ident); ok {
				out = append(out, id.Name)
			}
		}

		return true
	})

	return out
}

// orphans lists the exported functions (and methods) of the package at path, whose files are
// pkgFiles, that the production code of the first front end does not reach, directly or through
// other functions of the package: code that nothing uses, or that only the second front end does.
// field is the name of the field that holds the engine, "" for a package without one.
func orphans(pkgFiles, serverFiles []*ast.File, path, field string) []string {
	funcs := exportedFuncs(pkgFiles)
	serverReach := reachable(pkgCalls(serverFiles, funcs, path, field), internalCalls(pkgFiles))

	var out []string

	for fn := range funcs {
		if !serverReach[fn] {
			out = append(out, displayName(fn))
		}
	}

	slices.Sort(out)

	return out
}

// notCalledFromOutside lists the exported functions of pkgFiles that no file of callers calls
// directly as pkg.Name: one that is reached only from inside the package, or only from tests, does
// not need to be exported.
func notCalledFromOutside(pkgFiles, callers []*ast.File, path string) []string {
	funcs := exportedFuncs(pkgFiles)
	called := pkgCalls(callers, funcs, path, "")

	var out []string

	for fn := range funcs {
		if !called[fn] {
			out = append(out, fn)
		}
	}

	slices.Sort(out)

	return out
}

// Every exported function of internal/sdkmap is called directly by the production code of a front
// end or of the engine, so the package exports nothing only its own tests need (those go through
// export_test.go).
func TestEverySDKMapExportIsCalledFromOutside(t *testing.T) {
	got := notCalledFromOutside(
		parseDir(t, repoRoot+"/internal/sdkmap"),
		slices.Concat(
			parseDir(t, repoRoot+"/server"),
			parseDir(t, repoRoot+"/aws-v2/client"),
			parseDir(t, repoRoot+"/internal/frontend"),
		),
		sdkmapPath,
	)

	require.Empty(t, got, "these internal/sdkmap functions are exported, and no other package calls them")
}

// The positive control of the check above: a function only another sdkmap function calls is
// reported, as is one only a test file calls.
func TestNotCalledFromOutsideFindsAnExportOnlyThePackageUses(t *testing.T) {
	sdkmap := writeFiles(t, map[string]string{
		"a.go": `package sdkmap

func Called() { Inner() }
func Inner()  {}
func TestOnly() {}
`,
	})

	server := writeFiles(t, map[string]string{
		"s.go": `package server

import "github.com/truora/minidyn/internal/sdkmap"

func f() { sdkmap.Called() }
`,
		"s_test.go": `package server

import "github.com/truora/minidyn/internal/sdkmap"

func g() { sdkmap.TestOnly() }
`,
	})

	require.Equal(t, []string{"Inner", "TestOnly"},
		notCalledFromOutside(parseDir(t, sdkmap), parseDir(t, server), sdkmapPath))
}

// An exported method of an unexported type, such as one that satisfies an interface of core, is
// not a name a front end can call, so it is not one of the package's exports. A generic type is
// told by its name, whatever its type parameters: a method of Cache[K, V] is a method of an
// exported type and one of run[T] is not.
func TestExportedFuncsLeavesOutMethodsOfUnexportedTypes(t *testing.T) {
	dir := writeFiles(t, map[string]string{
		"a.go": `package frontend

type Engine struct{}
type run struct{}
type Cache[K comparable, V any] struct{}
type pool[T any] struct{}

func New() *Engine                    { return nil }
func (e *Engine) Reset()              {}
func (r *run) Apply()                 {}
func (r run) Target()                 {}
func (c *Cache[K, V]) Get()           {}
func (c Cache[K, V]) Len()            {}
func (p *pool[T]) Take()              {}
func (p pool[T]) Size()               {}
func (e *Engine) unexported()         {}
`,
	})

	require.Equal(t, map[string]bool{"New": true, ".Reset": true, ".Get": true, ".Len": true}, exportedFuncs(parseDir(t, dir)))
}

// The other half of the guard above: every exported function of internal/sdkmap is reached from
// server, directly or through the engine of internal/frontend that server runs, so none is dead
// code and none is only for aws-v2/client.
func TestEverySDKMapFunctionIsReachableFromServer(t *testing.T) {
	sdkmapFiles := parseDir(t, repoRoot+"/internal/sdkmap")
	reach := serverReachOfSDKMap(sdkmapFiles, parseDir(t, repoRoot+"/server"), parseDir(t, repoRoot+"/internal/frontend"))

	var got []string

	for fn := range exportedFuncs(sdkmapFiles) {
		if !reach[fn] {
			got = append(got, displayName(fn))
		}
	}

	slices.Sort(got)

	require.Empty(t, got, "these internal/sdkmap functions are exported and server never reaches them")
}

// The positive control of serverReachOfSDKMap: what server calls, what an engine method that server
// calls calls (and what that calls inside sdkmap), and nothing an engine method server never calls
// reaches: a function only a dead engine method uses is dead too, and so is one only a method of
// another type uses, though that method has the name of a reached one.
func TestServerReachOfSDKMapFollowsOnlyTheEngineServerReaches(t *testing.T) {
	sdkmap := writeFiles(t, map[string]string{
		"a.go": `package sdkmap

func Direct()      {}
func ViaEngine()   { Deep() }
func Deep()        {}
func ViaDeadOne()  { DeepOfDead() }
func DeepOfDead()  {}
func ViaHelper()   {}
func ViaRunner()   {}
func ViaDeadRunner() {}
func ViaCollision() {}
func ViaCollisionWalk() {}
func ViaCoincidence() {}
func ViaPkgFunc() {}
`,
	})

	frontend := writeFiles(t, map[string]string{
		"e.go": `package frontend

import "github.com/truora/minidyn/internal/sdkmap"

type Engine struct{}

func (e *Engine) Run()    { e.helper(); sdkmap.ViaEngine(); _ = &runner{}; pending := 1; _ = pending }
func (e *Engine) helper() { sdkmap.ViaHelper() }

func New() { sdkmap.ViaPkgFunc() }
func (e *Engine) Dead()   { sdkmap.ViaDeadOne(); _ = &deadRunner{} }

type runner struct{}
type deadRunner struct{}

func (r *runner) Apply()     { sdkmap.ViaRunner() }
func (r *deadRunner) Walk()  { sdkmap.ViaDeadRunner() }

// dead has a method named as Engine.Run, and pending is the name of a variable of Run: neither makes
// its methods reached.
type dead struct{}
type pending struct{}

func (d *dead) Run()     { sdkmap.ViaCollision() }
func (d *dead) Walk()    { sdkmap.ViaCollisionWalk() }
func (p *pending) Go()   { sdkmap.ViaCoincidence() }
`,
	})

	server := writeFiles(t, map[string]string{
		"s.go": `package server

import (
	"github.com/truora/minidyn/internal/frontend"
	"github.com/truora/minidyn/internal/sdkmap"
)

func f()             { sdkmap.Direct() }
func (c *Client) g() { c.engine.Run(); frontend.New() }
`,
	})

	got := serverReachOfSDKMap(parseDir(t, sdkmap), parseDir(t, server), parseDir(t, frontend))

	require.Equal(t, map[string]bool{"Direct": true, "ViaEngine": true, "Deep": true, "ViaHelper": true, "ViaRunner": true, "ViaPkgFunc": true}, got,
		"Dead is never called by server, so what it and its runner call (ViaDeadOne, DeepOfDead, ViaDeadRunner) are not reached; "+
			"the methods of the runner that Run builds are, as the engine calls them through an interface; a method of "+
			"another type named as Run (ViaCollision, ViaCollisionWalk) and a type named as a variable (ViaCoincidence) are not")
}

// The positive control of orphans, which the engine guards use: a function nobody calls is reported,
// one reached through another function of the package is not.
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

	require.Equal(t, []string{"Unused"}, orphans(parseDir(t, sdkmap), parseDir(t, server), sdkmapPath, ""))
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

// unexpectedOrphans compares the orphans with the allowlists: unlisted are the orphans that no list
// allows, stale the allowed names that are not orphans, because the code reaches them now or the
// package no longer has them.
func unexpectedOrphans(got []string, allowed ...map[string]string) (unlisted, stale []string) {
	for _, fn := range got {
		listed := false

		for _, list := range allowed {
			if _, ok := list[fn]; ok {
				listed = true
			}
		}

		if !listed {
			unlisted = append(unlisted, fn)
		}
	}

	for _, list := range allowed {
		for fn := range list {
			if !slices.Contains(got, fn) {
				stale = append(stale, fn)
			}
		}
	}

	slices.Sort(stale)

	return unlisted, stale
}

// Every exported function and method of internal/frontend is reachable from server, but for the
// interpreter knobs that only aws-v2/client uses.
func TestEveryEngineFunctionIsReachableFromServer(t *testing.T) {
	got := orphans(parseDir(t, repoRoot+"/internal/frontend"), parseDir(t, repoRoot+"/server"), frontendPath, "engine")

	unlisted, stale := unexpectedOrphans(got, awsOnlyEngineMethods)

	require.Empty(t, unlisted, "these internal/frontend functions are exported and server never reaches them")
	require.Empty(t, stale, "server reaches these now, or the engine no longer has them: remove them from the lists")
}

// The control of the check above, on a synthetic engine: a method nobody calls is reported, one that
// server reaches through another method is not, and an allowed name that is reached, or that does
// not exist, is stale.
func TestEngineOrphansFindsUnreachedMethodsAndStaleAllowances(t *testing.T) {
	engine := writeFiles(t, map[string]string{
		"e.go": `package frontend

type Engine struct{}

func New() *Engine { return &Engine{} }
func (e *Engine) Shared() { e.helper() }
func (e *Engine) helper() { e.Deep() }
func (e *Engine) Deep()   {}
func (e *Engine) Unused() {}
func (e *Engine) Allowed() {}
func (e *Engine) Reached() {}
`,
	})

	server := writeFiles(t, map[string]string{
		"s.go": `package server

import "github.com/truora/minidyn/internal/frontend"

type Client struct{ engine *frontend.Engine }

func f() *Client { return &Client{engine: frontend.New()} }
func (c *Client) g() { c.engine.Shared(); c.engine.Reached() }
`,
	})

	got := orphans(parseDir(t, engine), parseDir(t, server), frontendPath, "engine")
	require.Equal(t, []string{"Allowed", "Unused"}, got)

	unlisted, stale := unexpectedOrphans(got, map[string]string{"Allowed": "r", "Reached": "r", "Gone": "r"})
	require.Equal(t, []string{"Unused"}, unlisted)
	require.Equal(t, []string{"Gone", "Reached"}, stale)
}

func writeFiles(t *testing.T, files map[string]string) string {
	t.Helper()

	dir := t.TempDir()

	for name, src := range files {
		require.NoError(t, os.WriteFile(filepath.Join(dir, name), []byte(src), 0o600))
	}

	return dir
}

// The positive control of unsharedCalls, which the engine guards use: it reports a function only the
// client calls, follows calls inside the package, and ignores test files and a different package under the same name.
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

type Create struct{}

func (e *eng) Create()      {}
func (e *eng) Method()      {}
func (e *eng) viaReceiver() { e.Method() }
func (e *eng) viaFunction() { Method() }
func (e *eng) viaType()     { _ = Create{} }
`

	f, err := parser.ParseFile(token.NewFileSet(), "p.go", src, parser.SkipObjectResolution)
	require.NoError(t, err)

	declared := declaredFuncs([]*ast.File{f})
	got := map[string]map[string]bool{}

	for _, d := range f.Decls {
		if fd, ok := d.(*ast.FuncDecl); ok {
			got[funcKey(fd)] = mentions(fd, declared)
		}
	}

	require.Empty(t, got["keyed"], "a struct key and a field of another value are not calls")
	require.Equal(t, map[string]bool{"Plain": true}, got["called"])
	require.Equal(t, map[string]bool{".Method": true}, got[".viaReceiver"], "e.Method is the method, not the function")
	require.Equal(t, map[string]bool{"Method": true}, got[".viaFunction"], "Method() is the function, not the method")
	require.Empty(t, got[".viaType"], "a type named like a method is no call of it")
}

// A package-level function and a method of the same name are different: pkg.Name matches only the
// function and x.engine.Name only the method, as internal/frontend, which has a type and a method
// named CreateTable and a method named GetItem, needs. Without the split the client's use of the type
// would count as a call of the method.
func TestPkgCallsKeepFunctionsAndMethodsApart(t *testing.T) {
	pkg := writeFiles(t, map[string]string{
		"e.go": `package frontend

type Engine struct{}

type CreateTable struct{}

func New() *Engine { return &Engine{} }
func (e *Engine) CreateTable(r *CreateTable) {}
func (e *Engine) New() {}
`,
	})

	server := writeFiles(t, map[string]string{
		"s.go": `package server

import "github.com/truora/minidyn/internal/frontend"

type Client struct{ engine *frontend.Engine }

func f() *Client { return &Client{engine: frontend.New()} }
func (c *Client) g() { c.engine.CreateTable(&frontend.CreateTable{}) }
`,
	})

	client := writeFiles(t, map[string]string{
		"c.go": `package client

import "github.com/truora/minidyn/internal/frontend"

type Client struct{ engine interface{ New() } }

func f() { _ = frontend.CreateTable{} }
func (c *Client) g() { c.engine.New() }
`,
	})

	files := parseDir(t, pkg)
	funcs := exportedFuncs(files)

	require.Equal(t, map[string]bool{"New": true, ".CreateTable": true, ".New": true}, funcs)
	require.Equal(t, map[string]bool{"New": true, ".CreateTable": true}, pkgCalls(parseDir(t, server), funcs, frontendPath, "engine"))
	require.Equal(t, map[string]bool{".New": true}, pkgCalls(parseDir(t, client), funcs, frontendPath, "engine"),
		"the type frontend.CreateTable is no call of the method, and c.engine.New is not the function New")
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

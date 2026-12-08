package language

import (
	"fmt"
	"slices"
	"strings"

	"github.com/truora/minidyn/types"
)

// PathKind discriminates segments in a DynamoDB document path.
type PathKind int

const (
	// PathKindMapKey is a map attribute name (top-level or nested).
	PathKindMapKey PathKind = iota
	// PathKindListIndex is a list index (0-based).
	PathKindListIndex
)

// PathElement is one step in a projection path (map key or list index).
type PathElement struct {
	Kind  PathKind
	Key   string
	Index int64
}

func resolvePathName(name string, env *Environment) string {
	if env == nil {
		return name
	}

	if alias, ok := env.Aliases[name]; ok {
		return alias
	}

	return name
}

// ExtractPath walks a path expression AST and returns document path segments (root-first),
// resolving expression attribute name placeholders using env.Aliases.
func ExtractPath(n Expression, env *Environment) ([]PathElement, error) {
	// The steps are read from the last to the root, which a loop does without a call per step (a
	// path of 2000 steps is valid, see #406). The error is the one that is nearest the root, as
	// the steps are checked root first.
	steps := 1
	base := n

	for {
		idx, ok := base.(*IndexExpression)
		if !ok {
			break
		}

		steps++
		base = idx.Left
	}

	root, ok := base.(*Identifier)
	if !ok {
		return nil, fmt.Errorf("projection path: unsupported expression %T", base)
	}

	path := make([]PathElement, steps)
	path[0] = PathElement{Kind: PathKindMapKey, Key: resolvePathName(root.Value, env)}

	var firstErr error

	for i, node := steps-1, n; i > 0; i-- {
		idx, _ := node.(*IndexExpression)

		var err error

		path[i], err = extractPathStep(idx, env)
		if err != nil {
			firstErr = err
		}

		node = idx.Left
	}

	if firstErr != nil {
		return nil, firstErr
	}

	return path, nil
}

// RootAttributes returns the top-level attribute each document path in the expressions starts
// at, once each and in order of first appearance, with expression attribute names resolved
// through aliases. Value placeholders and function names are not attributes. It only reads the
// tree, so it works before any item is read.
func RootAttributes(aliases map[string]string, exprs ...Expression) []string {
	return collectUniqueRoots(aliases, false, exprs)
}

// NestedRootAttributes returns the top-level attributes the expressions go into, with a map
// lookup ("a.b") or a list index ("a[0]"), once each and in order of first appearance. An
// attribute read both whole and nested counts. Like RootAttributes it only reads the tree.
func NestedRootAttributes(aliases map[string]string, exprs ...Expression) []string {
	return collectUniqueRoots(aliases, true, exprs)
}

func collectUniqueRoots(aliases map[string]string, nestedOnly bool, exprs []Expression) []string {
	var roots []string

	seen := map[string]bool{}

	for _, e := range exprs {
		collectRoots(e, aliases, false, func(name string, nested bool) {
			if (nested || !nestedOnly) && !seen[name] {
				seen[name] = true
				roots = append(roots, name)
			}
		})
	}

	return roots
}

// collectRoots calls visit with every attribute e reads. nested is true when the attribute is
// read through a map lookup or a list index.
func collectRoots(e Expression, aliases map[string]string, nested bool, visit func(name string, nested bool)) {
	// The walk does not recurse (see walkEntry): the depth of the expression does not grow the call
	// stack. Only the root of a path is an attribute of the item: the index of a step is a segment.
	var buf [walkStackSize]rootEntry

	stack := append(buf[:0], rootEntry{walkEntry: walkEntry{e: e}, nested: nested})

	for len(stack) > 0 {
		top := &stack[len(stack)-1]

		if id, ok := top.e.(*Identifier); ok && !strings.HasPrefix(id.Value, ":") {
			visit(resolvePathName(id.Value, &Environment{Aliases: aliases}), top.nested)
		}

		if child, ok := rootOperand(top.e, top.done); ok {
			_, isPath := top.e.(*IndexExpression)
			top.done++

			stack = append(stack, rootEntry{walkEntry: walkEntry{e: child}, nested: isPath})

			continue
		}

		stack = stack[:len(stack)-1]
	}
}

// rootEntry is a node of collectRoots, and whether it is the root of a path, which is nested when
// it has steps.
type rootEntry struct {
	walkEntry
	nested bool
}

// rootOperand is the i-th operand of e that can read an attribute: those of an operator or a call,
// and the path that a step is of, and not the step.
func rootOperand(e Expression, i int) (Expression, bool) {
	switch e.(type) {
	case *IndexExpression:
		if i > 0 {
			return nil, false
		}
	case *PrefixExpression, *InfixExpression, *BetweenExpression, *InExpression, *CallExpression:
	default:
		return nil, false
	}

	return operand(e, i)
}

// extractPathStep is the segment of a step of a path.
func extractPathStep(node *IndexExpression, env *Environment) (PathElement, error) {
	switch node.Type {
	case ObjectTypeMap:
		return mapKeySegment(node.Index, env)
	case ObjectTypeList:
		return listIndexSegment(node.Index)
	default:
		return PathElement{}, fmt.Errorf("projection path: unsupported index type")
	}
}

func mapKeySegment(indexExpr Expression, env *Environment) (PathElement, error) {
	keyIdent, ok := indexExpr.(*Identifier)
	if !ok {
		return PathElement{}, fmt.Errorf("projection path: map segment must be an identifier")
	}

	key := resolvePathName(keyIdent.Value, env)

	return PathElement{Kind: PathKindMapKey, Key: key}, nil
}

func listIndexSegment(indexExpr Expression) (PathElement, error) {
	idx, err := extractPathListIndex(indexExpr)
	if err != nil {
		return PathElement{}, err
	}

	return PathElement{Kind: PathKindListIndex, Index: idx}, nil
}

func extractPathListIndex(idxExpr Expression) (int64, error) {
	ident, ok := idxExpr.(*Identifier)
	if !ok {
		return 0, fmt.Errorf("projection path: list index must be an identifier")
	}

	idx, reason := listIndexLiteral(ident.Token.Literal)
	if reason != "" {
		return 0, fmt.Errorf("%s", newListIndexReadError(ident.Token.Literal, reason).Message)
	}

	return idx, nil
}

// LookupProjectedPath returns the value path resolves to in source, the read counterpart of
// SetProjectedPath. The first segment must be a map key.
func LookupProjectedPath(source map[string]*types.Item, path []PathElement) (*types.Item, bool) {
	if len(path) == 0 || path[0].Kind != PathKindMapKey {
		return nil, false
	}

	cur := source[path[0].Key]
	if cur == nil {
		return nil, false
	}

	for _, el := range path[1:] {
		switch {
		case el.Kind == PathKindMapKey && cur.M != nil:
			cur = cur.M[el.Key]
		case el.Kind == PathKindListIndex && el.Index >= 0 && el.Index < int64(len(cur.L)):
			cur = cur.L[el.Index]
		default:
			return nil, false
		}

		if cur == nil {
			return nil, false
		}
	}

	return cur, true
}

// SetProjectedPath writes val into target following path, creating nested M and L containers as needed.
// The first segment must be a map key (DynamoDB top-level attributes are maps).
//
// A list index past the end of a list pads it with nil holes for the elements the projection
// does not select. SetProjectedPath returns the list items it padded; pass them to
// CompactPaddedLists once every path is set.
func SetProjectedPath(target map[string]*types.Item, path []PathElement, val types.Item) []*types.Item {
	if len(path) == 0 {
		return nil
	}

	if path[0].Kind != PathKindMapKey {
		return nil
	}

	if len(path) == 1 {
		copyVal := val
		target[path[0].Key] = &copyVal

		return nil
	}

	key := path[0].Key

	node := target[key]
	if node == nil {
		node = &types.Item{}
		target[key] = node
	}

	return setProjectedPathNested(node, path[1:], val)
}

// CompactPaddedLists drops the nil holes of the lists SetProjectedPath padded, so a projection
// holds only the selected elements, in list order, as DynamoDB returns them. The projected tree
// is built from copies of the evaluated values, never from the stored item, so no list shares
// memory with it. A nil element is therefore always a hole SetProjectedPath padded; a selected
// NULL is a non-nil element. Compacting a list twice is harmless.
func CompactPaddedLists(lists []*types.Item) {
	for _, list := range lists {
		list.L = slices.DeleteFunc(list.L, func(el *types.Item) bool { return el == nil })
	}
}

// setProjectedPathNested writes the rest of a path, which always has at least one segment: the
// map and list setters stop at their last one.
func setProjectedPathNested(cur *types.Item, path []PathElement, val types.Item) []*types.Item {
	// A loop goes down the path, not a call per segment: a path of 2000 segments is valid (#406).
	var padded []*types.Item

	for {
		last := len(path) == 1

		var next *types.Item

		if path[0].Kind == PathKindListIndex {
			var hole bool

			next, hole = setNestedListSegment(cur, int(path[0].Index), last, val)
			if hole {
				padded = append(padded, cur)
			}
		} else {
			next = setNestedMapSegment(cur, path[0].Key, last, val)
		}

		if last {
			return padded
		}

		cur, path = next, path[1:]
	}
}

// setNestedMapSegment sets the key of the map cur, to val when it is the last segment of the path,
// and returns the value of the key that the rest of the path goes into, which it creates.
func setNestedMapSegment(cur *types.Item, key string, last bool, val types.Item) *types.Item {
	ensureItemMap(cur)

	if last {
		copyVal := val
		cur.M[key] = &copyVal

		return nil
	}

	child := cur.M[key]
	if child == nil {
		child = &types.Item{}
		cur.M[key] = child
	}

	return child
}

// setNestedListSegment sets the index of the list cur, to val when it is the last segment of the
// path, and returns the element that the rest of the path goes into, which it creates. It reports
// whether the index is past the end of the list, which it pads with nil holes.
func setNestedListSegment(cur *types.Item, idx int, last bool, val types.Item) (*types.Item, bool) {
	ensureItemList(cur)

	padded := idx > len(cur.L)

	for len(cur.L) <= idx {
		cur.L = append(cur.L, nil)
	}

	if cur.L[idx] == nil {
		cur.L[idx] = &types.Item{}
	}

	if last {
		copyVal := val
		cur.L[idx] = &copyVal

		return nil, padded
	}

	return cur.L[idx], padded
}

func ensureItemMap(cur *types.Item) {
	if cur.M == nil {
		cur.M = map[string]*types.Item{}
	}
}

func ensureItemList(cur *types.Item) {
	if cur.L == nil {
		cur.L = []*types.Item{}
	}
}

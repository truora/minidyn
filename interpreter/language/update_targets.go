package language

import (
	"fmt"
	"strings"

	"github.com/truora/minidyn/types"
)

// UpdateTargetPaths returns the document path of every action target (SET, REMOVE, ADD and
// DELETE) of a parsed update expression, in expression order, with expression attribute names
// resolved through aliases. A target whose path can't be extracted (a literal index out of
// range) still yields its longest extractable prefix (at least its root attribute), so one odd
// target never hides the others.
func UpdateTargetPaths(stmt *UpdateStatement, aliases map[string]string) [][]PathElement {
	return updateTargetPaths(stmt, aliases, func(*ActionExpression) bool { return true })
}

// UpdateStoredTargetPaths is UpdateTargetPaths for the SET and ADD targets only: the paths whose
// names the update stores. A REMOVE or DELETE target names what it takes away, not what it keeps.
func UpdateStoredTargetPaths(stmt *UpdateStatement, aliases map[string]string) [][]PathElement {
	return updateTargetPaths(stmt, aliases, func(a *ActionExpression) bool {
		return a.Token.Type == SET || a.Token.Type == ADD
	})
}

func updateTargetPaths(stmt *UpdateStatement, aliases map[string]string, keep func(*ActionExpression) bool) [][]PathElement {
	if stmt == nil || stmt.Expression == nil {
		return nil
	}

	env := NewEnvironment()
	env.Aliases = aliases

	var paths [][]PathElement

	walkUpdateActions(stmt.Expression, func(action *ActionExpression) {
		if !keep(action) {
			return
		}

		path, err := ExtractPath(action.Left, env)
		if err != nil {
			path = extractablePrefix(action.Left, env)
		}

		if len(path) > 0 {
			paths = append(paths, path)
		}
	})

	return paths
}

// extractablePrefix returns the path of the innermost extractable part of expr, down to its root.
func extractablePrefix(expr Expression, env *Environment) []PathElement {
	for {
		if path, err := ExtractPath(expr, env); err == nil {
			return path
		}

		idx, ok := expr.(*IndexExpression)
		if !ok {
			return nil
		}

		expr = idx.Left
	}
}

func walkUpdateActions(expr Expression, visit func(*ActionExpression)) {
	switch n := expr.(type) {
	case *UpdateExpression:
		for _, sub := range n.Expressions {
			walkUpdateActions(sub, visit)
		}
	case *ActionExpression:
		visit(n)
	}
}

// ValidatePathsDoNotTargetPrimaryKey returns an error when any update target path starts at the
// given hash or range key attribute.
func ValidatePathsDoNotTargetPrimaryKey(paths [][]PathElement, hashKey, rangeKey string) error {
	for _, path := range paths {
		root := path[0].Key

		if root == hashKey || (rangeKey != "" && root == rangeKey) {
			//nolint:staticcheck,ST1005 // DynamoDB ValidationException message parity
			return fmt.Errorf(
				"One or more parameter values were invalid: Cannot update attribute %s. This attribute is part of the key",
				root,
			)
		}
	}

	return nil
}

// UpdateNestedRootAttributes returns the top-level attributes a parsed update expression goes
// into with a map lookup or a list index, in a target or in an operand, once each and in order
// of first appearance, with expression attribute names resolved through aliases.
func UpdateNestedRootAttributes(stmt *UpdateStatement, aliases map[string]string) []string {
	if stmt == nil || stmt.Expression == nil {
		return nil
	}

	var exprs []Expression

	walkUpdateActions(stmt.Expression, func(action *ActionExpression) {
		exprs = append(exprs, action.Left)

		if action.Right != nil {
			exprs = append(exprs, action.Right)
		}
	})

	return NestedRootAttributes(aliases, exprs...)
}

// UpdateOperandBytes is the size DynamoDB Local adds up for an update before it looks at the item
// (#343): for each SET and ADD action, the UTF-8 bytes of the attribute names of its target path
// (a list index adds nothing) and the size, by size, of every value placeholder in its operand, as
// many times as the placeholder appears. A path operand, a function name and the targets of REMOVE
// and DELETE add nothing, and neither do the values of DELETE. A placeholder without a value, or a
// name without an alias, adds its own text: the caller validates those first. The total is an int64:
// a placeholder repeated thousands of times overflows a 32-bit int.
func UpdateOperandBytes(stmt *UpdateStatement, aliases map[string]string, values map[string]*types.Item, size func(*types.Item) int) int64 {
	if stmt == nil || stmt.Expression == nil {
		return 0
	}

	return updateBytes(stmt.Expression, aliases, values, size)
}

func updateBytes(expr Expression, aliases map[string]string, values map[string]*types.Item, size func(*types.Item) int) int64 {
	switch n := expr.(type) {
	case *UpdateExpression:
		var total int64

		for _, sub := range n.Expressions {
			total += updateBytes(sub, aliases, values, size)
		}

		return total
	case *ActionExpression:
		if n.Token.Type != SET && n.Token.Type != ADD {
			return 0
		}

		return pathBytes(n.Left, aliases) + operandBytes(n.Right, values, size)
	}

	return 0
}

// pathBytes is the bytes of the attribute names of a document path.
func pathBytes(expr Expression, aliases map[string]string) int64 {
	var total int64

	// A loop goes down the steps, not a call per step: a path of 2000 steps is valid (#406).
	for {
		switch n := expr.(type) {
		case *Identifier:
			return total + int64(len(resolveAlias(n.Value, aliases)))
		case *IndexExpression:
			if key, ok := n.Index.(*Identifier); ok && n.Type == ObjectTypeMap {
				total += int64(len(resolveAlias(key.Value, aliases)))
			}

			expr = n.Left
		default:
			return total
		}
	}
}

func resolveAlias(name string, aliases map[string]string) string {
	if strings.HasPrefix(name, "#") {
		if resolved, ok := aliases[name]; ok {
			return resolved
		}
	}

	return name
}

// operandBytes is the size of the value placeholders of an operand, one per occurrence.
func operandBytes(expr Expression, values map[string]*types.Item, size func(*types.Item) int) int64 {
	var total int64

	// The walk does not recurse (see walkPreOrder). It reads the operands of a call and of an
	// operator, and nothing else.
	walkPreOrder(expr, func(n Expression) walkStep {
		switch node := n.(type) {
		case *Identifier:
			if strings.HasPrefix(node.Value, ":") {
				total += int64(size(values[node.Value]))
			}
		case *CallExpression, *InfixExpression, *PrefixExpression:
			return walkInto
		}

		return walkSkip
	})

	return total
}

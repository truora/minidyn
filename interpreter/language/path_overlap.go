package language

import (
	"slices"
	"strconv"
	"strings"
)

// CheckUpdateTargets returns the first problem DynamoDB finds in the target paths of the actions of
// an update, or nil: Local goes through the actions from the last to the first, and for each one
// resolves the #names of its target (an UndeclaredPlaceholderError for one the request does not
// declare) and then compares the path with those of the actions after it, which it has already
// taken (an OperandMessageError, "Two document paths overlap with each other", when one path is the
// other or lies inside it). It comes after the static walk and before every other check of the
// actions: the operands, whose #names and :values are the caller's to check after this.
//
// Local names the two paths of an update of two actions, in the order of the text. With more it
// names the paths of its own hash order (#341), so only the pair this walk reaches first is named
// here: it goes from the last action to the first, so path one is the first of the overlapping
// pair as Local reports it. It allocates nothing for an update that passes.
func CheckUpdateTargets(stmt *UpdateStatement, aliases map[string]string) error {
	if stmt == nil {
		return nil
	}

	var buf [32]*ActionExpression

	actions := appendActions(buf[:0], stmt.Expression)

	for i := len(actions) - 1; i >= 0; i-- {
		target := actions[i].Left

		if name := undeclaredTargetName(target, aliases); name != "" {
			return &UndeclaredPlaceholderError{Name: name}
		}

		for _, later := range actions[i+1:] {
			if pathsOverlap(target, later.Left, aliases) {
				return &OperandMessageError{Message: "Two document paths overlap with each other; must remove or rewrite one of these paths; path one: [" +
					pathText(target, aliases) + "], path two: [" + pathText(later.Left, aliases) + "]"}
			}
		}
	}

	return nil
}

// appendActions appends the actions of an update expression, in the order of the text.
func appendActions(dst []*ActionExpression, expr Expression) []*ActionExpression {
	switch n := expr.(type) {
	case *UpdateExpression:
		for _, sub := range n.Expressions {
			dst = appendActions(dst, sub)
		}
	case *ActionExpression:
		if n != nil {
			dst = append(dst, n)
		}
	}

	return dst
}

// undeclaredTargetName is the first #name of a path, from its root, that aliases does not declare, or "".
func undeclaredTargetName(path Expression, aliases map[string]string) string {
	// The walk goes from the last step to the root, so the name that is nearest the root is the
	// last one it finds.
	found := ""

	for {
		switch n := path.(type) {
		case *Identifier:
			if name := undeclaredTargetAlias(n.Value, aliases); name != "" {
				return name
			}

			return found
		case *IndexExpression:
			if step, ok := n.Index.(*Identifier); ok && n.Token.Type == DOT {
				if name := undeclaredTargetAlias(step.Value, aliases); name != "" {
					found = name
				}
			}

			path = n.Left
		default:
			return found
		}
	}
}

func undeclaredTargetAlias(name string, aliases map[string]string) string {
	if name == "" || name[0] != '#' {
		return ""
	}

	if _, ok := aliases[name]; ok {
		return ""
	}

	return name
}

// pathDepth is the number of steps of a document path, its root included.
func pathDepth(path Expression) int {
	depth := 1

	for {
		idx, ok := path.(*IndexExpression)
		if !ok {
			return depth
		}

		depth++
		path = idx.Left
	}
}

// pathPrefix is the path without its last steps, a path itself: the first depth steps of a path
// that has depth steps in all.
func pathPrefix(path Expression, steps int) Expression {
	for ; steps > 0; steps-- {
		idx, ok := path.(*IndexExpression)
		if !ok {
			break
		}

		path = idx.Left
	}

	return path
}

// pathsOverlap reports whether one document path is the other, or lies inside it, with the #names
// of aliases resolved. Each depth is computed once.
func pathsOverlap(a, b Expression, aliases map[string]string) bool {
	da, db := pathDepth(a), pathDepth(b)
	depth := min(da, db)

	return samePrefix(pathPrefix(a, da-depth), pathPrefix(b, db-depth), aliases)
}

// samePath reports whether two document paths are the same path, with the #names of aliases
// resolved.
func samePath(a, b Expression, aliases map[string]string) bool {
	return pathDepth(a) == pathDepth(b) && samePrefix(a, b, aliases)
}

// samePrefix compares two paths of the same depth, step by step from the last.
func samePrefix(a, b Expression, aliases map[string]string) bool {
	for {
		ai, aok := a.(*IndexExpression)
		bi, bok := b.(*IndexExpression)

		if aok != bok {
			return false
		}

		if !aok {
			return sameName(a, b, aliases)
		}

		if ai.Token.Type != bi.Token.Type || !sameName(ai.Index, bi.Index, aliases) {
			return false
		}

		a, b = ai.Left, bi.Left
	}
}

// sameName compares the names, or the literal indexes, of two steps.
func sameName(a, b Expression, aliases map[string]string) bool {
	ai, aok := a.(*Identifier)
	bi, bok := b.(*Identifier)

	return aok && bok && resolveAlias(ai.Value, aliases) == resolveAlias(bi.Value, aliases)
}

// pathText is a document path as DynamoDB Local prints it in its messages, a list of the names of
// the steps, with a list index in brackets and the #names resolved: a.b[1] is "a, b, [1]".
func pathText(path Expression, aliases map[string]string) string {
	var sb strings.Builder

	writePathText(&sb, path, aliases)

	return sb.String()
}

func writePathText(sb *strings.Builder, path Expression, aliases map[string]string) {
	// The steps are found from the last to the root and written from the root, which a loop does
	// without a call per step (a path of 2000 steps is valid, see #406).
	var buf [32]*IndexExpression

	steps := buf[:0]

	for {
		idx, ok := path.(*IndexExpression)
		if !ok {
			break
		}

		steps = append(steps, idx)
		path = idx.Left
	}

	if root, ok := path.(*Identifier); ok {
		sb.WriteString(resolveAlias(root.Value, aliases))
	}

	for _, n := range slices.Backward(steps) {
		sb.WriteString(", ")

		step, ok := n.Index.(*Identifier)
		if !ok {
			sb.WriteString(strconv.Quote(n.Index.String()))

			continue
		}

		if n.Token.Type == DOT {
			sb.WriteString(resolveAlias(step.Value, aliases))
		} else {
			sb.WriteString("[" + step.Value + "]")
		}
	}
}

package language

import (
	"errors"
	"iter"
	"slices"
	"strconv"
	"strings"
)

// CheckUpdateTargets returns the first problem DynamoDB finds in the target paths of the actions of
// an update, or nil: Local goes through the actions from the last to the first, and for each one
// resolves the #names of its target (an UndeclaredPlaceholderError for one the request does not
// declare) and then compares the path with those of the actions after it, which it has already
// taken (an OperandMessageError: "Two document paths overlap with each other" when one path is the
// other or lies inside it, "Two document paths conflict with each other" when at the first step
// where they differ one steps into a map and the other into a list). It comes after the static walk and before every other check of the
// actions: the operands, whose #names and :values are the caller's to check after this.
//
// Local names the two paths of an update of two actions, in the order of the text. With more it
// names the paths of its own hash order (#341), so only the pair this walk reaches first is named
// here: it goes from the last action to the first, so path one is the first of the overlapping
// pair as Local reports it, and real DynamoDB does the same (#473). Of several undeclared #names it
// reports the first of the text. It allocates nothing for an update that passes.
func CheckUpdateTargets(stmt *UpdateStatement, aliases map[string]string) error {
	if stmt == nil {
		return nil
	}

	forward := updateTargets(stmt.Expression, false)

	_, err := checkPaths(countTargets(stmt.Expression), forward, updateTargets(stmt.Expression, true), aliases)
	if err == nil {
		return nil // before errors.As, whose target is allocated
	}

	var undeclared *UndeclaredPlaceholderError
	if errors.As(err, &undeclared) {
		// The first of the text, as real DynamoDB names it (#473); Local names the last.
		for target := range forward {
			if name := undeclaredTargetName(target, aliases); name != "" {
				return &UndeclaredPlaceholderError{Name: name}
			}
		}
	}

	return err
}

// countTargets is the number of targets updateTargets reads.
func countTargets(expr Expression) int {
	switch n := expr.(type) {
	case *UpdateExpression:
		total := 0
		for _, sub := range n.Expressions {
			total += countTargets(sub)
		}

		return total
	case *ActionExpression:
		if n != nil {
			return 1
		}
	}

	return 0
}

// CheckDocumentPaths returns the first problem DynamoDB finds in the paths of a
// ProjectionExpression, or nil (CheckUpdateTargets is that of an update): the walk goes from the last
// path to the first, and for each one resolves its #names (an UndeclaredPlaceholderError for one the
// request does not declare) and then compares it with the paths after it (an OperandMessageError):
// "Two document paths overlap with each other" when one path is the other or lies inside it, and
// "Two document paths conflict with each other" when, at the first step where they differ, one
// steps into a map (.b) and the other into a list ([0]). Local reads a projection in the same order
// (#435), and names the paths of a list of two in the order of the text: with more it names a pair
// of its own (#341), which is not reproducible. Real DynamoDB names the first pair it finds from the
// first path to the last (#473), so that is the pair named here. A list with both an overlap and a
// conflict is not recorded: it gives the kind Local gives, the first of its walk. It allocates nothing
// for a list that passes.
func CheckDocumentPaths(paths []Expression, aliases map[string]string) error {
	relation, err := checkPaths(len(paths), pathsInOrder(paths, false), pathsInOrder(paths, true), aliases)
	if relation == pathsApart {
		return err
	}

	return firstRelatedPaths(paths, relation, aliases)
}

// firstRelatedPaths is the error of the first path that has relation, an overlap or a conflict, with
// one before it. A path with an undeclared #name is not compared: its names are not known.
func firstRelatedPaths(paths []Expression, relation pathRelation, aliases map[string]string) error {
	for i, path := range paths {
		if undeclaredTargetName(path, aliases) != "" {
			continue
		}

		for _, earlier := range paths[:i] {
			if undeclaredTargetName(earlier, aliases) == "" && relatePaths(earlier, path, aliases) == relation {
				return pathsError(relation, earlier, path, aliases)
			}
		}
	}

	return nil
}

// checkPaths is the walk of CheckUpdateTargets and CheckDocumentPaths over total paths read from the
// last to the first (backward) and from the first to the last (forward), so neither copies them.
// The path being checked is located by its position, not by its value: the paths behind it are the
// seen ones already walked, so the forward walk skips the first total-seen and compares the rest. The
// relation is that of the error, pathsApart for an undeclared name or none.
func checkPaths(total int, forward, backward iter.Seq[Expression], aliases map[string]string) (pathRelation, error) {
	seen := 0

	for path := range backward {
		if name := undeclaredTargetName(path, aliases); name != "" {
			return pathsApart, &UndeclaredPlaceholderError{Name: name}
		}

		if seen > 0 {
			// the last paths of the forward walk are the ones after this path, which has total-seen
			// paths up to it, itself included
			position := 0

			for later := range forward {
				if position < total-seen {
					position++

					continue
				}

				if relation := relatePaths(path, later, aliases); relation != pathsApart {
					return relation, pathsError(relation, path, later, aliases)
				}
			}
		}

		seen++
	}

	return pathsApart, nil
}

// pathsError is the error of two paths that overlap or conflict.
func pathsError(relation pathRelation, one, two Expression, aliases map[string]string) error {
	kind := "overlap"
	if relation == pathsConflicting {
		kind = "conflict"
	}

	return &OperandMessageError{Message: "Two document paths " + kind + " with each other; must remove or rewrite one of these paths; path one: [" +
		pathText(one, aliases) + "], path two: [" + pathText(two, aliases) + "]"}
}

// pathsInOrder reads a list of paths from the first to the last, or from the last to the first.
func pathsInOrder(paths []Expression, reverse bool) iter.Seq[Expression] {
	return func(yield func(Expression) bool) {
		for i := range paths {
			if reverse {
				i = len(paths) - 1 - i
			}

			if !yield(paths[i]) {
				return
			}
		}
	}
}

// updateTargets reads the targets of the actions of an update expression from the first to the last,
// or from the last to the first, without collecting them.
func updateTargets(expr Expression, reverse bool) iter.Seq[Expression] {
	return func(yield func(Expression) bool) { yieldTargets(expr, reverse, yield) }
}

func yieldTargets(expr Expression, reverse bool, yield func(Expression) bool) bool {
	switch n := expr.(type) {
	case *UpdateExpression:
		for i := range n.Expressions {
			if reverse {
				i = len(n.Expressions) - 1 - i
			}

			if !yieldTargets(n.Expressions[i], reverse, yield) {
				return false
			}
		}
	case *ActionExpression:
		if n != nil {
			return yield(n.Left)
		}
	}

	return true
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

// pathRelation is how two document paths relate.
type pathRelation int

const (
	// pathsApart: the paths take different names or indexes, in a step of the same kind.
	pathsApart pathRelation = iota
	// pathsOverlapping: one path is the other or lies inside it.
	pathsOverlapping
	// pathsConflicting: at the first step where the paths differ, one is a map step (.b) and the
	// other a list step ([0]).
	pathsConflicting
)

// relatePaths says how two document paths relate, with the #names of aliases resolved. Each depth
// is computed once, and the steps are compared from the last to the root, which keeps the step
// nearest the root where the paths differ: that is the first one from the root.
func relatePaths(a, b Expression, aliases map[string]string) pathRelation {
	da, db := pathDepth(a), pathDepth(b)
	depth := min(da, db)

	a, b = pathPrefix(a, da-depth), pathPrefix(b, db-depth)
	relation := pathsOverlapping

	for {
		ai, aok := a.(*IndexExpression)
		bi, bok := b.(*IndexExpression)

		if !aok || !bok {
			if !sameName(a, b, aliases) {
				return pathsApart
			}

			return relation
		}

		switch {
		case ai.Token.Type != bi.Token.Type:
			relation = pathsConflicting
		case !sameName(ai.Index, bi.Index, aliases):
			relation = pathsApart
		}

		a, b = ai.Left, bi.Left
	}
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

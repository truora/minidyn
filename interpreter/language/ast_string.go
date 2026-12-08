package language

import (
	"slices"
	"strings"
)

// The text of a node is written by a loop with a stack of its own, not by each node asking its
// operands for theirs: a tree can be 2000 levels deep inside the 4 KB limit, and a call per level
// overflows the stack of the JavaScript host under TinyGo's wasm target (#406).

// renderItem is a piece of the text that is left to write: a node, or text that follows it.
type renderItem struct {
	node Node
	text string
	// isText tells a piece of text from a node that is nil, which is a bug of the tree and panics
	// when written, as the call of its String method would.
	isText bool
}

// renderStackSize is how many pieces the stack holds on the call stack, enough for the usual
// expression; a larger one moves them to the heap.
const renderStackSize = 32

func textItem(s string) renderItem { return renderItem{text: s, isText: true} }

// render is the text of the tree under root, as each of the String methods of the nodes
// describes it.
func render(root Node) string {
	var (
		out strings.Builder
		buf [renderStackSize]renderItem
	)

	stack := append(buf[:0], renderItem{node: root})

	for len(stack) > 0 {
		item := stack[len(stack)-1]
		stack = stack[:len(stack)-1]

		if item.isText {
			out.WriteString(item.text)

			continue
		}

		stack = renderNode(&out, stack, item.node)
	}

	return out.String()
}

// renderNode writes the start of the text of node, and pushes what follows it on the stack, last
// piece first.
func renderNode(out *strings.Builder, stack []renderItem, node Node) []renderItem {
	switch n := node.(type) {
	case *Identifier:
		out.WriteString(n.Value)
	case *ConditionalExpression:
		if n.Expression != nil {
			stack = append(stack, renderItem{node: n.Expression})
		}
	case *UpdateStatement:
		if n.Expression != nil {
			stack = append(stack, renderItem{node: n.Expression})
		}
	case *PrefixExpression:
		out.WriteString("(" + n.Operator)

		stack = append(stack, textItem(")"), renderItem{node: n.Right})
	case *InfixExpression:
		out.WriteString("(")

		stack = append(stack, textItem(")"), renderItem{node: n.Right}, textItem(" "+n.Operator+" "), renderItem{node: n.Left})
	case *IndexExpression:
		out.WriteString("(")

		stack = append(stack, textItem("])"), renderItem{node: n.Index}, textItem("["), renderItem{node: n.Left})
	case *BetweenExpression:
		stack = append(stack, renderItem{node: n.Range[1]}, textItem(" AND "), renderItem{node: n.Range[0]},
			textItem(" BETWEEN "), renderItem{node: n.Left})
	default:
		stack = renderListNode(out, stack, node)
	}

	return stack
}

// renderListNode is renderNode for the nodes that hold a list.
func renderListNode(out *strings.Builder, stack []renderItem, node Node) []renderItem {
	switch n := node.(type) {
	case *CallExpression:
		stack = append(stack, textItem(")"))

		for i := len(n.Arguments) - 1; i >= 0; i-- {
			stack = append(stack, renderItem{node: n.Arguments[i]})

			if i > 0 {
				stack = append(stack, textItem(", "))
			}
		}

		stack = append(stack, textItem("("), renderItem{node: n.Function})
	case *UpdateExpression:
		out.WriteString("(")

		stack = append(stack, textItem(")"))

		for _, exp := range slices.Backward(n.Expressions) {
			stack = append(stack, renderItem{node: exp})
		}
	case *ActionExpression:
		out.WriteString(n.TokenLiteral() + " (")

		if n.Token.Type == REMOVE {
			stack = append(stack, textItem(")"), renderItem{node: n.Left})

			break
		}

		sep := ", "
		if n.Token.Type == SET {
			sep = " = "
		}

		stack = append(stack, textItem(")"), renderItem{node: n.Right}, textItem(sep), renderItem{node: n.Left})
	case *InExpression:
		var tail strings.Builder

		tail.WriteString(" IN (")

		for i, e := range n.Range {
			tail.WriteString(e.TokenLiteral())

			if i < len(n.Range)-1 {
				tail.WriteString(", ")
			}
		}

		tail.WriteString("))")

		stack = append(stack, textItem(tail.String()), renderItem{node: n.Left})

		out.WriteString("(")
	default:
		out.WriteString(node.String())
	}

	return stack
}

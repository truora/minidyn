package interpreter

import (
	"fmt"
	"strconv"

	"github.com/truora/minidyn/types"
)

// The documented limits of the expression parameters
// (https://docs.aws.amazon.com/amazondynamodb/latest/developerguide/Constraints.html), which
// DynamoDB Local enforces with the same numbers (#140).
const (
	// ExpressionSizeLimit is the longest an expression string can be, in bytes: 4 KB.
	ExpressionSizeLimit = 4096
	// PlaceholderKeyLimit is the longest a placeholder can be, in bytes, its # or : included.
	PlaceholderKeyLimit = 255

	expressionSizeText = "Expression size has exceeded the maximum allowed size;"

	msgEmptyPlaceholderKey   = "The expression attribute map contains an empty key;"
	msgLongPlaceholderKey    = "The expression attribute map contains a key that is too long;"
	msgSyntaxPlaceholderKey  = "Syntax error; key: "
	labelConditionExpression = "ConditionExpression"
	labelFilterExpression    = "FilterExpression"
	labelKeyConditionExpr    = "KeyConditionExpression"
)

// CheckExpressionSize rejects an expression over ExpressionSizeLimit bytes. DynamoDB Local makes
// it the first check of each expression, ahead of its syntax and placeholders, and words it with
// the expression's label: a condition, filter or key condition expression adds its size, an update
// or projection expression does not. The label is one of the LabeledExpression labels.
func CheckExpressionSize(label, expression string) error {
	if len(expression) <= ExpressionSizeLimit {
		return nil
	}

	size := strconv.Itoa(len(expression))
	message := expressionSizeText

	switch label {
	case labelConditionExpression, labelFilterExpression, labelKeyConditionExpr:
		message += " expression size: " + size
	}

	return &expressionMessageError{
		expressionType: label,
		message:        types.WithDetail(message, "size", size, "limit", strconv.Itoa(ExpressionSizeLimit)),
	}
}

// ExpressionsTotalSizeLimit is the most one expression can weigh, in bytes: 1 MiB (#468).
const ExpressionsTotalSizeLimit = 1024 * 1024

// CheckExpressionTotalSize rejects an expression that weighs over ExpressionsTotalSizeLimit, as
// DynamoDB Local does: the bytes of its text, plus, each time the text names a placeholder, the
// bytes of the attribute name it stands for, or the size of the value (types.AttributeBytes). The
// keys of the placeholders do not count, and neither do the names and the values that other
// expressions of the request use. Local checks it once the expression has no syntax error, no
// undeclared placeholder and no wrong operand, and before the names and the values no expression
// uses are reported. The text is that of an expression over 4096 bytes, without the size. It
// allocates nothing: the references are scanned once for a text, then cached.
func CheckExpressionTotalSize(label, expression string, aliases map[string]string, values map[string]*types.Item) error {
	size := int64(len(expression))
	if size > ExpressionsTotalSizeLimit {
		return expressionTotalSizeError(label, size)
	}

	if len(aliases) == 0 && len(values) == 0 {
		return nil
	}

	for _, ref := range exprScan(expression).Refs {
		if ref[0] == '#' {
			size += int64(len(aliases[ref]))
		} else {
			size += types.AttributeBytes(values[ref])
		}
	}

	if size > ExpressionsTotalSizeLimit {
		return expressionTotalSizeError(label, size)
	}

	return nil
}

func expressionTotalSizeError(label string, size int64) error {
	return &expressionMessageError{
		expressionType: label,
		message:        types.WithDetail(expressionSizeText, "size", strconv.FormatInt(size, 10), "limit", strconv.Itoa(ExpressionsTotalSizeLimit)),
	}
}

// HasExpression reports whether any of the expression texts is set. Only "" is no expression: DynamoDB
// reads a text of whitespace as an expression, whose size is checked and whose syntax is wrong.
func HasExpression(expressions ...string) bool {
	for _, e := range expressions {
		if e != "" {
			return true
		}
	}

	return false
}

// PlaceholderKeyProblem is DynamoDB Local's reason for rejecting a key of ExpressionAttributeNames
// (isName) or ExpressionAttributeValues, "" when the key is fine. It checks in this order: an
// empty key, a key over PlaceholderKeyLimit bytes (only the names' text says the size), then the
// syntax, a # (or :) and letters, digits and underscores (#362).
func PlaceholderKeyProblem(isName bool, key string) string {
	switch {
	case key == "":
		return msgEmptyPlaceholderKey
	case len(key) > PlaceholderKeyLimit:
		if isName {
			return fmt.Sprintf("%s size of key: %d", msgLongPlaceholderKey, len(key))
		}

		return msgLongPlaceholderKey
	}

	prefix := byte(':')
	if isName {
		prefix = '#'
	}

	if !isPlaceholderKey(key, prefix) {
		return msgSyntaxPlaceholderKey + strconv.Quote(key)
	}

	return ""
}

// isPlaceholderKey reports whether key is the prefix followed by one or more ASCII letters, digits
// or underscores. It is a byte loop, not a regular expression, so it allocates nothing.
func isPlaceholderKey(key string, prefix byte) bool {
	if len(key) < 2 || key[0] != prefix {
		return false
	}

	for i := 1; i < len(key); i++ {
		c := key[i]
		if (c < 'a' || c > 'z') && (c < 'A' || c > 'Z') && (c < '0' || c > '9') && c != '_' {
			return false
		}
	}

	return true
}

// PlaceholderKeyDetail is the minidyn-only detail of a bad placeholder key, the one shape every
// front end and the core use: the key itself when it is empty, which the text of DynamoDB cannot
// show (#362), the size and the limit when it is over PlaceholderKeyLimit bytes, and nothing for a
// syntax error, whose text quotes the key.
func PlaceholderKeyDetail(key string) string {
	switch {
	case key == "":
		return types.Detail("key", `""`)
	case len(key) > PlaceholderKeyLimit:
		return types.Detail("size", strconv.Itoa(len(key)), "limit", strconv.Itoa(PlaceholderKeyLimit))
	}

	return ""
}

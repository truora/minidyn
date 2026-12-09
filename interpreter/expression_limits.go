package interpreter

import (
	"fmt"
	"strconv"
	"strings"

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

// HasOversizedExpression reports whether any of the expressions is over ExpressionSizeLimit.
// Front ends use it to let that error win over their pre-check of unused placeholders, as it does
// in DynamoDB.
func HasOversizedExpression(expressions ...string) bool {
	for _, e := range expressions {
		if len(e) > ExpressionSizeLimit {
			return true
		}
	}

	return false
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

// HasBlankExpression reports whether any of the expression texts is set and only whitespace. The
// core reports its size or its syntax error first, so front ends let it come ahead of their
// pre-check of unused placeholders.
func HasBlankExpression(expressions ...string) bool {
	for _, e := range expressions {
		if e != "" && strings.TrimSpace(e) == "" {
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

package interpreter

import (
	"fmt"
	"regexp"
	"strconv"
	"strings"

	"github.com/truora/minidyn/interpreter/language"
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

var (
	namePlaceholderPattern  = regexp.MustCompile(`^#[A-Za-z0-9_]+$`)
	valuePlaceholderPattern = regexp.MustCompile(`^:[A-Za-z0-9_]+$`)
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

	pattern := valuePlaceholderPattern
	if isName {
		pattern = namePlaceholderPattern
	}

	if !pattern.MatchString(key) {
		return msgSyntaxPlaceholderKey + strconv.Quote(key)
	}

	return ""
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

// HasUpdateTargetProblem reports whether any of the expression texts is an update that parses and
// whose targets overlap or conflict (language.CheckUpdateTargets, #435). The core reports it ahead
// of an unused name or value, so front ends use it, as they do HasOperatorLimitExceeded, to leave
// it to the core. It parses, through the caches the core uses next.
func HasUpdateTargetProblem(aliases map[string]string, expressions ...string) bool {
	for _, e := range expressions {
		if e == "" || !isUpdateText(e) {
			continue
		}

		if pu := parseUpdate(e); len(pu.errs) == 0 && pu.staticErr == "" && language.CheckUpdateTargets(pu.stmt, aliases) != nil {
			return true
		}
	}

	return false
}

// HasOperatorLimitExceeded reports whether any of the expression texts parses and has more than
// language.MaxOperators operators, or an IN with more than language.MaxInOperands operands.
// Front ends use it to let that error win over their pre-check of unused placeholders, as it does
// in DynamoDB. An update is told from a condition by its first keyword. It parses, through the
// caches the core uses next, so front ends call it only when they are about to reject a request.
func HasOperatorLimitExceeded(expressions ...string) bool {
	for _, e := range expressions {
		if e == "" {
			continue
		}

		if isUpdateText(e) {
			if pu := parseUpdate(e); len(pu.errs) == 0 && pu.stmt != nil && language.OperatorLimitExceeded(pu.stmt.Expression) {
				return true
			}

			continue
		}

		if pc := parseCondition(e); len(pc.errs) == 0 && pc.conditional != nil && language.OperatorLimitExceeded(pc.conditional.Expression) {
			return true
		}
	}

	return false
}

// isUpdateText reports whether the text starts with an update clause keyword, which no other
// expression can.
func isUpdateText(e string) bool {
	e = strings.TrimLeft(e, " \t\r\n")

	for _, kw := range [...]string{"SET", "REMOVE", "ADD", "DELETE"} {
		if len(e) > len(kw) && strings.EqualFold(e[:len(kw)], kw) && (e[len(kw)] == ' ' || e[len(kw)] == '\t' || e[len(kw)] == '\n' || e[len(kw)] == '\r') {
			return true
		}
	}

	return false
}

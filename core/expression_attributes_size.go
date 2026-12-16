package core

import (
	"strconv"

	"github.com/truora/minidyn/types"
)

// expressionAttributesSizeLimit is the 2 MB the AWS documentation gives all the substitution
// variables of an expression (https://docs.aws.amazon.com/amazondynamodb/latest/developerguide/Constraints.html).
// DynamoDB Local applies it to ExpressionAttributeNames and to ExpressionAttributeValues each, with
// the size of a key counted with its value, and reports the first one over it (#140).
const expressionAttributesSizeLimit = 2 * 1024 * 1024

// DynamoDB Local's texts for them.
const (
	msgNamesTooBig  = "ExpressionAttributeNames exceeds max size"
	msgValuesTooBig = "ExpressionAttributeValues exceeds max size"
)

// combinedAttributesSizeLimit and msgCombinedTooBig are the limit and the text of real DynamoDB for
// the names and the values together (#468).
const (
	combinedAttributesSizeLimit = 2 * 1024 * 1024
	msgCombinedTooBig           = "Combined size of ExpressionAttributeNames and ExpressionAttributeValues exceeds max size"
)

// validateExpressionAttributesSize rejects names, then values, over 2 MiB, then both together over
// 2 MiB (#468). DynamoDB Local checks it once the keys and the numbers of the values are valid and
// before it reads any expression. The 1 MiB of an expression comes later, as each expression is
// checked (interpreter.CheckExpressionTotalSize). It allocates nothing.
func validateExpressionAttributesSize(names map[string]string, values map[string]*types.Item) error {
	nSize, vSize := namesSize(names), valuesSize(values)

	if nSize > expressionAttributesSizeLimit {
		return validationError(msgNamesTooBig, "size", strconv.FormatInt(nSize, 10), "limit", strconv.Itoa(expressionAttributesSizeLimit))
	}

	if vSize > expressionAttributesSizeLimit {
		return validationError(msgValuesTooBig, "size", strconv.FormatInt(vSize, 10), "limit", strconv.Itoa(expressionAttributesSizeLimit))
	}

	if nSize+vSize > combinedAttributesSizeLimit {
		return validationError(msgCombinedTooBig, "size", strconv.FormatInt(nSize+vSize, 10), "limit", strconv.Itoa(combinedAttributesSizeLimit))
	}

	return nil
}

// The sizes are int64: a value can share its memory with others, a list repeating one item, so
// the bytes it stands for can pass what an int holds on a 32-bit target.
func namesSize(names map[string]string) int64 {
	var size int64

	for k, v := range names {
		size += int64(len(k)) + int64(len(v))
	}

	return size
}

func valuesSize(values map[string]*types.Item) int64 {
	var size int64

	for k, v := range values {
		size += int64(len(k)) + types.AttributeBytes(v)
	}

	return size
}

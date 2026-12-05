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

// validateExpressionAttributesSize rejects names, then values, over 2 MiB. DynamoDB Local checks it
// once the keys and the numbers of the values are valid and before it reads any expression.
func validateExpressionAttributesSize(names map[string]string, values map[string]*types.Item) error {
	if size := namesSize(names); size > expressionAttributesSizeLimit {
		return validationError(msgNamesTooBig, "size", strconv.FormatInt(size, 10), "limit", strconv.Itoa(expressionAttributesSizeLimit))
	}

	if size := valuesSize(values); size > expressionAttributesSizeLimit {
		return validationError(msgValuesTooBig, "size", strconv.FormatInt(size, 10), "limit", strconv.Itoa(expressionAttributesSizeLimit))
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
		size += int64(len(k)) + attributeBytes(v)
	}

	return size
}

// attributeBytes is the number of bytes of an attribute value's content: the text of a string or
// a number, the bytes of a binary, a byte for a boolean or a null, and the sum of a set's members,
// a list's elements and a map's names and values.
func attributeBytes(v *types.Item) int64 {
	if v == nil {
		return 0
	}

	var size int64

	switch {
	case v.S != nil:
		size = int64(len(*v.S))
	case v.N != nil:
		size = int64(len(*v.N))
	case v.B != nil:
		size = int64(len(v.B))
	case v.BOOL != nil, v.NULL != nil:
		size = 1
	}

	for _, m := range v.SS {
		if m != nil {
			size += int64(len(*m))
		}
	}

	for _, m := range v.NS {
		if m != nil {
			size += int64(len(*m))
		}
	}

	for _, m := range v.BS {
		size += int64(len(m))
	}

	for _, e := range v.L {
		size += attributeBytes(e)
	}

	for k, e := range v.M {
		size += int64(len(k)) + attributeBytes(e)
	}

	return size
}

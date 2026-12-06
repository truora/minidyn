package core

import (
	"math"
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

// attributeBytes is the number of bytes of an attribute value's content: the text of a string, the
// encoded size of a number (numberBytes), the bytes of a binary, a byte for a boolean or a null,
// and the sum of a set's members, a list's elements and a map's names and values.
func attributeBytes(v *types.Item) int64 {
	if v == nil {
		return 0
	}

	var size int64

	switch {
	case v.S != nil:
		size = int64(len(*v.S))
	case v.N != nil:
		size = numberBytes(*v.N)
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
			size += numberBytes(*m)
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

// numberBytes is the size DynamoDB counts for a number: its digits are stored in pairs, aligned on
// the decimal point, so it is one byte per pair from the first to the last digit that is not zero,
// plus one, and one more for a negative number, up to 21 bytes; zero is one byte. 123 is 1|23 (3 bytes),
// 1.5 is 1|50 (3 bytes) and 12.5 is 12|50 (3 bytes). The documentation says "approximately one byte per two
// significant digits plus one"; the pairing is DynamoDB Local's exact rule (#394). Text that is not
// a number, which an earlier check rejects, counts by its length. It reads the text once and does
// not allocate.
func numberBytes(n string) int64 {
	i := 0
	negative := false

	if i < len(n) && (n[i] == '-' || n[i] == '+') {
		negative = n[i] == '-'
		i++
	}

	m, i := scanMantissa(n, i)
	if m.digits == 0 {
		return int64(len(n))
	}

	var exp int64

	if i < len(n) {
		var ok bool

		if exp, ok = scanExponent(n, i); !ok {
			return int64(len(n))
		}
	}

	return pairedBytes(negative, m.intDigits+exp, m.first, m.last)
}

// mantissa is the digits of a number's text, the point not counted: how many there are, how many
// stand before the point and the indexes of the first and the last that is not zero, -1 if none.
type mantissa struct {
	digits, intDigits, first, last int64
}

// scanMantissa reads the digits and the point of n from i, and returns where they end. A byte that
// is not part of them ends it, and the caller decides if it is an exponent.
func scanMantissa(n string, i int) (mantissa, int) {
	m := mantissa{first: -1, last: -1}
	point := false

	for ; i < len(n); i++ {
		c := n[i]

		if c == '.' && !point {
			point = true

			continue
		}

		if c < '0' || c > '9' {
			break
		}

		if c != '0' {
			if m.first < 0 {
				m.first = m.digits
			}

			m.last = m.digits
		}

		m.digits++

		if !point {
			m.intDigits++
		}
	}

	return m, i
}

// scanExponent reads the exponent that n has from i, which must be an e or an E and the end of the
// text. The exponent has as many digits as the text has: types.ParseNumber accepts up to about 2^31
// when the zeros of the mantissa offset it, so a larger one saturates at math.MaxInt32, which keeps
// the int64 sums from overflowing.
func scanExponent(n string, i int) (int64, bool) {
	if n[i] != 'e' && n[i] != 'E' {
		return 0, false
	}

	i++
	negative := i < len(n) && n[i] == '-'

	if i < len(n) && (n[i] == '-' || n[i] == '+') {
		i++
	}

	if i == len(n) {
		return 0, false
	}

	var exp int64

	for ; i < len(n); i++ {
		if n[i] < '0' || n[i] > '9' {
			return 0, false
		}

		if exp < math.MaxInt32 {
			exp = exp*10 + int64(n[i]-'0')
		}
	}

	if negative {
		exp = -exp
	}

	return exp, true
}

// maxNumberBytes is the most DynamoDB counts for a number (#402), 38 digits in 19 or 20 pairs.
const maxNumberBytes = 21

// pairedBytes counts the pairs of digits from the digit at index first to the one at index last when
// the digit at index 0 stands after intDigit digits of the point; a negative first is zero.
func pairedBytes(negative bool, intDigit, first, last int64) int64 {
	if first < 0 {
		return 1
	}

	// the place of digit i is 10^(intDigit-1-i); a pair is the places 2k+1 and 2k, and >> floors
	high := (intDigit - 1 - first) >> 1
	low := (intDigit - 1 - last) >> 1
	size := high - low + 2

	if negative {
		size++
	}

	// 20 pairs and the first byte fill 21 bytes, the most a number takes: no byte for the sign then
	return min(size, maxNumberBytes)
}

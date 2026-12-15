package core

import (
	"fmt"
	"maps"
	"slices"
	"strconv"

	"github.com/truora/minidyn/types"
)

// Stored keys are strings built by an order-preserving, self-delimiting encoding of the
// typed key attributes, so comparing two encoded keys with plain string comparison orders
// them like DynamoDB does, and no two distinct primary keys share an encoding:
//
//   - S and B: the bytes with 0x00 escaped as 0x00 0xFF, then the terminator 0x00 0x01.
//     The terminator sorts below every escaped or plain byte, so a value sorts before the
//     values it is a prefix of, and byte order is preserved.
//   - N: a sign byte (0x40 negative, 0x80 zero, 0xC0 positive), a big-endian 16-bit decimal
//     exponent, the significant digits (each as digit+1, so never 0x00) and the terminator
//     0x00. A negative number is the encoding of its magnitude with every byte after the
//     sign inverted, which reverses the order. Equal values have one encoding whatever their
//     spelling ("7", "7.0", "07", "7e0"), and any number of up to 38 digits is exact.
//   - A composite key is the hash encoding followed by the range encoding. Each part is
//     self-delimiting, so the pair can't be confused with another one, and the hash encoding
//     is a prefix shared exactly by the keys of one partition.
const (
	numberNegative = 0x40
	numberZero     = 0x80
	numberPositive = 0xC0

	// numberExpBias maps the signed decimal exponent onto an unsigned 16-bit value.
	numberExpBias = 1 << 15
)

// appendKeyValue appends the encoding of val as a key value of attribute type typ, when val
// holds a value of that type: S, N or B. ok is false otherwise. The attribute name field is only
// used to report an invalid number.
func appendKeyValue(dst []byte, field, typ string, val *types.Item) (out []byte, ok bool, err error) {
	switch {
	case val == nil:
		return dst, false, nil
	case typ == "S" && val.S != nil:
		return appendEscaped(dst, *val.S), true, nil
	case typ == "N" && val.N != nil:
		out, err = appendNumber(dst, field, *val.N)

		return out, true, err
	case typ == "B" && val.B != nil:
		return appendEscaped(dst, val.B), true, nil
	default:
		return dst, false, nil
	}
}

func appendEscaped[T ~string | ~[]byte](dst []byte, b T) []byte {
	for i := range len(b) {
		if b[i] == 0x00 {
			dst = append(dst, 0x00, 0xFF)

			continue
		}

		dst = append(dst, b[i])
	}

	return append(dst, 0x00, 0x01)
}

func appendNumber(dst []byte, field, s string) ([]byte, error) {
	d, err := types.ParseNumber(s)
	if err != nil {
		return nil, fmt.Errorf("%w%s", err, types.Detail("field", field, "number", s))
	}

	neg, digits, exp := d.Neg, d.Digits, d.Exp
	if digits == "" {
		return append(dst, numberZero), nil
	}

	sign := byte(numberPositive)
	if neg {
		sign = numberNegative
	}

	dst = append(dst, sign)
	start := len(dst)
	e := uint16(exp + numberExpBias) //nolint:gosec // bounded by Decimal.CheckRange

	dst = append(dst, byte(e>>8), byte(e))
	for i := range len(digits) {
		dst = append(dst, digits[i]-'0'+1)
	}

	dst = append(dst, 0x00)

	if neg {
		for i := start; i < len(dst); i++ {
			dst[i] = ^dst[i]
		}
	}

	return dst, nil
}

// rawKeyID is an identity for a key map as a request spells it, to find a key named twice before
// any of its values is validated (BatchGetItem, #246). Unlike the stored key it does not read a
// number's value, so 1 and 1.0 are different keys, as on DynamoDB Local; it is not ordered and
// never stored.
//
// The names are sorted, and every name and value is length-prefixed, so no delimiter inside a
// name or value can make two different keys one. A valid key holds only S, N and B scalars, but
// the check runs on keys that are not valid yet, so any value kind is encoded, a value of
// several kinds included: each present field adds its tag and its payload in a fixed order.
// Sets and lists keep the order they were sent in.
func rawKeyID(key map[string]*types.Item) string {
	var buf [4]string

	return rawKeyIDOf(key, sortedNames(buf[:0], key))
}

// rawKeyIDOf is rawKeyID for a key whose attribute names are sorted already.
func rawKeyIDOf(key map[string]*types.Item, names []string) string {
	// A valid key holds only S, N and B values: their encoding needs no recursion, so the buffer
	// stays on the stack and the ID string is the one allocation.
	var stack [64]byte

	if b, ok := appendRawScalarKey(stack[:0], key, names); ok {
		return string(b)
	}

	return string(appendRawKey(make([]byte, 0, 32), key, names))
}

// appendRawKey appends the raw encoding of key, whose attribute names are names.
func appendRawKey(b []byte, key map[string]*types.Item, names []string) []byte {
	for _, name := range names {
		b = appendPart(b, name)
		b = appendRawItem(b, key[name])
	}

	return b
}

// appendRawScalarKey is appendRawKey for a key whose values hold only S, N and B, the bytes
// appendRawItem writes for them; it returns false for any other key.
func appendRawScalarKey(b []byte, key map[string]*types.Item, names []string) ([]byte, bool) {
	for _, name := range names {
		item := key[name]
		if item == nil || item.BOOL != nil || item.NULL != nil || item.SS != nil || item.NS != nil ||
			item.BS != nil || item.L != nil || item.M != nil {
			return nil, false
		}

		b = appendPart(b, name)
		b = appendRawString(b, 'S', item.S)
		b = appendRawString(b, 'N', item.N)

		if item.B != nil {
			b = appendPart(append(b, 'B'), item.B)
		}

		b = append(b, ';')
	}

	return b, true
}

func appendPart[T ~string | ~[]byte](b []byte, s T) []byte {
	b = strconv.AppendInt(b, int64(len(s)), 10)
	b = append(b, ':')

	return append(b, s...)
}

func appendRawList[T any](b []byte, tag byte, list []T, add func([]byte, T) []byte) []byte {
	if list == nil {
		return b
	}

	b = append(b, tag)
	b = strconv.AppendInt(b, int64(len(list)), 10)
	b = append(b, ':')

	for _, v := range list {
		b = add(b, v)
	}

	return b
}

func appendRawBool(b []byte, tag byte, v *bool) []byte {
	if v == nil {
		return b
	}

	return strconv.AppendBool(append(b, tag), *v)
}

func appendRawString(b []byte, tag byte, v *string) []byte {
	if v == nil {
		return b
	}

	return appendPart(append(b, tag), *v)
}

func appendRawStrings(b []byte, v *string) []byte {
	if v == nil {
		return append(b, '~')
	}

	return appendPart(b, *v)
}

// appendRawItem ends every item with ';' and a missing one is '~', so a nested value is as
// self-delimiting as a top-level one.
func appendRawItem(b []byte, item *types.Item) []byte {
	if item == nil {
		return append(b, '~')
	}

	b = appendRawString(b, 'S', item.S)
	b = appendRawString(b, 'N', item.N)

	if item.B != nil {
		b = appendPart(append(b, 'B'), item.B)
	}

	b = appendRawBool(b, 'T', item.BOOL)
	b = appendRawBool(b, 'Z', item.NULL)
	b = appendRawList(b, 's', item.SS, appendRawStrings)
	b = appendRawList(b, 'n', item.NS, appendRawStrings)
	b = appendRawList(b, 'b', item.BS, appendPart[[]byte])
	b = appendRawList(b, 'L', item.L, appendRawItem)

	if item.M != nil {
		b = appendRawList(b, 'M', slices.Sorted(maps.Keys(item.M)), func(b []byte, name string) []byte {
			return appendRawItem(appendPart(b, name), item.M[name])
		})
	}

	return append(b, ';')
}

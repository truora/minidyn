package docsize

import (
	"math"
	"math/big"
	"strings"
)

// dynamoNumberSizeBytes matches Zac Charles' dynamodb-calculator (Medium / GitHub)
// calculateNumberSizeInBytes: Decimal normalization + measure() + 21-byte cap. A plain decimal
// number, the only syntax the item validation lets through, is sized from its digits without
// allocating (#443); anything else goes through ratNumberSize, which gives the same answer.
func dynamoNumberSizeBytes(s string) int {
	if size, ok := decimalNumberSize(s); ok {
		return size
	}

	return ratNumberSize(s)
}

// maxFixedFraction is the number of fraction digits ratNumberSize keeps (FloatString(380)). A
// number with more of them is rounded there, so decimalNumberSize leaves it to ratNumberSize.
const maxFixedFraction = 380

// maxExponent bounds the exponent decimalNumberSize reads, and the count of fraction digits it
// accepts; past either the number goes to ratNumberSize. big.Rat rejects a number whose exponent
// minus its fraction digits passes about a million, so these keep well inside it. DynamoDB's own
// range is -130 to +125.
const maxExponent = 100_000

// decimalNumberSize sizes s when it is a plain decimal number: an optional sign, digits with an
// optional decimal point, and an optional exponent, around optional spaces. ok is false for any
// other syntax, and for a number ratNumberSize would round.
func decimalNumberSize(s string) (int, bool) {
	s = strings.TrimSpace(s)

	neg := false
	if s != "" && (s[0] == '+' || s[0] == '-') {
		neg = s[0] == '-'
		s = s[1:]
	}

	m, rest, ok := scanMantissa(s)
	if !ok || m.fracLen > maxExponent {
		return 0, false
	}

	exp, ok := scanExponent(rest)
	if !ok {
		return 0, false
	}

	if m.first < 0 {
		return 1, true // zero, whatever its sign
	}

	n, ok := m.measure(exp)
	if !ok {
		return 0, false
	}

	size := n + 1
	if neg {
		size++
	}

	return min(size, 21), true
}

// mantissa is what scanMantissa reads: the count of digits and of fraction digits, and the
// positions, among the digits, of the first and the last that are not zero (-1 when all are).
type mantissa struct {
	digits, fracLen, first, last int
}

// scanMantissa reads digits with an optional decimal point from the start of s and returns the
// rest. ok is false when there is no digit.
func scanMantissa(s string) (mantissa, string, bool) {
	m := mantissa{first: -1, last: -1}
	dot := false

	i := 0
	for ; i < len(s); i++ {
		c := s[i]

		if c == '.' && !dot {
			dot = true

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

		if dot {
			m.fracLen++
		}

		m.digits++
	}

	return m, s[i:], m.digits > 0
}

// scanExponent reads what follows the mantissa: nothing, or e or E, an optional sign and digits.
// ok is false for anything else and for an exponent past maxExponent.
func scanExponent(s string) (int, bool) {
	if s == "" {
		return 0, true
	}

	if s[0] != 'e' && s[0] != 'E' {
		return 0, false
	}

	s = s[1:]

	neg := false
	if s != "" && (s[0] == '+' || s[0] == '-') {
		neg = s[0] == '-'
		s = s[1:]
	}

	if s == "" {
		return 0, false
	}

	exp := 0

	for i := 0; i < len(s); i++ {
		c := s[i]
		if c < '0' || c > '9' {
			return 0, false
		}

		exp = exp*10 + int(c-'0')
		if exp > maxExponent {
			return 0, false
		}
	}

	if neg {
		return -exp, true
	}

	return exp, true
}

// measure is the count of bytes ratNumberSize's measure gives the number with this mantissa and
// exponent, which is not zero. Written as D × 10^k, with D the significant digits (L of them, no
// leading or trailing zero), the fixed form it measures is:
//   - k >= 0: D and k zeros. Pairs of trailing zeros are dropped: ceil((L + k%2) / 2) bytes;
//   - k < 0, with f = -k fraction digits and L > f: the integer and the fraction digits, each padded
//     to an even count: (even(L-f) + even(f)) / 2 bytes;
//   - k < 0 and L <= f: "0.", f-L zeros and D. Pairs of leading zeros are dropped:
//     ceil(((f-L)%2 + L) / 2) bytes.
//
// ok is false past maxFixedFraction fraction digits, which ratNumberSize rounds.
func (m mantissa) measure(exp int) (int, bool) {
	sig := m.last - m.first + 1
	k := exp - m.fracLen + (m.digits - 1 - m.last)

	if k >= 0 {
		return (sig + k%2 + 1) / 2, true
	}

	f := -k
	if f > maxFixedFraction {
		return 0, false
	}

	if sig > f {
		return (even(sig-f) + even(f)) / 2, true
	}

	return ((f-sig)%2 + sig + 1) / 2, true
}

// even rounds n up to an even number.
func even(n int) int {
	return n + n%2
}

// ratNumberSize is dynamoNumberSizeBytes for any syntax big.Rat reads, through its fixed form.
func ratNumberSize(s string) int {
	s = strings.TrimSpace(s)
	if s == "" {
		return 21
	}

	r, ok := new(big.Rat).SetString(s)
	if !ok {
		return 21
	}

	if r.Sign() == 0 {
		return 1
	}

	neg := r.Sign() < 0
	if neg {
		r = new(big.Rat).Abs(r)
	}

	fixed := strings.TrimRight(strings.TrimRight(r.FloatString(380), "0"), ".")
	if fixed == "" {
		fixed = "0"
	}

	m := measureNumberString(fixed)

	size := m + 1
	if neg {
		size++
	}

	if size > 21 {
		size = 21
	}

	return size
}

func measureNumberString(n string) int {
	if i := strings.IndexByte(n, '.'); i >= 0 {
		p0 := n[:i]
		p1 := n[i+1:]

		if p0 == "0" {
			p0 = ""
			p1 = zerosStripLeadingZeroPairs(p1)
		}

		if len(p0)%2 != 0 {
			p0 = "Z" + p0
		}

		if len(p1)%2 != 0 {
			p1 += "Z"
		}

		return measureNumberString(p0 + p1)
	}

	n = zerosStripBothEndsPairs(n)
	if n == "" {
		return 0
	}

	return int(math.Ceil(float64(len(n)) / 2))
}

func zerosStripLeadingZeroPairs(n string) string {
	for {
		t := stripLeadingPairOfZeros(n)
		if t == n {
			return n
		}

		n = t
	}
}

func stripLeadingPairOfZeros(n string) string {
	if strings.HasPrefix(n, "00") {
		return n[2:]
	}

	return n
}

func zerosStripBothEndsPairs(n string) string {
	for {
		t := stripLeadingPairOfZeros(n)
		if t == n {
			break
		}

		n = t
	}

	for {
		t := stripTrailingPairOfZeros(n)
		if t == n {
			break
		}

		n = t
	}

	return n
}

func stripTrailingPairOfZeros(n string) string {
	if len(n) >= 2 && n[len(n)-2:] == "00" {
		return n[:len(n)-2]
	}

	return n
}

package types

import (
	"errors"
	"strings"
	"testing"
)

func TestParseDecimal(t *testing.T) {
	t.Parallel()

	tests := []struct {
		in     string
		want   Decimal
		wantOK bool
	}{
		{"1", Decimal{Digits: "1", Exp: 1}, true},
		{"-12.50", Decimal{Neg: true, Digits: "125", Exp: 2}, true},
		{"+0.001", Decimal{Digits: "1", Exp: -2}, true},
		{"1E+2", Decimal{Digits: "1", Exp: 3}, true},
		{"100", Decimal{Digits: "1", Exp: 3}, true},
		{"0", Decimal{}, true},
		{"-0.0", Decimal{}, true},
		{".5", Decimal{Digits: "5"}, true},
		{"5.", Decimal{Digits: "5", Exp: 1}, true},
		{"", Decimal{}, false},
		{"-", Decimal{}, false},
		{".", Decimal{}, false},
		{"abc", Decimal{}, false},
		{" 5", Decimal{}, false},
		{"1e", Decimal{}, false},
		{"1e99999999999", Decimal{}, false},
		{"0x10", Decimal{}, false},
		{"+", Decimal{}, false},
		{"1e+", Decimal{}, false},
		{"0e5", Decimal{}, true},
		{"1e-0", Decimal{Digits: "1", Exp: 1}, true},
		{"1e2147483648", Decimal{}, false},
		// The text String writes for 10e2147483647 would not parse back: not a stored number (#365).
		{"10e2147483647", Decimal{}, false},
		{"0.1e2147483648", Decimal{}, false},
		// DynamoDB Local rejects a number whose last written digit, trailing zeros included, is
		// below 1e-2147483647.
		{"1e-2147483647", Decimal{Digits: "1", Exp: -2147483646}, true},
		{"10e-2147483647", Decimal{Digits: "1", Exp: -2147483645}, true},
		{"1.0e-2147483647", Decimal{}, false},
		{"0.1e-2147483647", Decimal{}, false},
		{"1.00e-2147483646", Decimal{}, false},
		{"0.001e-2147483647", Decimal{}, false},
	}

	for _, tt := range tests {
		got, ok := ParseDecimal(tt.in)
		if ok != tt.wantOK || got != tt.want {
			t.Errorf("ParseDecimal(%q) = %+v, %v; want %+v, %v", tt.in, got, ok, tt.want, tt.wantOK)
		}
	}
}

// TestParseDecimalLargestExponent pins that the largest exponent text ParseDecimal takes is read
// as a number far above the range, also where int has 32 bits and the exponent (2^31) does not
// fit in it.
func TestParseDecimalLargestExponent(t *testing.T) {
	t.Parallel()

	d, ok := ParseDecimal("1e2147483647")
	if !ok || d.Exp <= maxNumberExp || !errors.Is(d.CheckRange(), ErrNumberOverflow) {
		t.Errorf("got %+v, %v", d, ok)
	}
}

// TestDecimalExtremeExponents pins that the numbers with the largest and smallest exponents
// ParseDecimal takes are written the same where int has 32 bits, parse back, and add without
// wrapping (#355).
func TestDecimalExtremeExponents(t *testing.T) {
	t.Parallel()

	tests := []struct{ in, want string }{
		{"1e2147483647", "1E2147483647"},
		{"-1.5e2147483647", "-1.5E2147483647"},
		{"0.10e2147483647", "1E2147483646"},
		{"1e-2147483647", "1E-2147483647"},
		{"-10e-2147483647", "-1E-2147483646"},
		{"123e-2147483645", "1.23E-2147483643"},
	}

	for _, tt := range tests {
		d, ok := ParseDecimal(tt.in)
		if !ok {
			t.Fatalf("ParseDecimal(%q) failed", tt.in)
		}

		if got := d.String(); got != tt.want {
			t.Errorf("ParseDecimal(%q).String() = %q, want %q", tt.in, got, tt.want)
		}

		if back, ok := ParseDecimal(d.String()); !ok || back != d {
			t.Errorf("ParseDecimal(%q) = %+v, %v; want %+v", d.String(), back, ok, d)
		}

		if diff, ok := d.Add(d.Negate()); !ok || !diff.IsZero() {
			t.Errorf("%q - %q = %+v, %v; want 0", tt.in, tt.in, diff, ok)
		}

		// A number far from d is too far away to add: Add gives up instead of asking for a
		// negative number of zeros.
		far := "1e2147483647"
		if d.Exp > 0 {
			far = "1e-2147483647"
		}

		for _, o := range []string{"0.1", far} {
			other, _ := ParseDecimal(o)
			if sum, ok := d.Add(other); ok {
				t.Errorf("%q + %q = %+v, want a span too wide to add", tt.in, o, sum)
			}
		}
	}
}

func TestDecimalAddExtremeExponents(t *testing.T) {
	t.Parallel()

	tests := []struct{ a, b, want string }{
		{"-1.5e2147483647", "1e2147483647", "-5E2147483646"},
		{"1e2147483647", "1e2147483647", "2E2147483647"},
		{"-10e-2147483647", "1e-2147483647", "-9E-2147483647"},
		{"123e-2147483645", "1e-2147483647", "1.2301E-2147483643"},
	}

	for _, tt := range tests {
		a, _ := ParseDecimal(tt.a)
		b, _ := ParseDecimal(tt.b)

		sum, ok := a.Add(b)
		if !ok || sum.String() != tt.want {
			t.Errorf("%q + %q = %s, %v; want %s", tt.a, tt.b, sum, ok, tt.want)
		}
	}
}

func TestDecimalCmp(t *testing.T) {
	t.Parallel()

	tests := []struct {
		a, b string
		want int
	}{
		{"1", "1.0", 0},
		{"0", "-0", 0},
		{"1", "2", -1},
		{"-1", "-2", 1},
		{"-1", "1", -1},
		{"0", "-1", 1},
		{"0", "1", -1},
		{"10", "9", 1},
		{"0.1", "0.09", 1},
		{"-0.1", "-0.09", -1},
		{"12345678901234567890123456789012345678", "12345678901234567890123456789012345679", -1},
		{"1e125", "9e124", 1},
		{"1e-130", "0", 1},
		{"1E400", "1E401", -1},
		{"1.5E-400", "1.5E-401", 1},
		{"-1E400", "-1E401", 1},
		{"1E400", "1" + strings.Repeat("0", 400), 0},
	}

	for _, tt := range tests {
		a, _ := ParseDecimal(tt.a)
		b, _ := ParseDecimal(tt.b)

		if got := a.Cmp(b); got != tt.want {
			t.Errorf("Cmp(%s, %s) = %d, want %d", tt.a, tt.b, got, tt.want)
		}

		if got := b.Cmp(a); got != -tt.want {
			t.Errorf("Cmp(%s, %s) = %d, want %d", tt.b, tt.a, got, -tt.want)
		}
	}
}

func TestDecimalAdd(t *testing.T) {
	t.Parallel()

	tests := []struct {
		a, b, want string
		wantOK     bool
	}{
		{"1", "2", "3", true},
		{"0", "-5", "-5", true},
		{"5", "-5", "0", true},
		{"0.1", "0.2", "0.3", true},
		{"-1.5", "0.25", "-1.25", true},
		{"99999999999999999999999999999999999999", "1", "100000000000000000000000000000000000000", true},
		{"12345678901234567890123456789012345678", "1", "12345678901234567890123456789012345679", true},
		{"1", "1e-37", "1.0000000000000000000000000000000000001", true},
		{"1", "1e-38", "", false},
		{"12345678901234567890123456789012345678", "0.5", "", false},
		{"1e125", "1e125", "2" + strings.Repeat("0", 125), true},
		{"1", "1e2000000000", "", false},
		{"1e-2000000000", "1e2000000000", "", false},
		{"1" + strings.Repeat("0", 999), "1", "", false},
		{"1", "1" + strings.Repeat("0", 999), "", false},
		{strings.Repeat("9", 1000), "1", "", false},
	}

	for _, tt := range tests {
		a, _ := ParseDecimal(tt.a)
		b, _ := ParseDecimal(tt.b)

		got, ok := a.Add(b)
		if ok != tt.wantOK || (ok && got.String() != tt.want) {
			t.Errorf("%s + %s = %s, %v; want %s, %v", tt.a, tt.b, got, ok, tt.want, tt.wantOK)
		}
	}
}

func TestDecimalNegate(t *testing.T) {
	t.Parallel()

	zero, _ := ParseDecimal("-0")
	if got := zero.Negate(); got.Neg {
		t.Error("negating zero must stay zero")
	}

	one, _ := ParseDecimal("1")
	if got := one.Negate().String(); got != "-1" {
		t.Errorf("got %s", got)
	}
}

func TestNormalizeNumber(t *testing.T) {
	t.Parallel()

	tests := []struct {
		in, want string
		wantOK   bool
	}{
		{"1", "1", true},
		{"-1", "-1", true},
		{"0", "0", true},
		{"100", "100", true},
		{"0.5", "0.5", true},
		{"-0.00001", "-0.00001", true},
		{"12345678901234567890123456789012345678", "12345678901234567890123456789012345678", true},
		{"1.0", "1", true},
		{"01", "1", true},
		{"00.100", "0.1", true},
		{"1e2", "100", true},
		{"1E+2", "100", true},
		{".5", "0.5", true},
		{"5.", "5", true},
		{"-0", "0", true},
		{"0.0", "0", true},
		{"1e-2", "0.01", true},
		{"1.5e3", "1500", true},
		{"1e125", "1" + strings.Repeat("0", 125), true},
		{"1e-130", "0." + strings.Repeat("0", 129) + "1", true},
		{"1e2000000000", "1E2000000000", true},
		{"-1.5e-2000000000", "-1.5E-2000000000", true},
		{"", "", false},
		{"-", "", false},
		{"abc", "", false},
		{"1e", "", false},
	}

	for _, tt := range tests {
		got, ok := NormalizeNumber(tt.in)
		if ok != tt.wantOK || got != tt.want {
			t.Errorf("NormalizeNumber(%q) = %q, %v; want %q, %v", tt.in, got, ok, tt.want, tt.wantOK)
		}
	}
}

func TestDecimalCheckRange(t *testing.T) {
	t.Parallel()

	tests := []struct {
		in   string
		want error
	}{
		{"0", nil},
		{"-0", nil},
		{"1", nil},
		{"1e-130", nil},
		{"-1e-130", nil},
		{"9.9999999999999999999999999999999999999e125", nil},
		{"-9.9999999999999999999999999999999999999e125", nil},
		{"1e126", ErrNumberOverflow},
		{"-1e126", ErrNumberOverflow},
		{"1e2147483647", ErrNumberOverflow},
		{"1e-131", ErrNumberUnderflow},
		{"-9e-131", ErrNumberUnderflow},
		{"1e-2147483647", ErrNumberUnderflow},
		// Exponents past what a 32-bit int holds once the digits are counted in.
		{"-1.5e2147483647", ErrNumberOverflow},
		{"10e-2147483647", ErrNumberUnderflow},
	}

	for _, tt := range tests {
		d, ok := ParseDecimal(tt.in)
		if !ok {
			t.Fatalf("ParseDecimal(%q) failed", tt.in)
		}

		if got := d.CheckRange(); !errors.Is(got, tt.want) {
			t.Errorf("CheckRange(%s) = %v, want %v", tt.in, got, tt.want)
		}
	}
}

func TestDecimalAddRange(t *testing.T) {
	t.Parallel()

	// Add only reports the precision; the caller checks the range of the result.
	a, _ := ParseDecimal("9e125")

	sum, ok := a.Add(a)
	if !ok || !errors.Is(sum.CheckRange(), ErrNumberOverflow) {
		t.Errorf("9e125 + 9e125 = %s, %v; want an overflowing sum", sum, ok)
	}
}

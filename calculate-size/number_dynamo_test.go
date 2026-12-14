package docsize

import (
	"strings"
	"testing"
)

func TestDynamoNumberSizeBytes(t *testing.T) {
	cases := []struct {
		in   string
		want int
	}{
		{"0", 1},
		{"", 21},
		{"not-a-number", 21},
		{"5", 2},
		{"-5", 3},
		{"10", 2},
		{"123", 3},
		{"3.14159", 5},
		{"  42  ", 2}, // trimmed before parsing
		{"1234567890123456789012345678901234567890", 21}, // 21-byte cap
	}

	for _, c := range cases {
		if got := dynamoNumberSizeBytes(c.in); got != c.want {
			t.Errorf("dynamoNumberSizeBytes(%q) = %d, want %d", c.in, got, c.want)
		}
	}
}

// numberOracleCases are numbers whose size decimalNumberSize must give exactly as ratNumberSize
// does, or leave to it: signs, zeros, a leading or trailing point, exponents, padding of odd digit
// counts on each side of the point, the 21-byte cap and the 380 fraction digits ratNumberSize keeps.
var numberOracleCases = []string{
	"0", "-0", "+0", "0.000", "-0.0e9", "0e5", "00", ".0",
	"1", "9", "-1", "+5", "10", "100", "1000", "12", "120", "1200", "12000",
	".5", "5.", "-.5", "0.5", "0.05", "0.005", "0.0005", "0.00012", "-0.0007",
	"1.5", "12.5", "12.25", "123.456", "1.000001", "100.00", "00012.3400",
	"1e5", "1E+2", "1e-2", "12e-1", "123.456e-2", "-2.5E-7", "1.5e3", "0.001e3",
	"1e-379", "1e-380", "1e-381", "12e-381", "1.5e-380", "1e125", "9.99e-130",
	"123456789012345678901234567890123456789", "-12345678901234567890123456789012345678",
	"1234567890123456789012345678901234567890", "1" + strings.Repeat("0", 400),
	"  42  ", "\t-3.25\n",
	"", " ", "-", "+", ".", "e5", "1e", "1e+", "1.2.3", "--1", "1_000", "0x10", "1/3", "1e5.5",
	"NaN", "Inf", "1 2", "1e99999999999", "1e100000", "1e100001", "1e1001000", "1e-1001000",
}

func TestDecimalNumberSizeMatchesRat(t *testing.T) {
	// fraction digits past what big.Rat reads, which a fuzzed input is too short to reach
	long := []string{
		"-7." + strings.Repeat("0", 1_000_001),
		"1." + strings.Repeat("0", 100_001),
		"1." + strings.Repeat("0", 100_000),
	}

	for _, in := range append(numberOracleCases, long...) {
		got, ok := decimalNumberSize(in)
		if ok && got != ratNumberSize(in) {
			t.Errorf("decimalNumberSize(%q) = %d, ratNumberSize = %d", in, got, ratNumberSize(in))
		}

		if dynamoNumberSizeBytes(in) != ratNumberSize(in) {
			t.Errorf("dynamoNumberSizeBytes(%q) = %d, ratNumberSize = %d", in, dynamoNumberSizeBytes(in), ratNumberSize(in))
		}
	}

	// the plain decimals the item validation lets through never fall back
	for _, in := range []string{"0", "-12.50", "3.14159", "1e5", "-2.5E-7", "0.00012", "123456789012345678901234567890123456789"} {
		if _, ok := decimalNumberSize(in); !ok {
			t.Errorf("decimalNumberSize(%q) fell back to ratNumberSize", in)
		}
	}
}

func FuzzDecimalNumberSize(f *testing.F) {
	for _, in := range numberOracleCases {
		f.Add(in)
	}

	f.Fuzz(func(t *testing.T, in string) {
		if len(in) > 64 {
			return // ratNumberSize's fixed form of a long exponent is slow, not wrong
		}

		if got, ok := decimalNumberSize(in); ok {
			if want := ratNumberSize(in); got != want {
				t.Fatalf("decimalNumberSize(%q) = %d, ratNumberSize = %d", in, got, want)
			}
		}
	})
}

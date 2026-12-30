package e2e

import (
	"fmt"
	"testing"

	"github.com/aws/aws-sdk-go-v2/service/dynamodb"
	dynamodbtypes "github.com/aws/aws-sdk-go-v2/service/dynamodb/types"
)

// A set with a duplicate member is rejected with Local's exact text (#284), compared as it is:
// parity_number_validation_test.go's numValResult reduces every duplicate text to "duplicates".
// A String Set lists its members as sent (a null one as null) without a closing period, a Number
// Set has no members, and a Binary Set names its type. A Number Set compares its members by
// value, so 1, 1.0, 01 and 1E0 are one member (#283).
//
// Not pinned: which of several invalid attributes of one item Local reports. It answers a set of
// another type ahead of a String Set whatever their names, and the first of the same type in the
// request (#341).

func setDupBS(members ...string) dynamodbtypes.AttributeValue {
	b := make([][]byte, len(members))
	for i, m := range members {
		b[i] = []byte(m)
	}

	return esBS(b...)
}

func setDuplicateValues() []nullSetValue {
	var out []nullSetValue

	add := func(name string, av dynamodbtypes.AttributeValue) { out = append(out, nullSetValue{name, av}) }

	n := nullMember
	ss, ns, bs := esSS, numValNS, setDupBS

	add("SS/pair", ss("a", "a"))
	add("SS/threeWithRepeatLast", ss("a", "b", "a"))
	add("SS/repeatedPairs", ss("x", "y", "x", "y"))
	add("SS/emptyStrings", ss("", "", ""))
	add("SS/membersWithComma", ss("a, b", "a, b"))
	add("SS/theWordNull", ss("null", "null"))
	add("SS/unicode", ss("é", "é"))
	add("SS/twoNulls", ss(n, n))
	add("SS/dupThenNull", ss("a", "a", n))
	add("SS/nullBetween", ss("a", n, "a"))
	add("SS/nullThenDup", ss(n, "a", "a"))
	add("SS/inList", numValList(fzN("1"), ss("a", "a")))
	add("SS/inMap", numValMap("k", ss("a", "a")))
	add("SS/deep", numValList(numValMap("k", numValList(ss("a", "a")))))
	add("SS/unique", ss("a", "b"))
	add("SS/emptyAndNull", ss("", n))

	add("NS/sameSpelling", ns("1", "1"))
	add("NS/oneAndOnePointZero", ns("1", "1.0"))
	add("NS/leadingZero", ns("1", "01"))
	add("NS/exponent", ns("1", "1e0"))
	add("NS/exponentBig", ns("1E+2", "100"))
	add("NS/exponentTen", ns("1e1", "10"))
	add("NS/zeroAndNegativeZero", ns("0", "-0"))
	add("NS/zeroAndPointZero", ns("0", "0.0"))
	add("NS/negativeTrailingZero", ns("-1", "-1.0"))
	add("NS/fractionTrailingZero", ns("1.5", "1.50"))
	add("NS/repeatLastSpelled", ns("1", "2", "1.0"))
	add("NS/repeatFirstSpelled", ns("2", "1.0", "1"))
	add("NS/plusSign", ns("5", "+5"))
	add("NS/trailingPoint", ns("5", "5."))
	add("NS/leadingPoint", ns("0.5", ".5"))
	add("NS/dupThenNull", ns("1", "1", n))
	add("NS/nullBetweenDup", ns("1", n, "1"))
	add("NS/dupThenBad", ns("1", "1.0", "abc"))
	add("NS/badThenDup", ns("abc", "1", "1.0"))
	add("NS/inList", numValList(fzN("1"), ns("1", "1.0")))
	add("NS/inMap", numValMap("k", ns("1", "1.0")))
	add("NS/deep", numValList(numValMap("k", numValList(ns("1", "1.0")))))
	add("NS/uniqueSpelledAlike", ns("1", "-1", "10", "0.1", "1.5", "15"))
	add("NS/uniqueExponents", ns("1e2", "1e3", "1e-2"))

	add("BS/pair", bs("a", "a"))
	add("BS/threeWithRepeatLast", bs("a", "b", "a"))
	add("BS/emptyMembers", bs("", ""))
	add("BS/inList", numValList(fzN("1"), bs("a", "a")))
	add("BS/inMap", numValMap("k", bs("a", "a")))
	add("BS/unique", bs("a", "b"))

	// the order across the members of one list
	add("list/dupSSThenDupNS", numValList(ss("a", "a"), ns("1", "1")))
	add("list/dupNSThenDupSS", numValList(ns("1", "1"), ss("a", "a")))
	add("list/dupSSThenDupBS", numValList(ss("a", "a"), bs("a", "a")))
	add("list/dupBSThenDupSS", numValList(bs("a", "a"), ss("a", "a")))
	add("list/dupNSThenDupBS", numValList(ns("1", "1"), bs("a", "a")))
	add("list/dupBSThenDupNS", numValList(bs("a", "a"), ns("1", "1")))
	add("list/dupNSThenBadNumber", numValList(ns("1", "1.0"), fzN("abc")))
	add("list/badNumberThenDupNS", numValList(fzN("abc"), ns("1", "1.0")))
	add("list/dupSSThenEmptyNS", numValList(ss("a", "a"), numValNS()))
	add("list/emptyNSThenDupSS", numValList(numValNS(), ss("a", "a")))

	return out
}

func TestE2E_SetDuplicateText(t *testing.T) {
	RunE2E(t, recordedNullMemberTexts(func(t *testing.T, client *dynamodb.Client) []string {
		t.Helper()

		env := emptySetSetup(t, nullSetClient(t, client))

		var out []string

		for _, op := range esItemOps() {
			for _, v := range setDuplicateValues() {
				out = append(out, fmt.Sprintf("%s %s => %s", op.name, v.name, fuzzErrString(op.run(env, v.av))))

				resetEmptySetTable(t, env)
			}
		}

		if testing.Verbose() {
			for _, l := range out {
				t.Log(l)
			}
		}

		return out
	}))
}

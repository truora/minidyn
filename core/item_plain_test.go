package core

import (
	"math/rand"
	"strconv"
	"strings"
	"testing"

	"github.com/stretchr/testify/require"

	docsize "github.com/truora/minidyn/calculate-size"
	"github.com/truora/minidyn/types"
)

func plainStr(s string) *string { return &s }

func plainBool(b bool) *bool { return &b }

var plainNumbers = []string{
	"0", "1", "-1", "42", "3.14", "-0", "01", " 1", "1 ", "", "1e1000000", "1E5", "1e-200", "1e126",
	"99999999999999999999999999999999999999", "123456789012345678901234567890123456789012",
	"0.10", "1.0", "abc", "+1", "NaN", "Infinity", ".5", "5.",
}

var plainStrings = []string{"", "a", "b", "c", "hello world", "ñandú", "日本語"}

// The long names and big strings are built once: the walk only reads them.
var (
	longNames  = []string{strings.Repeat("n", attributeNameLimit-2), strings.Repeat("n", attributeNameLimit-1), strings.Repeat("n", attributeNameLimit)}
	bigStrings = []*string{plainStr(strings.Repeat("s", 409590)), plainStr(strings.Repeat("s", 409600)), plainStr(strings.Repeat("s", 409610))}
)

type itemGen struct {
	r *rand.Rand
}

func (g itemGen) pick(list []string) string { return list[g.r.Intn(len(list))] }

func (g itemGen) name() string {
	switch g.r.Intn(40) {
	case 0:
		return ""
	case 1:
		return longNames[g.r.Intn(len(longNames))]
	default:
		return string(rune('a'+g.r.Intn(6))) + string(rune('a'+g.r.Intn(6)))
	}
}

func (g itemGen) strSet() []*string {
	out := make([]*string, g.r.Intn(5))

	for i := range out {
		if g.r.Intn(15) == 0 {
			continue
		}

		out[i] = plainStr(g.pick(plainStrings))
	}

	return out
}

func (g itemGen) numSet() []*string {
	out := make([]*string, g.r.Intn(5))
	for i := range out {
		if g.r.Intn(15) == 0 {
			continue
		}

		out[i] = plainStr(g.pick(plainNumbers))
	}

	if g.r.Intn(10) == 0 {
		return []*string{}
	}

	return out
}

func (g itemGen) binSet() [][]byte {
	out := make([][]byte, g.r.Intn(5))
	for i := range out {
		if g.r.Intn(15) == 0 {
			continue
		}

		out[i] = []byte(g.pick(plainStrings))
	}

	if g.r.Intn(10) == 0 {
		return [][]byte{}
	}

	return out
}

func (g itemGen) value(depth int) *types.Item {
	n := 13
	if depth >= 4 {
		n = 9
	}

	switch g.r.Intn(n) {
	case 0:
		return &types.Item{S: plainStr(g.pick(plainStrings))}
	case 1:
		return &types.Item{N: plainStr(g.pick(plainNumbers))}
	case 2:
		return &types.Item{B: []byte(g.pick(plainStrings))}
	case 3:
		return &types.Item{BOOL: plainBool(g.r.Intn(2) == 0)}
	case 4:
		return &types.Item{NULL: plainBool(true)}
	case 5:
		return &types.Item{SS: g.strSet()}
	case 6:
		return &types.Item{NS: g.numSet()}
	case 7:
		return &types.Item{BS: g.binSet()}
	case 8:
		return g.oddValue()
	case 9, 10:
		l := make([]*types.Item, g.r.Intn(4))
		for i := range l {
			l[i] = g.value(depth + 1)
			if g.r.Intn(40) == 0 {
				l[i] = nil
			}
		}

		return &types.Item{L: l}
	default:
		return &types.Item{M: g.itemAt(depth + 1)}
	}
}

// oddValue is a value of unusual shape: nil, empty, several fields set, or a big string.
func (g itemGen) oddValue() *types.Item {
	switch g.r.Intn(6) {
	case 0:
		return nil
	case 1:
		return &types.Item{}
	case 2:
		return &types.Item{S: plainStr("x"), N: plainStr("1")}
	case 3:
		return &types.Item{S: bigStrings[g.r.Intn(len(bigStrings))]}
	case 4:
		return &types.Item{L: []*types.Item{}, M: map[string]*types.Item{}}
	default:
		return &types.Item{SS: []*string{plainStr("a")}, NS: []*string{plainStr("1e999999")}}
	}
}

func (g itemGen) itemAt(depth int) map[string]*types.Item {
	out := map[string]*types.Item{}
	for range g.r.Intn(5) {
		out[g.name()] = g.value(depth)
	}

	return out
}

func TestItemIsPlainlyValidDifferential(t *testing.T) {
	g := itemGen{r: rand.New(rand.NewSource(20260101))} //nolint:gosec // a seeded generator of test data
	accepted := 0

	for i := range 300000 {
		item := g.itemAt(0)

		size, ok := itemIsPlainlyValid(item)
		if !ok {
			continue
		}

		accepted++

		require.NoError(t, validateItemValues(item), "item %d: %v", i, item)
		require.NoError(t, validateKeyValues(item, sortedNames(nil, item)), "item %d: %v", i, item)
		require.Equal(t, docsize.ItemSize(item), size, "item %d: %v", i, item)

		if size <= itemSizeLimit {
			require.NoError(t, validateItemSize(item), "item %d: %v", i, item)
		}
	}

	require.Greater(t, accepted, 20000, "the fast path accepted too few random items")
}

func TestItemIsPlainlyValidAcceptsOrdinaryItems(t *testing.T) {
	items := []map[string]*types.Item{
		nil,
		{},
		{"id": {S: plainStr("a")}},
		{"id": {S: plainStr("a")}, "n": {N: plainStr("3.14")}, "b": {B: []byte("xyz")}, "t": {BOOL: plainBool(true)}, "z": {NULL: plainBool(true)}},
		{"ss": {SS: []*string{plainStr("a"), plainStr("b")}}, "ns": {NS: []*string{plainStr("1"), plainStr("2")}}, "bs": {BS: [][]byte{[]byte("a"), []byte("b")}}},
		{"l": {L: []*types.Item{{S: plainStr("a")}, {N: plainStr("1")}, {M: map[string]*types.Item{"k": {L: []*types.Item{}}}}}}},
		{"m": {M: map[string]*types.Item{"k": {M: map[string]*types.Item{"j": {S: plainStr("")}}}}}},
		{"big": {S: plainStr(strings.Repeat("s", 400000))}},
	}

	for i, item := range items {
		size, ok := itemIsPlainlyValid(item)
		require.True(t, ok, "item %d", i)
		require.Equal(t, docsize.ItemSize(item), size, "item %d", i)
	}
}

func TestItemIsPlainlyValidRejectsDoubtfulItems(t *testing.T) {
	items := []map[string]*types.Item{
		{"": {S: plainStr("a")}},
		{"a": nil},
		{"a": {N: plainStr("1e1000000")}},
		{"a": {N: plainStr("")}},
		{"a": {SS: []*string{}}},
		{"a": {SS: []*string{plainStr("a"), plainStr("a")}}},
		{"a": {SS: []*string{plainStr("a"), nil}}},
		{"a": {NS: []*string{plainStr("1"), plainStr("1.0")}}},
		{"a": {BS: [][]byte{[]byte("a"), []byte("a")}}},
		{"a": {BS: [][]byte{[]byte("a"), nil}}},
		{"a": {L: []*types.Item{nil}}},
		{"a": {M: map[string]*types.Item{"": {S: plainStr("a")}}}},
		{strings.Repeat("n", attributeNameLimit): {S: plainStr("a")}},
		// An empty set beside another field still counts as a field set.
		{"a": {SS: []*string{}, S: plainStr("x")}},
		{"a": {NS: []*string{}, N: plainStr("1")}},
		// Past the bounds of the fast path, the validators decide.
		{"a": {SS: plainSet(plainMaxSet + 1)}},
		{"a": plainNested(plainMaxDepth + 1)},
	}

	for i, item := range items {
		_, ok := itemIsPlainlyValid(item)
		require.False(t, ok, "item %d", i)
	}
}

func TestValidatePutItemKeepsTheErrors(t *testing.T) {
	big := map[string]*types.Item{"a": {S: plainStr(strings.Repeat("s", itemSizeLimit+1))}}

	require.ErrorContains(t, validatePutItem(big, true), itemSizeText)
	require.NoError(t, validatePutItem(big, false))
	require.ErrorContains(t, validatePutItem(map[string]*types.Item{"": {S: plainStr("a")}}, true), msgEmptyName)
	require.ErrorContains(t, validatePutItem(map[string]*types.Item{"a": {N: plainStr("x")}}, false), "number")
}

// plainSet is a String Set of n distinct members.
func plainSet(n int) []*string {
	ss := make([]*string, n)
	for i := range ss {
		ss[i] = plainStr(strconv.Itoa(i))
	}

	return ss
}

// plainNested is a string inside depth levels of lists.
func plainNested(depth int) *types.Item {
	v := &types.Item{S: plainStr("a")}
	for range depth {
		v = &types.Item{L: []*types.Item{v}}
	}

	return v
}

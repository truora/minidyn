package docsize

import (
	"testing"

	"github.com/truora/minidyn/types"
)

func TestItemSize_EmptyBinaryIsNotNull(t *testing.T) {
	// "b" (1) + empty B (0): a non-nil empty binary is a binary, not a NULL (1)
	if got := ItemSize(map[string]*types.Item{"b": {B: []byte{}}}); got != 1 {
		t.Fatalf("ItemSize(empty B) = %d, want 1", got)
	}
}

func TestItemSize(t *testing.T) {
	// "id" (2) + S "hello" (5) = 7; "n" (1) + N "12" (2) = 3
	item := map[string]*types.Item{"id": {S: new("hello")}, "n": {N: new("12")}}

	if got := ItemSize(item); got != 10 {
		t.Fatalf("ItemSize = %d, want 10", got)
	}

	if got := ItemSize(nil); got != 0 {
		t.Fatalf("ItemSize(nil) = %d, want 0", got)
	}
}

// Each attribute is its name plus its value: a string or binary its bytes, a number 1 byte per 2
// digits plus 1, a boolean or null 1, a list or map 3 bytes plus 1 per element and the elements, a
// set its members.
func TestItemSize_EveryType(t *testing.T) {
	cases := map[string]struct {
		item map[string]*types.Item
		want int
	}{
		"string":      {map[string]*types.Item{"s": {S: new("x")}}, 1 + 1},
		"number":      {map[string]*types.Item{"n": {N: new("5")}}, 1 + 2},
		"binary":      {map[string]*types.Item{"b": {B: []byte{1, 2, 3}}}, 1 + 3},
		"boolean":     {map[string]*types.Item{"bool": {BOOL: new(true)}}, 4 + 1},
		"null":        {map[string]*types.Item{"null": {NULL: new(true)}}, 4 + 1},
		"string set":  {map[string]*types.Item{"ss": {SS: []*string{new("a"), new("bb")}}}, 2 + 3},
		"number set":  {map[string]*types.Item{"ns": {NS: []*string{new("1"), new("10")}}}, 2 + 2 + 2},
		"binary set":  {map[string]*types.Item{"bs": {BS: [][]byte{{1}, {2, 3}}}}, 2 + 3},
		"list":        {map[string]*types.Item{"l": {L: []*types.Item{{N: new("5")}}}}, 1 + 3 + 1 + 2},
		"map":         {map[string]*types.Item{"m": {M: map[string]*types.Item{"a": {S: new("x")}}}}, 1 + 3 + 1 + 1 + 1},
		"empty list":  {map[string]*types.Item{"l": {L: []*types.Item{}}}, 1 + 3},
		"empty map":   {map[string]*types.Item{"m": {M: map[string]*types.Item{}}}, 1 + 3},
		"nil value":   {map[string]*types.Item{"a": nil}, 1 + 1},
		"no value":    {map[string]*types.Item{"a": {}}, 1 + 1},
		"set of nils": {map[string]*types.Item{"ss": {SS: []*string{nil}}}, 2},
		"multi-byte":  {map[string]*types.Item{"é": {S: new("€")}}, 2 + 3},
	}

	for name, tc := range cases {
		t.Run(name, func(t *testing.T) {
			if got := ItemSize(tc.item); got != tc.want {
				t.Fatalf("ItemSize = %d, want %d", got, tc.want)
			}
		})
	}
}

// A list bound to an expression placeholder is the sum of its elements, with no overhead.
func TestListContentSize(t *testing.T) {
	list := []*types.Item{{S: new("ab")}, {N: new("12")}, {L: []*types.Item{{S: new("x")}}}, nil}

	// 2 + 2 + (3 + 1 + 1) + 1
	if got := ListContentSize(list); got != 10 {
		t.Fatalf("ListContentSize = %d, want 10", got)
	}

	if got := ListContentSize(nil); got != 0 {
		t.Fatalf("ListContentSize(nil) = %d, want 0", got)
	}
}

// A nil binary is how a NULL-like value with no member set reads: 1 byte, the same as a null,
// where a non-nil empty binary is 0. Both front ends build the same Item, so both size it so.
func TestSize_NilAndEmptyBinary(t *testing.T) {
	if got := ListContentSize([]*types.Item{{}}); got != 1 {
		t.Fatalf("size of a nil B value = %d, want 1", got)
	}

	if got := ListContentSize([]*types.Item{{B: []byte{}}}); got != 0 {
		t.Fatalf("size of an empty B value = %d, want 0", got)
	}

	if got := ItemSize(map[string]*types.Item{"b": {}}); got != 2 {
		t.Fatalf("ItemSize of a nil B value = %d, want 2", got)
	}
}

// ValueSize is the size of one value by the rules of ItemSize.
func TestValueSize(t *testing.T) {
	s := "abc"
	tests := []struct {
		name  string
		value *types.Item
		want  int
	}{
		{"string", &types.Item{S: &s}, 3},
		{"binary", &types.Item{B: []byte{1, 2}}, 2},
		{"null", &types.Item{NULL: new(true)}, 1},
		{"nil is null", nil, 1},
		{"list: 3 bytes, 1 per element, the elements", &types.Item{L: []*types.Item{{S: &s}}}, 3 + 1 + 3},
		{"map: 3 bytes, 1 per element, names and values", &types.Item{M: map[string]*types.Item{"k": {S: &s}}}, 3 + 1 + 1 + 3},
		{"string set", &types.Item{SS: []*string{&s, &s}}, 6},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			if got := ValueSize(tt.value); got != tt.want {
				t.Fatalf("ValueSize() = %d, want %d", got, tt.want)
			}
		})
	}
}

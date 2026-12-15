package core

import (
	"bytes"

	docsize "github.com/truora/minidyn/calculate-size"
	"github.com/truora/minidyn/types"
)

// The fast path of the checks a put makes on its item. A put used to walk the item once for its
// names, once for its numbers and sets, once for its size and once for the length of its names;
// itemIsPlainlyValid does all four in one walk when the item is plainly fine, and says nothing
// otherwise, so the validators run as they always did and report the error in their own order.
const (
	// plainMaxDepth bounds the recursion; a deeper item takes the validators.
	plainMaxDepth = 32
	// plainMaxSet is the largest set the fast path checks for duplicates, by comparing each
	// pair; a larger set takes the validators.
	plainMaxSet = 32

	// The overheads docsize gives a list or a map and each of their elements; the differential
	// test checks them against docsize.ItemSize.
	plainCompositeOverhead = 3
	plainNestedOverhead    = 1
)

// validatePutItem runs the checks of the item of a put, in their order: its names and values, then,
// when sizeItem is set, its size and the length of its names. An item the fast path accepts skips
// them.
func validatePutItem(item map[string]*types.Item, sizeItem bool) error {
	if size, ok := itemIsPlainlyValid(item); ok && (!sizeItem || size <= itemSizeLimit) {
		return nil
	}

	if err := validateItemValues(item); err != nil {
		return err
	}

	if sizeItem {
		return validateItemSize(item)
	}

	return nil
}

// itemIsPlainlyValid reports in one walk whether item certainly passes validateItemValues and the
// name lengths of validateItemSize, and then returns its size as docsize.ItemSize counts it. It is
// conservative: ok is false for anything it is not sure of, an empty or long name, a null value
// or element, a number DynamoDB would not store, an empty set, a set with a null or repeated
// member, a value that sets several fields, a very deep or very large set. It never says ok for
// an item the validators reject; it does not compare the size with the limit.
func itemIsPlainlyValid(item map[string]*types.Item) (int, bool) {
	total := 0

	for name, v := range item {
		size, ok := plainValue(name, v, 0)
		if !ok {
			return 0, false
		}

		total += size
	}

	return total, true
}

// plainValue is the size of an attribute, its name included, and whether it is plainly valid.
func plainValue(name string, v *types.Item, depth int) (int, bool) {
	if name == "" || len(name) >= attributeNameLimit || v == nil || depth > plainMaxDepth {
		return 0, false
	}

	size, ok := plainBody(v, depth)

	return len(name) + size, ok
}

// plainBody is the size of a value and whether it is plainly valid.
func plainBody(v *types.Item, depth int) (int, bool) {
	if fieldsSet(v) > 1 {
		return 0, false
	}

	switch {
	case v.N != nil:
		return sizedIf(v, types.ValidateNumber(*v.N) == nil)
	case v.SS != nil:
		return sizedIf(v, plainStringSet(v.SS))
	case v.NS != nil:
		return sizedIf(v, plainNumberSet(v.NS))
	case v.BS != nil:
		return sizedIf(v, plainBinarySet(v.BS))
	case v.L != nil:
		return plainList(v.L, depth)
	case v.M != nil:
		return plainMap(v.M, depth)
	default:
		return docsize.ValueSize(v), true
	}
}

// sizedIf is the size of a value that is not a list or a map, when valid is set. It does not size
// a value that is not valid: sizing a number such as 1e1000000 is costly (#320).
func sizedIf(v *types.Item, valid bool) (int, bool) {
	if !valid {
		return 0, false
	}

	return docsize.ValueSize(v), true
}

func plainList(l []*types.Item, depth int) (int, bool) {
	total := plainCompositeOverhead

	for _, el := range l {
		if el == nil || depth+1 > plainMaxDepth {
			return 0, false
		}

		size, ok := plainBody(el, depth+1)
		if !ok {
			return 0, false
		}

		total += size + plainNestedOverhead
	}

	return total, true
}

func plainMap(m map[string]*types.Item, depth int) (int, bool) {
	total := plainCompositeOverhead

	for name, v := range m {
		size, ok := plainValue(name, v, depth+1)
		if !ok {
			return 0, false
		}

		total += size + plainNestedOverhead
	}

	return total, true
}

// fieldsSet counts the fields v sets; the validators look at all of them and the size at the
// first, so only a value with at most one is decided here.
func fieldsSet(v *types.Item) int {
	n := 0

	for _, set := range [...]bool{
		v.B != nil, v.BOOL != nil, v.BS != nil, v.L != nil, v.M != nil,
		v.N != nil, v.NS != nil, v.NULL != nil, v.S != nil, v.SS != nil,
	} {
		if set {
			n++
		}
	}

	return n
}

func plainStringSet(ss []*string) bool {
	if len(ss) == 0 || len(ss) > plainMaxSet {
		return false
	}

	for i, s := range ss {
		if s == nil {
			return false
		}

		for _, o := range ss[:i] {
			if *o == *s {
				return false
			}
		}
	}

	return true
}

func plainNumberSet(ns []*string) bool {
	if len(ns) == 0 || len(ns) > plainMaxSet {
		return false
	}

	var normal [plainMaxSet]string

	for i, n := range ns {
		if n == nil || types.ValidateNumber(*n) != nil {
			return false
		}

		text, ok := types.NormalizeNumber(*n)
		if !ok {
			return false
		}

		for _, o := range normal[:i] {
			if o == text {
				return false
			}
		}

		normal[i] = text
	}

	return true
}

func plainBinarySet(bs [][]byte) bool {
	if len(bs) == 0 || len(bs) > plainMaxSet {
		return false
	}

	for i, b := range bs {
		if b == nil {
			return false
		}

		for _, o := range bs[:i] {
			if bytes.Equal(o, b) {
				return false
			}
		}
	}

	return true
}

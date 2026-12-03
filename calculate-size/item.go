package docsize

import "github.com/truora/minidyn/types"

// ItemSize returns the estimated DynamoDB byte size of an item in minidyn's internal form: the
// sum over its attributes of the UTF-8 length of the name plus the size of the value. A nil or
// empty item is 0. It counts what the developer guide's "Item sizes and formats" lists, like
// CalculateDocumentSize, but walks the item itself: no DynamoDB-JSON copy and no base64, so
// sizing a 400 KB item costs no allocation (#320). Capacity billing and the 400 KB limit share it.
func ItemSize(item map[string]*types.Item) int {
	total := 0

	for name, value := range item {
		total += len(name) + valueSize(value)
	}

	return total
}

// valueSize sizes a single value. It branches on the first populated field, with the precedence
// of the SDK and wire mappers; a nil or empty value is a NULL.
func valueSize(it *types.Item) int { //nolint:gocyclo // one case per AttributeValue type
	if it == nil {
		return calculateNull()
	}

	switch {
	case it.B != nil:
		return len(it.B)
	case it.BOOL != nil:
		return calculateBoolean()
	case len(it.BS) != 0:
		return binarySetSize(it.BS)
	case it.N != nil:
		return dynamoNumberSizeBytes(*it.N)
	case len(it.NS) != 0:
		return numberSetSize(it.NS)
	case it.S != nil:
		return len(*it.S)
	case len(it.SS) != 0:
		return stringSetSize(it.SS)
	case it.L != nil:
		return listSize(it.L)
	case it.M != nil:
		return mapSize(it.M)
	default:
		return calculateNull()
	}
}

func binarySetSize(bs [][]byte) int {
	total := 0
	for _, b := range bs {
		total += len(b)
	}

	return total
}

// numberSetSize counts a null member as an empty number, like the DynamoDB-JSON form did.
func numberSetSize(ns []*string) int {
	total := 0

	for _, n := range ns {
		if n != nil {
			total += dynamoNumberSizeBytes(*n)
		} else {
			total += dynamoNumberSizeBytes("")
		}
	}

	return total
}

func stringSetSize(ss []*string) int {
	total := 0

	for _, s := range ss {
		if s != nil {
			total += len(*s)
		}
	}

	return total
}

func listSize(l []*types.Item) int {
	total := compositeItemOverhead
	for _, el := range l {
		total += valueSize(el) + nestedItemOverhead
	}

	return total
}

func mapSize(m map[string]*types.Item) int {
	total := compositeItemOverhead
	for name, value := range m {
		total += len(name) + valueSize(value) + nestedItemOverhead
	}

	return total
}

// ListContentSize is the sum of the sizes of the elements of a list, with no overhead for the list
// or for its elements: how DynamoDB Local sizes a list bound to an expression placeholder (#320).
func ListContentSize(l []*types.Item) int {
	total := 0
	for _, el := range l {
		total += valueSize(el)
	}

	return total
}

// ValueSize is the size of one attribute value by the same rules as ItemSize: a list or a map is
// 3 bytes plus 1 byte per element and what it holds.
func ValueSize(value *types.Item) int { return valueSize(value) }

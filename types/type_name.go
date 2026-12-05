package types

// TypeName is the DynamoDB name of the type of the value: S, N, B, BOOL, NULL, SS, NS, BS, L or
// M. It is "" for a nil value and for one that sets no type.
func (it *Item) TypeName() string {
	switch {
	case it == nil:
		return ""
	case it.S != nil:
		return "S"
	case it.N != nil:
		return "N"
	case it.B != nil:
		return "B"
	case it.BOOL != nil:
		return "BOOL"
	case it.NULL != nil:
		return "NULL"
	case it.SS != nil:
		return "SS"
	case it.NS != nil:
		return "NS"
	case it.BS != nil:
		return "BS"
	case it.L != nil:
		return "L"
	case it.M != nil:
		return "M"
	}

	return ""
}

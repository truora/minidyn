package sdkmap

import "bytes"

// CloneBinary copies the bytes of a Binary value, so the front ends and the stored item never
// share them (#498). A nil slice stays nil and an empty one stays empty and non-nil, which core
// tells apart.
func CloneBinary(b []byte) []byte {
	return bytes.Clone(b)
}

// CloneBinarySet copies a Binary Set and each of its members, as CloneBinary does. A nil set stays
// nil, an empty one stays empty and non-nil, and a nil member stays nil.
func CloneBinarySet(bs [][]byte) [][]byte {
	if bs == nil {
		return nil
	}

	out := make([][]byte, len(bs))
	for i, m := range bs {
		out[i] = bytes.Clone(m)
	}

	return out
}

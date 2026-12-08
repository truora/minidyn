//go:build !tinygo

package types

import (
	"strings"
	"testing"
)

// A value without a bar is written as is: the escaping adds no allocation on the common path (D6).
func TestWriteDetailValuePlainValueAllocatesNothing(t *testing.T) {
	var b strings.Builder

	b.Grow(1024)

	if allocs := testing.AllocsPerRun(10, func() { writeDetailValue(&b, "tenant-user") }); allocs != 0 {
		t.Errorf("allocs = %v, want 0", allocs)
	}
}

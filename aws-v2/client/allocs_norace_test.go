//go:build !tinygo && !race

// Allocation counts measure the gc toolchain's runtime; TinyGo's allocator differs.

package client_test

// raceEnabled is true in a build with the race detector, whose instrumentation changes allocations.
const raceEnabled = false
